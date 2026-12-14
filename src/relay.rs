//! A MoQT relay, sans-io.
//!
//! Publishers announce namespaces with PUBLISH_NAMESPACE; subscribers send
//! SUBSCRIBE to the relay as if it were the publisher. For each track the
//! relay holds one subscription upstream, to the session that announced the
//! longest prefix of the track's namespace, however many subscribers it has
//! downstream, and fans the objects out with a [`Publisher`], keeping each
//! object's group and subgroup and passing on end-of-group and end-of-track
//! markers. Objects of the previous group that arrive after the next group
//! has started are still forwarded. Subscribers
//! that join a track already flowing start at the group in progress, which
//! the relay keeps. When a track's last subscriber leaves, the relay
//! unsubscribes upstream.
//!
//! [`Relay`] does no I/O: pass it every [`SessionEvent`] from every session
//! with [`Relay::handle`], and give it the sessions through a
//! [`SessionSet`], such as [`crate::io::Server`]. It leaves the WebTransport
//! [`SessionEvent::Requested`] to the caller, which can accept or refuse by
//! path. The `moqqy-relay` program runs one on an [`crate::io::Server`].
//!
//! Not yet supported, and refused with NOT_SUPPORTED: SUBSCRIBE_NAMESPACE,
//! PUBLISH (a track pushed without a SUBSCRIBE), and TRACK_STATUS.

use crate::coding::{Kvps, Location, TrackNamespace};
use crate::data::ObjectStatus;
use crate::message::{request_error, ParamsExt, SubscriptionFilter};
use crate::pubsub::{JoinAt, Publisher, PublisherEvent, SessionId, SessionSet};
use crate::session::SessionEvent;
use std::collections::{BTreeMap, VecDeque};

/// Something the relay did, for logs and metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelayEvent {
    /// A session announced a namespace. A namespace announced again by
    /// another session routes to the newer one; if the newer one withdraws
    /// or leaves, the namespace routes to the older one again.
    Announced {
        session: SessionId,
        namespace: TrackNamespace,
    },
    /// An announcement ended, by PUBLISH_NAMESPACE_DONE or its session
    /// closing. Tracks already flowing keep flowing.
    Withdrawn {
        session: SessionId,
        namespace: TrackNamespace,
    },
    /// The relay subscribed upstream for a track and the publisher accepted.
    TrackOpened {
        namespace: TrackNamespace,
        name: Vec<u8>,
        publisher: SessionId,
    },
    /// The relay stopped carrying a track.
    TrackClosed {
        namespace: TrackNamespace,
        name: Vec<u8>,
        reason: String,
    },
    /// A subscriber was refused.
    Refused {
        session: SessionId,
        namespace: TrackNamespace,
        name: Vec<u8>,
        code: u64,
        reason: String,
    },
    /// A subscriber started receiving a track.
    Subscribed {
        session: SessionId,
        namespace: TrackNamespace,
        name: Vec<u8>,
    },
}

type TrackKey = (TrackNamespace, Vec<u8>);

/// The relay's subscription to a track's publisher.
#[derive(Debug)]
struct Upstream {
    session: SessionId,
    request_id: u64,
    /// The publisher accepted; objects are flowing to the downstream
    /// [`Publisher`].
    live: bool,
    /// SUBSCRIBEs that arrived before the publisher answered.
    waiting: Vec<(SessionId, SessionEvent)>,
}

/// Routes subscriptions from subscribers to publishers and fans objects out.
#[derive(Debug, Default)]
pub struct Relay {
    /// Announced namespace -> every (session, PUBLISH_NAMESPACE request id)
    /// that announced it and has not withdrawn, oldest first. The newest
    /// is the one subscriptions are routed to. Never empty.
    announced: BTreeMap<TrackNamespace, Vec<(SessionId, u64)>>,
    upstream: BTreeMap<TrackKey, Upstream>,
    /// (publisher session, upstream request id) -> track.
    by_request: BTreeMap<(SessionId, u64), TrackKey>,
    /// One publisher per track namespace, serving subscribers.
    downstream: BTreeMap<TrackNamespace, Publisher>,
    events: VecDeque<RelayEvent>,
}

impl Relay {
    pub fn new() -> Relay {
        Relay::default()
    }

    /// The next thing the relay did, if any. Optional; unread events are
    /// kept, so call this regularly if you call it at all.
    pub fn poll_event(&mut self) -> Option<RelayEvent> {
        self.events.pop_front()
    }

    /// The namespaces announced now, with the session that subscriptions
    /// to each are routed to: the newest of those that announced it.
    pub fn announced(&self) -> impl Iterator<Item = (&TrackNamespace, SessionId)> + '_ {
        self.announced
            .iter()
            .filter_map(|(ns, by)| by.last().map(|(s, _)| (ns, *s)))
    }

    /// The tracks the relay carries now, with how many subscribers each has.
    pub fn tracks(&self) -> impl Iterator<Item = (&TrackNamespace, &[u8], usize)> + '_ {
        self.upstream
            .iter()
            .filter(|(_, u)| u.live)
            .map(|((ns, name), _)| {
                let n = self.downstream.get(ns).map_or(0, |p| p.subscribers(name));
                (ns, name.as_slice(), n)
            })
    }

    /// Handles one event from one session. Returns `true` if the relay
    /// dealt with it; `false` leaves it to the caller (for example
    /// [`SessionEvent::Requested`] and [`SessionEvent::Ready`]).
    pub fn handle(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        event: &SessionEvent,
    ) -> bool {
        match event {
            SessionEvent::NamespacePublished {
                request_id,
                namespace,
                ..
            } => self.on_announce(sessions, session, *request_id, namespace),
            SessionEvent::NamespaceDone { request_id } => {
                self.withdraw(|s, r| s == session && r == *request_id);
            }
            SessionEvent::SubscribeRequested {
                namespace, name, ..
            } => self.on_subscribe(sessions, session, namespace, name, event),
            SessionEvent::Unsubscribed { request_id } => {
                return self.on_unsubscribe(sessions, session, *request_id, event)
            }
            SessionEvent::SubscribeOk { request_id, .. } => {
                if !self.on_upstream_ok(sessions, session, *request_id) {
                    return false;
                }
            }
            SessionEvent::Object(o) => {
                let Some(key) = o
                    .request_id
                    .and_then(|r| self.by_request.get(&(session, r)))
                    .cloned()
                else {
                    return false;
                };
                if let Some(p) = self.downstream.get_mut(&key.0) {
                    let at = Location::new(o.group_id, o.object_id);
                    // Datagrams have no subgroup; they go out on subgroup 0.
                    let subgroup = o.subgroup_id.unwrap_or(0);
                    // Objects from before the previous group, or that go
                    // backwards within their subgroup, are dropped.
                    match o.status {
                        None | Some(ObjectStatus::Normal) => p.write_object_at(
                            sessions,
                            &key.1,
                            at,
                            subgroup,
                            o.properties.clone(),
                            o.payload.clone(),
                        ),
                        Some(status) => p.write_status_at(sessions, &key.1, at, subgroup, status),
                    }
                    .ok();
                }
                // A new group ends the subscriptions whose range is over;
                // if that was the last one, stop pulling the track.
                self.drop_if_idle(sessions, &key);
            }
            SessionEvent::RequestError {
                request_id,
                code,
                reason,
                ..
            } => {
                let Some(key) = self.by_request.remove(&(session, *request_id)) else {
                    return false;
                };
                if let Some(up) = self.upstream.remove(&key) {
                    for (s, e) in up.waiting {
                        self.refuse(sessions, s, &e, *code, reason);
                    }
                }
            }
            SessionEvent::PublishDone {
                request_id, reason, ..
            } => {
                let Some(key) = self.by_request.get(&(session, *request_id)).cloned() else {
                    return false;
                };
                self.close_track(sessions, &key, reason, false);
            }
            SessionEvent::RequestClosed { request_id } => {
                if let Some(key) = self.by_request.get(&(session, *request_id)).cloned() {
                    self.close_track(sessions, &key, "publisher closed the request", false);
                } else if !self.on_unsubscribe(sessions, session, *request_id, event) {
                    return false;
                }
            }
            SessionEvent::Closed { .. } => self.on_closed(sessions, session),
            SessionEvent::NamespaceSubscribeRequested { request_id, .. }
            | SessionEvent::PublishRequested { request_id, .. }
            | SessionEvent::TrackStatusRequested { request_id, .. } => {
                if let Some((s, ep)) = sessions.session(session) {
                    s.reject_request(
                        ep,
                        *request_id,
                        request_error::NOT_SUPPORTED,
                        "this relay does not support that yet",
                    )
                    .ok();
                }
            }
            _ => return false,
        }
        true
    }

    fn on_announce(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        request_id: u64,
        namespace: &TrackNamespace,
    ) {
        let Some((s, ep)) = sessions.session(session) else {
            return;
        };
        if s.accept_request(ep, request_id, Kvps::new()).is_err() {
            return;
        }
        self.announced
            .entry(namespace.clone())
            .or_default()
            .push((session, request_id));
        self.events.push_back(RelayEvent::Announced {
            session,
            namespace: namespace.clone(),
        });
    }

    /// The session that announced the longest prefix of `namespace`, the
    /// newest if several did.
    fn route(&self, namespace: &TrackNamespace) -> Option<SessionId> {
        self.announced
            .iter()
            .filter(|(ns, _)| namespace.has_prefix(ns))
            .max_by_key(|(ns, _)| ns.fields().len())
            .and_then(|(_, by)| by.last())
            .map(|(s, _)| *s)
    }

    /// Ends every announcement `gone(session, request id)` matches. A
    /// namespace that other sessions still announce stays, routed to the
    /// newest of them.
    fn withdraw(&mut self, gone: impl Fn(SessionId, u64) -> bool) {
        let mut withdrawn = Vec::new();
        self.announced.retain(|ns, by| {
            by.retain(|&(s, r)| {
                let g = gone(s, r);
                if g {
                    withdrawn.push((s, ns.clone()));
                }
                !g
            });
            !by.is_empty()
        });
        for (session, namespace) in withdrawn {
            self.events
                .push_back(RelayEvent::Withdrawn { session, namespace });
        }
    }

    fn on_subscribe(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        namespace: &TrackNamespace,
        name: &[u8],
        event: &SessionEvent,
    ) {
        let key = (namespace.clone(), name.to_vec());
        if let Some(up) = self.upstream.get_mut(&key) {
            if up.live {
                self.serve(sessions, session, event);
            } else {
                up.waiting.push((session, event.clone()));
            }
            return;
        }
        let Some(publisher) = self.route(namespace) else {
            self.refuse(
                sessions,
                session,
                event,
                request_error::DOES_NOT_EXIST,
                "no publisher for this namespace",
            );
            return;
        };
        let mut params = Kvps::new();
        params.set_subscription_filter(SubscriptionFilter::LargestObject);
        let upstream = sessions
            .session(publisher)
            .map(|(s, ep)| s.subscribe(ep, namespace.clone(), name.to_vec(), params));
        match upstream {
            Some(Ok(rid)) => {
                self.by_request.insert((publisher, rid), key.clone());
                self.upstream.insert(
                    key,
                    Upstream {
                        session: publisher,
                        request_id: rid,
                        live: false,
                        waiting: vec![(session, event.clone())],
                    },
                );
            }
            _ => self.refuse(
                sessions,
                session,
                event,
                request_error::INTERNAL_ERROR,
                "could not reach the publisher",
            ),
        }
    }

    /// Hands a SUBSCRIBE for a live track to its downstream publisher.
    fn serve(&mut self, sessions: &mut impl SessionSet, session: SessionId, event: &SessionEvent) {
        let SessionEvent::SubscribeRequested {
            namespace, name, ..
        } = event
        else {
            return;
        };
        let Some(p) = self.downstream.get_mut(namespace) else {
            return;
        };
        match p.handle(sessions, session, event) {
            Some(PublisherEvent::Subscribed { .. }) => {
                self.events.push_back(RelayEvent::Subscribed {
                    session,
                    namespace: namespace.clone(),
                    name: name.clone(),
                })
            }
            Some(PublisherEvent::Refused { code, reason, .. }) => {
                self.events.push_back(RelayEvent::Refused {
                    session,
                    namespace: namespace.clone(),
                    name: name.clone(),
                    code,
                    reason,
                })
            }
            _ => {}
        }
    }

    fn refuse(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        event: &SessionEvent,
        code: u64,
        reason: &str,
    ) {
        let SessionEvent::SubscribeRequested {
            request_id,
            namespace,
            name,
            ..
        } = event
        else {
            return;
        };
        if let Some((s, ep)) = sessions.session(session) {
            s.reject_request(ep, *request_id, code, reason).ok();
        }
        self.events.push_back(RelayEvent::Refused {
            session,
            namespace: namespace.clone(),
            name: name.clone(),
            code,
            reason: reason.into(),
        });
    }

    fn on_upstream_ok(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        request_id: u64,
    ) -> bool {
        let Some(key) = self.by_request.get(&(session, request_id)).cloned() else {
            return false;
        };
        let Some(up) = self.upstream.get_mut(&key) else {
            return true;
        };
        up.live = true;
        let waiting = std::mem::take(&mut up.waiting);
        let p = self
            .downstream
            .entry(key.0.clone())
            .or_insert_with(|| Publisher::new(key.0.clone()).join_at(JoinAt::GroupStart));
        p.add_track(key.1.clone(), 128);
        self.events.push_back(RelayEvent::TrackOpened {
            namespace: key.0.clone(),
            name: key.1.clone(),
            publisher: session,
        });
        for (s, e) in waiting {
            self.serve(sessions, s, &e);
        }
        self.drop_if_idle(sessions, &key);
        true
    }

    /// A downstream UNSUBSCRIBE (or its request stream closing). Returns
    /// whether it was for one of the relay's subscribers.
    fn on_unsubscribe(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        request_id: u64,
        event: &SessionEvent,
    ) -> bool {
        // Still waiting for the publisher?
        let mut found = None;
        for (key, up) in self.upstream.iter_mut() {
            let before = up.waiting.len();
            up.waiting.retain(|(s, e)| {
                !(*s == session
                    && matches!(e, SessionEvent::SubscribeRequested { request_id: r, .. } if *r == request_id))
            });
            if up.waiting.len() != before {
                found = Some(key.clone());
                break;
            }
        }
        if found.is_none() {
            let unsub = SessionEvent::Unsubscribed { request_id };
            let event = match event {
                SessionEvent::Unsubscribed { .. } => event,
                _ => &unsub,
            };
            for (ns, p) in self.downstream.iter_mut() {
                if let Some(PublisherEvent::Unsubscribed { track, .. }) =
                    p.handle(sessions, session, event)
                {
                    found = Some((ns.clone(), track));
                    break;
                }
            }
        }
        match found {
            Some(key) => {
                self.drop_if_idle(sessions, &key);
                true
            }
            None => false,
        }
    }

    fn on_closed(&mut self, sessions: &mut impl SessionSet, session: SessionId) {
        // As a subscriber.
        for p in self.downstream.values_mut() {
            p.forget_session(session);
        }
        for up in self.upstream.values_mut() {
            up.waiting.retain(|(s, _)| *s != session);
        }
        // As a publisher.
        self.withdraw(|s, _| s == session);
        let fed: Vec<TrackKey> = self
            .upstream
            .iter()
            .filter(|(_, u)| u.session == session)
            .map(|(k, _)| k.clone())
            .collect();
        for key in fed {
            self.close_track(sessions, &key, "the publisher left", false);
        }
        let all: Vec<TrackKey> = self.upstream.keys().cloned().collect();
        for key in all {
            self.drop_if_idle(sessions, &key);
        }
    }

    /// Unsubscribes upstream from a track nobody downstream wants.
    fn drop_if_idle(&mut self, sessions: &mut impl SessionSet, key: &TrackKey) {
        let Some(up) = self.upstream.get(key) else {
            return;
        };
        let wanted = if up.live {
            self.downstream
                .get(&key.0)
                .is_some_and(|p| p.subscribers(&key.1) > 0)
        } else {
            !up.waiting.is_empty()
        };
        if !wanted {
            self.close_track(sessions, key, "no subscribers left", true);
        }
    }

    /// Stops carrying a track: ends its downstream subscriptions (or refuses
    /// those still waiting) and, if `unsubscribe`, cancels upstream.
    fn close_track(
        &mut self,
        sessions: &mut impl SessionSet,
        key: &TrackKey,
        reason: &str,
        unsubscribe: bool,
    ) {
        let Some(up) = self.upstream.remove(key) else {
            return;
        };
        self.by_request.remove(&(up.session, up.request_id));
        if unsubscribe {
            if let Some((s, ep)) = sessions.session(up.session) {
                s.unsubscribe(ep, up.request_id).ok();
            }
        }
        for (s, e) in up.waiting {
            self.refuse(sessions, s, &e, request_error::DOES_NOT_EXIST, reason);
        }
        if let Some(p) = self.downstream.get_mut(&key.0) {
            p.remove_track(sessions, &key.1);
            if p.is_empty() {
                self.downstream.remove(&key.0);
            }
        }
        if up.live {
            self.events.push_back(RelayEvent::TrackClosed {
                namespace: key.0.clone(),
                name: key.1.clone(),
                reason: reason.into(),
            });
        }
    }
}
