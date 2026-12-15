//! A MoQT relay, sans-io.
//!
//! Publishers announce namespaces with PUBLISH_NAMESPACE; subscribers send
//! SUBSCRIBE to the relay as if it were the publisher. For each track the
//! relay holds one subscription upstream, to the session that announced the
//! longest prefix of the track's namespace, however many subscribers it has
//! downstream, and fans the objects out with a [`Publisher`], keeping each
//! object's group and subgroup and passing on end-of-group and end-of-track
//! markers. Objects that arrive as datagrams go out as datagrams. A
//! subscriber that asks for FORWARD 0 is accepted but sent no objects.
//! Objects of the previous group that arrive after the next group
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
//! SUBSCRIBE_NAMESPACE is answered with a NAMESPACE for every announced
//! namespace under the prefix, then a NAMESPACE or NAMESPACE_DONE as
//! namespaces appear and go. A namespace announced by several sessions
//! stays until the last of them withdraws.
//!
//! A SUBSCRIBE with a RENDEZVOUS_TIMEOUT for a namespace nobody has
//! announced is held until a publisher announces it, and refused with
//! TIMEOUT when the wait (at most [`MAX_RENDEZVOUS`]) runs out; drivers that
//! want the timeout call [`Relay::handle_timeout`]. Without the parameter
//! such a SUBSCRIBE is refused at once with DOES_NOT_EXIST.
//!
//! A publisher can also push a track with PUBLISH. The relay accepts it,
//! keeps it while the publisher does, whether or not anyone subscribes,
//! and serves SUBSCRIBEs for it, including those held for a rendezvous. A
//! second PUBLISH of a track that already has a publisher is refused.
//!
//! SUBSCRIBE_TRACKS is answered with a PUBLISH for every track the relay
//! carries under the prefix, then one for each such track that starts
//! later, leaving out the subscriber's own tracks and tracks it already
//! subscribed to. Objects start when it answers PUBLISH_OK. A track that
//! cannot get a stream gets PUBLISH_BLOCKED instead.
//!
//! Not yet supported, and refused with NOT_SUPPORTED: TRACK_STATUS.

use crate::coding::param;
use crate::coding::{property, Kvps, TrackNamespace};
use crate::message::{request_error, ParamsExt, SubscriptionFilter};
use crate::pubsub::{JoinAt, Publisher, PublisherEvent, PushError, SessionId, SessionSet};
use crate::session::SessionError;
use crate::session::SessionEvent;
use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

/// The longest RENDEZVOUS_TIMEOUT the relay honours.
pub const MAX_RENDEZVOUS: Duration = Duration::from_secs(30);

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
    /// An announcement ended, by its publisher cancelling it or its session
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
    /// The publisher pushed the track with PUBLISH: it stays while the
    /// publisher keeps it, even with no subscribers.
    pushed: bool,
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
    /// (subscriber session, SUBSCRIBE_NAMESPACE request id) -> prefix.
    ns_subs: BTreeMap<(SessionId, u64), TrackNamespace>,
    /// (subscriber session, SUBSCRIBE_TRACKS request id) -> its prefix and
    /// whether the PUBLISHes it brings forward objects.
    track_subs: BTreeMap<(SessionId, u64), (TrackNamespace, bool)>,
    /// SUBSCRIBEs waiting for a publisher to announce their namespace.
    rendezvous: Vec<Rendezvous>,
    events: VecDeque<RelayEvent>,
}

/// A SUBSCRIBE held for its RENDEZVOUS_TIMEOUT.
#[derive(Debug)]
struct Rendezvous {
    session: SessionId,
    event: SessionEvent,
    wait: Duration,
    /// Set on the first [`Relay::handle_timeout`] after it arrived.
    deadline: Option<Instant>,
}

/// What follows `prefix` in `namespace`, which must start with it.
fn suffix(namespace: &TrackNamespace, prefix: &TrackNamespace) -> TrackNamespace {
    TrackNamespace(namespace.fields()[prefix.fields().len()..].to_vec())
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

    /// When [`Relay::handle_timeout`] next has work: the earliest held
    /// SUBSCRIBE's deadline, or now if one has none yet.
    pub fn poll_timeout(&self) -> Option<Instant> {
        self.rendezvous
            .iter()
            .map(|r| r.deadline.unwrap_or_else(Instant::now))
            .min()
    }

    /// Refuses with TIMEOUT the held SUBSCRIBEs whose RENDEZVOUS_TIMEOUT has
    /// run out by `now`. Call it regularly (each turn of the event loop).
    pub fn handle_timeout(&mut self, sessions: &mut impl SessionSet, now: Instant) {
        let mut expired = Vec::new();
        self.rendezvous.retain_mut(|r| {
            let deadline = *r.deadline.get_or_insert(now + r.wait);
            if deadline <= now {
                expired.push((r.session, r.event.clone()));
                false
            } else {
                true
            }
        });
        for (session, event) in expired {
            self.refuse(
                sessions,
                session,
                &event,
                request_error::TIMEOUT,
                "no publisher appeared in time",
            );
        }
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
                self.withdraw(sessions, |s, r| s == session && r == *request_id);
            }
            SessionEvent::NamespaceSubscribeRequested {
                request_id, prefix, ..
            } => self.on_subscribe_namespace(sessions, session, *request_id, prefix),
            SessionEvent::TracksSubscribeRequested {
                request_id,
                prefix,
                params,
            } => {
                let forward = params.get_int(param::FORWARD) != Some(0);
                self.on_subscribe_tracks(sessions, session, *request_id, prefix, forward)
            }
            SessionEvent::PublishOk { .. } => {
                // The answer to a PUBLISH the relay sent for a SUBSCRIBE_TRACKS.
                let mut subscribed = None;
                for (ns, p) in self.downstream.iter_mut() {
                    if let Some(PublisherEvent::Subscribed { track, .. }) =
                        p.handle(sessions, session, event)
                    {
                        subscribed = Some((ns.clone(), track));
                        break;
                    }
                }
                let Some((namespace, name)) = subscribed else {
                    return false;
                };
                self.events.push_back(RelayEvent::Subscribed {
                    session,
                    namespace,
                    name,
                });
            }
            SessionEvent::SubscribeRequested {
                namespace, name, ..
            } => self.on_subscribe(sessions, session, namespace, name, event),
            SessionEvent::Unsubscribed { request_id } => {
                return self.on_unsubscribe(sessions, session, *request_id, event)
            }
            SessionEvent::SubscribeOk {
                request_id,
                track_properties,
                ..
            } => {
                // Objects that name no priority of their own get the
                // track's, as the publisher gave it.
                let priority = track_properties
                    .get_int(property::DEFAULT_PUBLISHER_PRIORITY)
                    .and_then(|p| u8::try_from(p).ok())
                    .unwrap_or(128);
                if !self.on_upstream_ok(sessions, session, *request_id, priority) {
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
                    // Objects from too far back, or that go backwards
                    // within their subgroup, are dropped.
                    p.forward(sessions, &key.1, o).ok();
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
                    // A subscriber turned down a PUBLISH the relay sent it?
                    let mut found = None;
                    for (ns, p) in self.downstream.iter_mut() {
                        if let Some(PublisherEvent::Unsubscribed { track, .. }) =
                            p.handle(sessions, session, event)
                        {
                            found = Some((ns.clone(), track));
                            break;
                        }
                    }
                    return match found {
                        Some(key) => {
                            self.drop_if_idle(sessions, &key);
                            true
                        }
                        None => false,
                    };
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
            SessionEvent::RequestClosed { request_id }
                if self.ns_subs.remove(&(session, *request_id)).is_some() => {}
            SessionEvent::RequestClosed { request_id }
                if self.track_subs.remove(&(session, *request_id)).is_some() => {}
            SessionEvent::RequestClosed { request_id } => {
                if let Some(key) = self.by_request.get(&(session, *request_id)).cloned() {
                    self.close_track(sessions, &key, "publisher closed the request", false);
                } else if !self.on_unsubscribe(sessions, session, *request_id, event) {
                    return false;
                }
            }
            SessionEvent::Closed { .. } => self.on_closed(sessions, session),
            SessionEvent::PublishRequested {
                request_id,
                namespace,
                name,
                ..
            } => self.on_publish(sessions, session, *request_id, namespace, name),
            SessionEvent::TrackStatusRequested { request_id, .. } => {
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
        let by = self.announced.entry(namespace.clone()).or_default();
        let new = by.is_empty();
        by.push((session, request_id));
        self.events.push_back(RelayEvent::Announced {
            session,
            namespace: namespace.clone(),
        });
        if new {
            self.tell_namespace_subscribers(sessions, namespace, true);
        }
        // Held SUBSCRIBEs this namespace serves go ahead now.
        let (ready, held): (Vec<_>, Vec<_>) = std::mem::take(&mut self.rendezvous)
            .into_iter()
            .partition(|r| match &r.event {
                SessionEvent::SubscribeRequested { namespace: n, .. } => n.has_prefix(namespace),
                _ => false,
            });
        self.rendezvous = held;
        for r in ready {
            if let SessionEvent::SubscribeRequested {
                namespace: n, name, ..
            } = &r.event
            {
                self.on_subscribe(sessions, r.session, &n.clone(), &name.clone(), &r.event);
            }
        }
    }

    /// A publisher pushes a track with PUBLISH. The relay accepts it and
    /// serves it to subscribers as it would a track it subscribed to,
    /// including SUBSCRIBEs held for their RENDEZVOUS_TIMEOUT.
    fn on_publish(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        request_id: u64,
        namespace: &TrackNamespace,
        name: &[u8],
    ) {
        let key = (namespace.clone(), name.to_vec());
        let Some((s, ep)) = sessions.session(session) else {
            return;
        };
        if self.upstream.contains_key(&key) {
            s.reject_request(
                ep,
                request_id,
                request_error::UNINTERESTED,
                "another publisher already serves this track",
            )
            .ok();
            return;
        }
        if s.accept_publish(ep, request_id, Kvps::new()).is_err() {
            return;
        }
        self.by_request.insert((session, request_id), key.clone());
        self.upstream.insert(
            key.clone(),
            Upstream {
                session,
                request_id,
                live: true,
                waiting: Vec::new(),
                pushed: true,
            },
        );
        let p = self
            .downstream
            .entry(namespace.clone())
            .or_insert_with(|| Publisher::new(namespace.clone()).join_at(JoinAt::GroupStart));
        if !p.has_track(name) {
            p.add_track(name.to_vec(), 128);
        }
        self.events.push_back(RelayEvent::TrackOpened {
            namespace: namespace.clone(),
            name: name.to_vec(),
            publisher: session,
        });
        // SUBSCRIBEs waiting for this track can now be served.
        let (ready, held): (Vec<Rendezvous>, Vec<Rendezvous>) =
            std::mem::take(&mut self.rendezvous)
                .into_iter()
                .partition(|r| match &r.event {
                    SessionEvent::SubscribeRequested {
                        namespace: n,
                        name: t,
                        ..
                    } => *n == key.0 && *t == key.1,
                    _ => false,
                });
        self.rendezvous = held;
        for r in ready {
            self.serve(sessions, r.session, &r.event);
        }
        self.offer_track(sessions, &key);
    }

    fn on_subscribe_namespace(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        request_id: u64,
        prefix: &TrackNamespace,
    ) {
        let Some((s, ep)) = sessions.session(session) else {
            return;
        };
        // Prefixes of one session may not overlap (draft-18 §9.20).
        let overlaps = self.ns_subs.iter().any(|((sess, _), p)| {
            *sess == session && (p.has_prefix(prefix) || prefix.has_prefix(p))
        });
        if overlaps {
            s.reject_request(
                ep,
                request_id,
                request_error::PREFIX_OVERLAP,
                "overlaps an existing namespace subscription",
            )
            .ok();
            return;
        }
        if s.accept_request(ep, request_id, Kvps::new()).is_err() {
            return;
        }
        for ns in self.announced.keys().filter(|ns| ns.has_prefix(prefix)) {
            if s.send_namespace(ep, request_id, suffix(ns, prefix))
                .is_err()
            {
                return;
            }
        }
        self.ns_subs.insert((session, request_id), prefix.clone());
    }

    fn on_subscribe_tracks(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        request_id: u64,
        prefix: &TrackNamespace,
        forward: bool,
    ) {
        let Some((s, ep)) = sessions.session(session) else {
            return;
        };
        // Prefixes of one session may not overlap (draft-18); this
        // is apart from SUBSCRIBE_NAMESPACE's.
        let overlaps = self.track_subs.iter().any(|((sess, _), (p, _))| {
            *sess == session && (p.has_prefix(prefix) || prefix.has_prefix(p))
        });
        if overlaps {
            s.reject_request(
                ep,
                request_id,
                request_error::PREFIX_OVERLAP,
                "overlaps an existing track subscription",
            )
            .ok();
            return;
        }
        if s.accept_request(ep, request_id, Kvps::new()).is_err() {
            return;
        }
        self.track_subs
            .insert((session, request_id), (prefix.clone(), forward));
        let live: Vec<TrackKey> = self
            .upstream
            .iter()
            .filter(|((ns, _), up)| up.live && ns.has_prefix(prefix))
            .map(|(k, _)| k.clone())
            .collect();
        for key in live {
            self.push_track(sessions, session, request_id, prefix, forward, &key);
        }
    }

    /// Sends PUBLISH for a track that has just gone live to every
    /// SUBSCRIBE_TRACKS whose prefix it falls under.
    fn offer_track(&mut self, sessions: &mut impl SessionSet, key: &TrackKey) {
        let wanting: Vec<_> = self
            .track_subs
            .iter()
            .filter(|(_, (p, _))| key.0.has_prefix(p))
            .map(|(&(s, r), (p, f))| (s, r, p.clone(), *f))
            .collect();
        for (session, request_id, prefix, forward) in wanting {
            self.push_track(sessions, session, request_id, &prefix, forward, key);
        }
    }

    /// Sends one track to one SUBSCRIBE_TRACKS subscriber, unless it
    /// publishes the track itself or already subscribed to it.
    fn push_track(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        request_id: u64,
        prefix: &TrackNamespace,
        forward: bool,
        key: &TrackKey,
    ) {
        if self.upstream.get(key).is_some_and(|u| u.session == session) {
            return;
        }
        let Some(p) = self.downstream.get_mut(&key.0) else {
            return;
        };
        if p.is_subscribed(session, &key.1) {
            return;
        }
        if let Err(PushError::Session(SessionError::StreamLimit)) =
            p.push(sessions, session, &key.1, forward)
        {
            if let Some((s, ep)) = sessions.session(session) {
                s.publish_blocked(ep, request_id, suffix(&key.0, prefix), key.1.clone())
                    .ok();
            }
        }
    }

    /// Sends NAMESPACE (`added`) or NAMESPACE_DONE for `namespace` to every
    /// namespace subscription whose prefix it falls under.
    fn tell_namespace_subscribers(
        &mut self,
        sessions: &mut impl SessionSet,
        namespace: &TrackNamespace,
        added: bool,
    ) {
        for ((session, request_id), prefix) in &self.ns_subs {
            if !namespace.has_prefix(prefix) {
                continue;
            }
            let Some((s, ep)) = sessions.session(*session) else {
                continue;
            };
            let sfx = suffix(namespace, prefix);
            let _ = if added {
                s.send_namespace(ep, *request_id, sfx)
            } else {
                s.send_namespace_done(ep, *request_id, sfx)
            };
        }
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
    fn withdraw(&mut self, sessions: &mut impl SessionSet, gone: impl Fn(SessionId, u64) -> bool) {
        let mut withdrawn = Vec::new();
        let mut emptied = Vec::new();
        self.announced.retain(|ns, by| {
            by.retain(|&(s, r)| {
                let g = gone(s, r);
                if g {
                    withdrawn.push((s, ns.clone()));
                }
                !g
            });
            if by.is_empty() {
                emptied.push(ns.clone());
            }
            !by.is_empty()
        });
        for (session, namespace) in withdrawn {
            self.events
                .push_back(RelayEvent::Withdrawn { session, namespace });
        }
        for namespace in emptied {
            self.tell_namespace_subscribers(sessions, &namespace, false);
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
            let wait = match event {
                SessionEvent::SubscribeRequested { params, .. } => params
                    .get_int(param::RENDEZVOUS_TIMEOUT)
                    .map(Duration::from_millis)
                    .unwrap_or_default(),
                _ => Duration::ZERO,
            };
            if !wait.is_zero() {
                self.rendezvous.push(Rendezvous {
                    session,
                    event: event.clone(),
                    wait: wait.min(MAX_RENDEZVOUS),
                    deadline: None,
                });
                return;
            }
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
                        pushed: false,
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
        priority: u8,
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
        p.add_track(key.1.clone(), priority);
        self.events.push_back(RelayEvent::TrackOpened {
            namespace: key.0.clone(),
            name: key.1.clone(),
            publisher: session,
        });
        for (s, e) in waiting {
            self.serve(sessions, s, &e);
        }
        self.offer_track(sessions, &key);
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
        // Still waiting for a publisher to announce?
        let before = self.rendezvous.len();
        self.rendezvous.retain(|r| {
            !(r.session == session
                && matches!(r.event, SessionEvent::SubscribeRequested { request_id: x, .. } if x == request_id))
        });
        if self.rendezvous.len() != before {
            return true;
        }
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
        self.ns_subs.retain(|(s, _), _| *s != session);
        self.track_subs.retain(|(s, _), _| *s != session);
        self.rendezvous.retain(|r| r.session != session);
        // As a publisher.
        self.withdraw(sessions, |s, _| s == session);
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
        let wanted = if up.pushed {
            true
        } else if up.live {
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
