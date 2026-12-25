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
//! [`SessionSet`], such as `moqqy::io::Server`. It leaves the WebTransport
//! [`SessionEvent::Requested`] to the caller, which can accept or refuse by
//! path. The `moqqy relay` command (in moqqy-cli) runs one on a `moqqy::io::Server`.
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
//! FETCH is passed to the track's publisher as a standalone FETCH, and its
//! answer and objects are passed back. A joining FETCH is turned into the
//! standalone range it stands for, ending at the largest object the relay
//! gave in the SUBSCRIBE_OK it joins; the relay tells subscribers the
//! largest object its publisher reported, so a subscriber that joins a
//! quiet track (such as a catalog written once) can fetch what came
//! before. A joining FETCH that arrives while its SUBSCRIBE waits for the
//! publisher waits with it.
//!
//! # Request ownership
//!
//! Request IDs are local to a session. If subscribers A and B both ask
//! for track T with request 0, the relay keeps two downstream entries
//! and issues one upstream SUBSCRIBE. While it waits for SUBSCRIBE_OK,
//! the original events retain each subscriber's filter. Cancelling A's
//! request removes only A. Once accepted, the downstream publisher applies
//! each filter independently as it fans out the shared objects.
//!
//! A joining FETCH may arrive during that wait. It needs the joining
//! location established by the subscription, so the relay serves queued
//! subscriptions before resolving their FETCHes. Once forwarded, each
//! FETCH has its own upstream request. The two lookup maps let either
//! peer cancel first, even when both peers chose the same numeric ID.
//!

use crate::coding::{param, property, DecodeError, Kvps, Location, TrackNamespace};
use crate::data::{FetchObject, FetchRecord};
use crate::message::{request_error, FetchKind, GroupOrder, ParamsExt};
use crate::pubsub::{
    joining_range, JoinAt, Publisher, PublisherEvent, PushError, SessionId, SessionSet,
};
use crate::session::{fetch_order, SessionError, SessionEvent};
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
    /// Joining FETCHes for SUBSCRIBEs in `waiting`.
    waiting_fetches: Vec<(SessionId, SessionEvent)>,
}

/// A FETCH passed upstream, seen from the upstream side.
#[derive(Debug)]
struct Fetching {
    /// The subscriber's session and its FETCH request id.
    down: (SessionId, u64),
    order: GroupOrder,
    /// FETCH_OK has been passed on.
    answered: bool,
    /// Every object has come; the answer is all that is left.
    complete: bool,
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
    /// FETCHes passed upstream, by (publisher session, its request id).
    fetches: BTreeMap<(SessionId, u64), Fetching>,
    /// (subscriber session, FETCH request id) -> the upstream request.
    fetch_down: BTreeMap<(SessionId, u64), (SessionId, u64)>,
    status_queries: BTreeMap<(SessionId, u64), (SessionId, u64)>,
    group_feedback: BTreeMap<TrackKey, (u64, Option<u64>)>,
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
        let expired: Vec<_> = self
            .rendezvous
            .extract_if(.., |r| {
                *r.deadline.get_or_insert_with(|| now + r.wait) <= now
            })
            .collect();
        for r in expired {
            self.refuse(
                sessions,
                r.session,
                &r.event,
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
        if self.handle_status_response(sessions, session, event) {
            return true;
        }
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
                let group = self
                    .downstream
                    .get_mut(&namespace)
                    .and_then(|p| p.take_new_group_request(&name));
                self.forward_group_request(sessions, &(namespace.clone(), name.clone()), group);
                self.events.push_back(RelayEvent::Subscribed {
                    session,
                    namespace,
                    name,
                });
            }
            SessionEvent::SubscribeRequested {
                namespace, name, ..
            } => self.on_subscribe(sessions, session, namespace, name, event),
            SessionEvent::FetchRequested { .. } => self.on_fetch(sessions, session, event),
            SessionEvent::FetchOk { request_id, .. }
            | SessionEvent::FetchSkipped { request_id, .. }
            | SessionEvent::FetchDone { request_id, .. }
                if self.fetches.contains_key(&(session, *request_id)) =>
            {
                self.on_fetch_answer(sessions, session, *request_id, event)
            }
            SessionEvent::FetchObject(o) if self.fetches.contains_key(&(session, o.request_id)) => {
                self.on_fetch_answer(sessions, session, o.request_id, event)
            }
            SessionEvent::RequestError {
                request_id,
                code,
                reason,
                ..
            } if self.fetches.contains_key(&(session, *request_id)) => {
                let f = self
                    .fetches
                    .remove(&(session, *request_id))
                    .expect("checked");
                self.fetch_down.remove(&f.down);
                if let Some((s, ep)) = sessions.session(f.down.0) {
                    s.reject_request(ep, f.down.1, *code, reason).ok();
                }
            }
            SessionEvent::RequestClosed { request_id }
                if self.fetches.contains_key(&(session, *request_id)) =>
            {
                // The publisher cancelled the FETCH.
                let f = self
                    .fetches
                    .remove(&(session, *request_id))
                    .expect("checked");
                self.fetch_down.remove(&f.down);
                if let Some((s, ep)) = sessions.session(f.down.0) {
                    s.cancel_request(ep, f.down.1).ok();
                }
            }
            SessionEvent::RequestClosed { request_id }
                if self.fetch_down.contains_key(&(session, *request_id)) =>
            {
                // The subscriber cancelled the FETCH.
                let up = self
                    .fetch_down
                    .remove(&(session, *request_id))
                    .expect("checked");
                self.fetches.remove(&up);
                if let Some((s, ep)) = sessions.session(up.0) {
                    s.cancel_request(ep, up.1).ok();
                }
            }
            SessionEvent::Unsubscribed { request_id } => {
                return self.on_unsubscribe(sessions, session, *request_id)
            }
            SessionEvent::SubscribeOk {
                request_id,
                params,
                track_properties,
                ..
            } => {
                // Objects that name no priority of their own get the
                // track's, as the publisher gave it.
                let priority = track_properties
                    .get_int(property::DEFAULT_PUBLISHER_PRIORITY)
                    .and_then(|p| u8::try_from(p).ok())
                    .unwrap_or(128);
                let largest = params.largest_object().ok().flatten();
                if !self.on_upstream_ok(
                    sessions,
                    (session, *request_id),
                    priority,
                    largest,
                    track_properties,
                ) {
                    return false;
                }
            }
            SessionEvent::Object(o) => {
                // The hot path: borrow the track's key rather than clone it,
                // and clone only when the track has to close.
                let Some(key) = o
                    .request_id
                    .and_then(|r| self.by_request.get(&(session, r)))
                else {
                    return false;
                };
                let Some(p) = self.downstream.get_mut(&key.0) else {
                    let key = key.clone();
                    self.drop_if_idle(sessions, &key);
                    return true;
                };
                // Objects from too far back, or that go backwards within
                // their subgroup, are dropped.
                let over_limits = matches!(
                    p.forward(sessions, &key.1, o),
                    Err(crate::pubsub::PublishError::CacheFull
                        | crate::pubsub::PublishError::IdExhausted)
                );
                // A new group ends the subscriptions whose range is over;
                // if that was the last one, stop pulling the track.
                let idle = p.subscribers(&key.1) == 0;
                if over_limits {
                    let key = key.clone();
                    self.close_track(sessions, &key, "publisher exceeded group limits", true);
                } else if idle {
                    let key = key.clone();
                    self.drop_if_idle(sessions, &key);
                }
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
                    self.group_feedback.remove(&key);
                    for (s, e) in up.waiting {
                        self.refuse(sessions, s, &e, *code, reason);
                    }
                    for (s, e) in up.waiting_fetches {
                        Self::refuse_fetch(sessions, s, &e, reason);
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
                } else if !self.on_unsubscribe(sessions, session, *request_id) {
                    return false;
                }
            }
            SessionEvent::Closed { .. } => self.on_closed(sessions, session),
            SessionEvent::PublishRequested {
                request_id,
                namespace,
                name,
                params,
                track_properties,
                ..
            } => {
                self.on_publish(
                    sessions,
                    (session, *request_id),
                    namespace,
                    name,
                    params,
                    track_properties,
                );
            }
            SessionEvent::TrackStatusRequested {
                request_id,
                namespace,
                name,
                ..
            } => {
                self.track_status(sessions, (session, *request_id), namespace, name);
            }
            SessionEvent::RequestUpdate {
                request_id,
                update_id,
                params,
            } => {
                if self.update_namespace_subscription(
                    sessions,
                    (session, *request_id),
                    *update_id,
                    params,
                ) {
                    return true;
                }
                let mut handled = false;
                for (namespace, publisher) in &mut self.downstream {
                    match publisher.handle(sessions, session, event) {
                        Some(PublisherEvent::Updated { track, .. }) => {
                            let group = publisher.take_new_group_request(&track);
                            let key = (namespace.clone(), track);
                            self.forward_group_request(sessions, &key, group);
                            handled = true;
                            break;
                        }
                        Some(PublisherEvent::Unsubscribed { track, .. }) => {
                            let key = (namespace.clone(), track);
                            self.drop_if_idle(sessions, &key);
                            handled = true;
                            break;
                        }
                        _ => {}
                    }
                }
                if !handled {
                    if let Some((s, ep)) = sessions.session(session) {
                        let _ = s.reject_update(
                            ep,
                            *request_id,
                            *update_id,
                            request_error::NOT_SUPPORTED,
                            "unsupported update",
                        );
                    }
                    self.ns_subs.remove(&(session, *request_id));
                    self.track_subs.remove(&(session, *request_id));
                }
            }
            SessionEvent::UpdateOk {
                request_id, params, ..
            } => {
                if let Some((ns, name)) = self.by_request.get(&(session, *request_id)) {
                    if let (Some(p), Ok(Some(largest))) =
                        (self.downstream.get_mut(ns), params.largest_object())
                    {
                        p.set_largest(name, largest);
                    }
                }
            }
            SessionEvent::UpdateError { .. } => {}
            _ => return false,
        }
        true
    }

    fn update_namespace_subscription(
        &mut self,
        sessions: &mut impl SessionSet,
        key: (SessionId, u64),
        update: u64,
        params: &Kvps,
    ) -> bool {
        let tracks = self.track_subs.contains_key(&key);
        let current = self
            .track_subs
            .get(&key)
            .map(|(prefix, _)| prefix)
            .or_else(|| self.ns_subs.get(&key));
        let Some(previous) = current else {
            return false;
        };
        let Some((s, ep)) = sessions.session(key.0) else {
            return true;
        };
        let parsed = params
            .get_bytes(param::TRACK_NAMESPACE_PREFIX)
            .map(|mut input| {
                let prefix = TrackNamespace::decode_with_min(&mut input, 0)?;
                if !input.is_empty() {
                    return Err(DecodeError::Invalid("trailing namespace bytes"));
                }
                Ok(prefix)
            })
            .transpose();
        let overlaps = |prefix: &TrackNamespace| {
            let conflict = |other: &(SessionId, u64), p: &TrackNamespace| {
                other.0 == key.0 && *other != key && (p.has_prefix(prefix) || prefix.has_prefix(p))
            };
            if tracks {
                self.track_subs
                    .iter()
                    .any(|(other, (p, _))| conflict(other, p))
            } else {
                self.ns_subs.iter().any(|(other, p)| conflict(other, p))
            }
        };
        let prefix = match parsed {
            Err(_) => Err(request_error::INVALID_RANGE),
            Ok(Some(prefix)) if overlaps(&prefix) => Err(request_error::PREFIX_OVERLAP),
            Ok(Some(prefix)) => Ok(prefix),
            Ok(None) => Ok(previous.clone()),
        };
        let Ok(prefix) = prefix else {
            let _ = s.reject_update(
                ep,
                key.1,
                update,
                prefix.unwrap_err(),
                "invalid namespace prefix update",
            );
            self.track_subs.remove(&key);
            self.ns_subs.remove(&key);
            return true;
        };
        if s.accept_update(ep, key.1, update, Kvps::new()).is_err() {
            return true;
        }
        if tracks {
            let entry = self.track_subs.get_mut(&key).expect("track subscription");
            entry.0 = prefix;
            if let Some(forward) = params.get_int(param::FORWARD) {
                entry.1 = forward != 0;
            }
        } else if &prefix != previous {
            for namespace in self
                .announced
                .keys()
                .filter(|ns| ns.has_prefix(&prefix) && !ns.has_prefix(previous))
            {
                let _ = s.send_namespace(ep, key.1, suffix(namespace, &prefix));
            }
            self.ns_subs.insert(key, prefix);
        }
        true
    }

    fn track_status(
        &mut self,
        sessions: &mut impl SessionSet,
        down: (SessionId, u64),
        namespace: &TrackNamespace,
        name: &[u8],
    ) {
        if let Some((params, properties)) =
            self.downstream.get(namespace).and_then(|p| p.status(name))
        {
            if let Some((s, ep)) = sessions.session(down.0) {
                let _ = s.accept_track_status(ep, down.1, params, properties);
            }
            return;
        }
        let Some(publisher) = self.route(namespace) else {
            reject_on(
                sessions,
                down.0,
                down.1,
                request_error::DOES_NOT_EXIST,
                "no publisher for this namespace",
            );
            return;
        };
        if let Some((s, ep)) = sessions.session(publisher) {
            if let Ok(rid) = s.track_status(ep, namespace.clone(), name, Kvps::new()) {
                self.status_queries.insert((publisher, rid), down);
                return;
            }
        }
        reject_on(
            sessions,
            down.0,
            down.1,
            request_error::INTERNAL_ERROR,
            "could not query publisher",
        );
    }

    fn handle_status_response(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        event: &SessionEvent,
    ) -> bool {
        let request_id = match event {
            SessionEvent::RequestOk { request_id, .. }
            | SessionEvent::RequestError { request_id, .. }
            | SessionEvent::RequestClosed { request_id } => *request_id,
            _ => return false,
        };
        if let Some((down, rid)) = self.status_queries.remove(&(session, request_id)) {
            match event {
                SessionEvent::RequestOk {
                    params,
                    track_properties,
                    ..
                } => {
                    if let Some((s, ep)) = sessions.session(down) {
                        let _ = s.accept_track_status(
                            ep,
                            rid,
                            params.clone(),
                            track_properties.clone(),
                        );
                    }
                }
                SessionEvent::RequestError { code, reason, .. } => {
                    reject_on(sessions, down, rid, *code, reason)
                }
                _ => reject_on(
                    sessions,
                    down,
                    rid,
                    request_error::INTERNAL_ERROR,
                    "publisher closed track status request",
                ),
            }
            return true;
        }
        if matches!(event, SessionEvent::RequestClosed { .. }) {
            if let Some(&up) = self
                .status_queries
                .iter()
                .find_map(|(up, &down)| (down == (session, request_id)).then_some(up))
            {
                self.status_queries.remove(&up);
                if let Some((s, ep)) = sessions.session(up.0) {
                    let _ = s.cancel_request(ep, up.1);
                }
                return true;
            }
        }
        false
    }

    fn forward_group_request(
        &mut self,
        sessions: &mut impl SessionSet,
        key: &TrackKey,
        group: Option<u64>,
    ) {
        let (Some(group), Some(up)) = (group, self.upstream.get(key)) else {
            return;
        };
        let largest = self
            .downstream
            .get(&key.0)
            .and_then(|p| p.largest(&key.1))
            .map(|l| l.group);
        if self
            .group_feedback
            .get(key)
            .is_some_and(|&(requested, previous)| largest <= previous && requested >= group)
        {
            return;
        }
        if let Some((s, ep)) = sessions.session(up.session) {
            let mut params = Kvps::new();
            params.set_int(param::NEW_GROUP_REQUEST, group);
            if s.update_request(ep, up.request_id, params).is_ok() {
                self.group_feedback.insert(key.clone(), (group, largest));
            }
        }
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
        let ready: Vec<_> = self
            .rendezvous
            .extract_if(.., |r| match &r.event {
                SessionEvent::SubscribeRequested { namespace: n, .. } => n.has_prefix(namespace),
                _ => false,
            })
            .collect();
        for r in ready {
            if let SessionEvent::SubscribeRequested {
                namespace: n, name, ..
            } = &r.event
            {
                self.on_subscribe(sessions, r.session, n, name, &r.event);
            }
        }
    }

    /// A publisher pushes a track with PUBLISH. The relay accepts it and
    /// serves it to subscribers as it would a track it subscribed to,
    /// including SUBSCRIBEs held for their RENDEZVOUS_TIMEOUT.
    fn on_publish(
        &mut self,
        sessions: &mut impl SessionSet,
        (session, request_id): (SessionId, u64),
        namespace: &TrackNamespace,
        name: &[u8],
        params: &Kvps,
        properties: &Kvps,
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
                waiting_fetches: Vec::new(),
            },
        );
        let p = self
            .downstream
            .entry(namespace.clone())
            .or_insert_with(|| Publisher::new(namespace.clone()).join_at(JoinAt::GroupStart));
        let priority = properties
            .get_int(property::DEFAULT_PUBLISHER_PRIORITY)
            .and_then(|value| u8::try_from(value).ok())
            .unwrap_or(128);
        p.add_track(name.to_vec(), priority);
        p.set_track_properties(name, properties);
        if let Ok(Some(largest)) = params.largest_object() {
            p.set_largest(name, largest);
        }
        self.events.push_back(RelayEvent::TrackOpened {
            namespace: namespace.clone(),
            name: name.to_vec(),
            publisher: session,
        });
        // SUBSCRIBEs waiting for this track can now be served.
        let ready: Vec<_> = self
            .rendezvous
            .extract_if(.., |r| match &r.event {
                SessionEvent::SubscribeRequested {
                    namespace: n,
                    name: t,
                    ..
                } => *n == key.0 && *t == key.1,
                _ => false,
            })
            .collect();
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
        // Unfiltered: the publisher sends what it has, including objects it
        // wrote before answering. Each downstream filter is applied here. A
        // Largest Object filter upstream would lose an object the publisher
        // wrote just before its SUBSCRIBE_OK.
        let mut params = Kvps::new();
        let feedback = match event {
            SessionEvent::SubscribeRequested { params, .. } => {
                params.get_int(param::NEW_GROUP_REQUEST)
            }
            _ => None,
        };
        if let Some(value) = feedback {
            params.set_int(param::NEW_GROUP_REQUEST, value);
        }
        let upstream = sessions
            .session(publisher)
            .map(|(s, ep)| s.subscribe(ep, namespace.clone(), name.to_vec(), params));
        match upstream {
            Some(Ok(rid)) => {
                self.by_request.insert((publisher, rid), key.clone());
                if let Some(value) = feedback {
                    self.group_feedback.insert(key.clone(), (value, None));
                }
                self.upstream.insert(
                    key,
                    Upstream {
                        session: publisher,
                        request_id: rid,
                        live: false,
                        waiting: vec![(session, event.clone())],
                        pushed: false,
                        waiting_fetches: Vec::new(),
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
                let group = p.take_new_group_request(name);
                self.forward_group_request(sessions, &(namespace.clone(), name.clone()), group);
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

    /// Refuses a joining FETCH whose SUBSCRIBE was refused.
    fn refuse_fetch(
        sessions: &mut impl SessionSet,
        session: SessionId,
        event: &SessionEvent,
        reason: &str,
    ) {
        if let SessionEvent::FetchRequested { request_id, .. } = event {
            reject_on(
                sessions,
                session,
                *request_id,
                request_error::INVALID_JOINING_REQUEST_ID,
                reason,
            );
        }
    }

    fn on_upstream_ok(
        &mut self,
        sessions: &mut impl SessionSet,
        (session, request_id): (SessionId, u64),
        priority: u8,
        largest: Option<Location>,
        properties: &Kvps,
    ) -> bool {
        let Some(key) = self.by_request.get(&(session, request_id)).cloned() else {
            return false;
        };
        let Some(up) = self.upstream.get_mut(&key) else {
            return true;
        };
        up.live = true;
        if let Some((_, baseline)) = self.group_feedback.get_mut(&key) {
            *baseline = largest.map(|location| location.group);
        }
        let waiting = std::mem::take(&mut up.waiting);
        let fetches = std::mem::take(&mut up.waiting_fetches);
        let p = self
            .downstream
            .entry(key.0.clone())
            .or_insert_with(|| Publisher::new(key.0.clone()).join_at(JoinAt::GroupStart));
        p.add_track(key.1.clone(), priority);
        p.set_track_properties(&key.1, properties);
        if let Some(l) = largest {
            p.set_largest(&key.1, l);
        }
        self.events.push_back(RelayEvent::TrackOpened {
            namespace: key.0.clone(),
            name: key.1.clone(),
            publisher: session,
        });
        for (s, e) in waiting {
            self.serve(sessions, s, &e);
        }
        for (s, e) in fetches {
            self.on_fetch(sessions, s, &e);
        }
        self.offer_track(sessions, &key);
        self.drop_if_idle(sessions, &key);
        true
    }

    /// A FETCH from a subscriber: passed to the track's publisher as a
    /// standalone FETCH.
    fn on_fetch(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        event: &SessionEvent,
    ) {
        let SessionEvent::FetchRequested {
            request_id,
            kind,
            params,
        } = event
        else {
            return;
        };
        let reject = |sessions: &mut _, code: u64, reason: &str| {
            reject_on(sessions, session, *request_id, code, reason)
        };
        let (key, start, end) = match kind {
            FetchKind::Standalone {
                namespace,
                name,
                start,
                end,
            } => ((namespace.clone(), name.clone()), *start, *end),
            FetchKind::RelativeJoining {
                joining_request_id, ..
            }
            | FetchKind::AbsoluteJoining {
                joining_request_id, ..
            } => {
                let found = self.downstream.iter().find_map(|(ns, p)| {
                    p.joining(session, *joining_request_id)
                        .map(|(name, at)| ((ns.clone(), name.to_vec()), at))
                });
                match found {
                    Some((key, Some(at))) => {
                        let (start, end) = joining_range(kind, at).expect("a joining fetch");
                        (key, start, end)
                    }
                    Some(_) => {
                        return reject(
                            sessions,
                            request_error::INVALID_RANGE,
                            "nothing published, or the subscription forwards nothing",
                        )
                    }
                    None => {
                        // Its SUBSCRIBE may be waiting for the publisher.
                        let pending = self.upstream.values_mut().find(|u| {
                            u.waiting.iter().any(|(s, e)| {
                                *s == session
                                    && matches!(e, SessionEvent::SubscribeRequested { request_id: r, .. }
                                        if r == joining_request_id)
                            })
                        });
                        if let Some(up) = pending {
                            up.waiting_fetches.push((session, event.clone()));
                            return;
                        }
                        return reject(
                            sessions,
                            request_error::INVALID_JOINING_REQUEST_ID,
                            "no such subscription",
                        );
                    }
                }
            }
        };
        let publisher = match self.upstream.get(&key) {
            Some(up) => Some(up.session),
            None => self.route(&key.0),
        };
        let Some(publisher) = publisher else {
            return reject(
                sessions,
                request_error::DOES_NOT_EXIST,
                "no publisher for this namespace",
            );
        };
        if publisher == session {
            return reject(
                sessions,
                request_error::DOES_NOT_EXIST,
                "the track is your own",
            );
        }
        // The subscriber's ordering and priority go with it.
        let mut up_params = Kvps::new();
        for p in [param::GROUP_ORDER, param::SUBSCRIBER_PRIORITY] {
            if let Some(v) = params.get_int(p) {
                up_params.set_int(p, v);
            }
        }
        let kind = FetchKind::Standalone {
            namespace: key.0,
            name: key.1,
            start,
            end,
        };
        let sent = sessions
            .session(publisher)
            .map(|(s, ep)| s.fetch(ep, kind, up_params));
        match sent {
            Some(Ok(rid)) => {
                self.fetches.insert(
                    (publisher, rid),
                    Fetching {
                        down: (session, *request_id),
                        order: fetch_order(params),
                        answered: false,
                        complete: false,
                    },
                );
                self.fetch_down
                    .insert((session, *request_id), (publisher, rid));
            }
            _ => reject(
                sessions,
                request_error::INTERNAL_ERROR,
                "could not reach the publisher",
            ),
        }
    }

    /// The publisher's answer to a FETCH the relay passed on, or its
    /// objects: passed back to the subscriber.
    fn on_fetch_answer(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        request_id: u64,
        event: &SessionEvent,
    ) {
        let key = (session, request_id);
        let Some(f) = self.fetches.get_mut(&key) else {
            return;
        };
        let (down, rid) = f.down;
        let Some((s, ep)) = sessions.session(down) else {
            self.fetches.remove(&key);
            self.fetch_down.remove(&(down, rid));
            if let Some((s, ep)) = sessions.session(session) {
                s.cancel_request(ep, request_id).ok();
            }
            return;
        };
        // FETCH_OK travels on the request stream and FIN on the data
        // stream. Whichever arrives second completes the downstream
        // response. Keep both routes until then so either side can cancel.
        let mut over = false;
        let mut failed = false;
        match event {
            SessionEvent::FetchOk {
                end_of_track,
                end_location,
                track_properties,
                ..
            } => {
                f.answered = true;
                failed = s
                    .accept_fetch(
                        ep,
                        rid,
                        *end_of_track,
                        *end_location,
                        track_properties.clone(),
                    )
                    .is_err();
                over = f.complete;
            }
            SessionEvent::FetchObject(o) => {
                let record = FetchRecord::Object(FetchObject {
                    group_id: o.group_id,
                    subgroup_id: o.subgroup_id,
                    object_id: o.object_id,
                    publisher_priority: o.publisher_priority,
                    properties: o.properties.clone(),
                    payload_len: o.payload.len() as u64,
                });
                failed = s
                    .open_fetch(ep, rid, f.order)
                    .and_then(|_| s.write_fetch_bytes(ep, rid, &record, o.payload.clone()))
                    .is_err();
            }
            SessionEvent::FetchSkipped { end, unknown, .. } => {
                let record = if *unknown {
                    FetchRecord::Unknown { end: *end }
                } else {
                    FetchRecord::NotExist { end: *end }
                };
                failed = s
                    .open_fetch(ep, rid, f.order)
                    .and_then(|_| s.write_fetch(ep, rid, &record, &[]))
                    .is_err();
            }
            SessionEvent::FetchDone { complete: true, .. } => {
                f.complete = true;
                over = f.answered;
            }
            SessionEvent::FetchDone {
                complete: false, ..
            } => failed = true,
            _ => {}
        }
        if over && !failed {
            failed = s.finish_fetch(ep, rid).is_err();
        }
        if failed {
            s.cancel_request(ep, rid).ok();
        }
        if over || failed {
            self.fetches.remove(&key);
            self.fetch_down.remove(&(down, rid));
            if failed {
                if let Some((s, ep)) = sessions.session(session) {
                    s.cancel_request(ep, request_id).ok();
                }
            }
        }
    }

    /// A downstream UNSUBSCRIBE (or its request stream closing). Returns
    /// whether it was for one of the relay's subscribers.
    fn on_unsubscribe(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        request_id: u64,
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
            // A joining FETCH can be cancelled before its SUBSCRIBE is answered.
            if let Some(index) = up.waiting_fetches.iter().position(|(s, event)| {
                *s == session && matches!(event, SessionEvent::FetchRequested { request_id: id, .. } if *id == request_id)
            }) {
                up.waiting_fetches.remove(index);
                return true;
            }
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
            for (ns, p) in self.downstream.iter_mut() {
                if let Some(PublisherEvent::Unsubscribed { track, .. }) =
                    p.handle(sessions, session, &unsub)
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
        self.status_queries
            .retain(|&(up, upstream_id), &mut (down, downstream_id)| {
                if up == session {
                    reject_on(
                        sessions,
                        down,
                        downstream_id,
                        request_error::INTERNAL_ERROR,
                        "publisher disconnected",
                    );
                } else if down == session {
                    if let Some((s, ep)) = sessions.session(up) {
                        let _ = s.cancel_request(ep, upstream_id);
                    }
                }
                up != session && down != session
            });
        // FETCHes it asked for, or was asked to answer.
        let gone: Vec<(SessionId, u64)> = self
            .fetches
            .iter()
            .filter(|(up, f)| up.0 == session || f.down.0 == session)
            .map(|(up, _)| *up)
            .collect();
        for up in gone {
            let f = self.fetches.remove(&up).expect("listed above");
            self.fetch_down.remove(&f.down);
            let (other, rid) = if up.0 == session { f.down } else { up };
            if let Some((s, ep)) = sessions.session(other) {
                s.cancel_request(ep, rid).ok();
            }
        }
        // As a subscriber.
        for p in self.downstream.values_mut() {
            p.forget_session(session);
        }
        for up in self.upstream.values_mut() {
            up.waiting.retain(|(s, _)| *s != session);
            up.waiting_fetches.retain(|(s, _)| *s != session);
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
        self.group_feedback.remove(key);
        if unsubscribe {
            if let Some((s, ep)) = sessions.session(up.session) {
                s.unsubscribe(ep, up.request_id).ok();
            }
        }
        for (s, e) in up.waiting {
            self.refuse(sessions, s, &e, request_error::DOES_NOT_EXIST, reason);
        }
        for (s, e) in up.waiting_fetches {
            Self::refuse_fetch(sessions, s, &e, reason);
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

/// Refuses a request on a session, if it is still open.
fn reject_on(
    sessions: &mut impl SessionSet,
    session: SessionId,
    request_id: u64,
    code: u64,
    reason: &str,
) {
    if let Some((s, ep)) = sessions.session(session) {
        s.reject_request(ep, request_id, code, reason).ok();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::quic::{ConnectionHandle, Endpoint};
    use crate::session::Session;

    struct Empty;
    impl SessionSet for Empty {
        fn session(&mut self, _: SessionId) -> Option<(&mut Session, &mut Endpoint)> {
            None
        }
    }

    #[test]
    fn cancelling_a_queued_joining_fetch_is_scoped_to_its_session() {
        let mut relay = Relay::new();
        let key = (TrackNamespace::from_path("test"), b"video".to_vec());
        let first = ConnectionHandle(1);
        let second = ConnectionHandle(2);
        let fetch = SessionEvent::FetchRequested {
            request_id: 2,
            kind: FetchKind::RelativeJoining {
                joining_request_id: 0,
                joining_start: 1,
            },
            params: Kvps::new(),
        };
        relay.upstream.insert(
            key.clone(),
            Upstream {
                session: ConnectionHandle(3),
                request_id: 0,
                live: false,
                pushed: false,
                waiting: Vec::new(),
                waiting_fetches: vec![(first, fetch.clone()), (second, fetch)],
            },
        );
        let closed = SessionEvent::RequestClosed { request_id: 2 };
        assert!(relay.handle(&mut Empty, first, &closed));
        let queued = &relay.upstream[&key].waiting_fetches;
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].0, second);
    }
}
