//! Publishing and subscribing without the bookkeeping.
//!
//! [`Session`] speaks MoQT message by message: the application answers each
//! SUBSCRIBE, picks track aliases, opens a subgroup stream per group per
//! subscriber and remembers which streams are open. The types here do that
//! work, and stay sans-io like the rest of the crate:
//!
//! * [`Publisher`] owns the tracks of one namespace. Write objects to a
//!   track with [`Publisher::write`]; it answers subscribers, starts groups,
//!   fans each object out to every subscriber of the track, on any number of
//!   sessions, and lets late joiners start at the current group.
//! * [`Subscriber`] keeps track of the subscriptions one side has made and
//!   turns session events about them into [`SubscriberEvent`]s.
//!
//! Both are driven by passing them the session events they might care
//! about; they say whether an event was theirs. They reach sessions through
//! [`SessionSet`], which [`crate::io::Client`], [`crate::io::Server`] and
//! [`One`] (a single session you drive yourself) implement.

use crate::coding::{Kvps, Location, TrackNamespace};
use crate::data::SubgroupHeader;
use crate::message::{publish_done, request_error, ParamsExt, SubscriptionFilter};
use crate::quic::{ConnectionHandle, Endpoint, StreamId};
use crate::session::{Session, SessionError, SessionEvent};
use bytes::Bytes;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

/// Track aliases come from one counter for the whole process, so any
/// number of publishers can share a session without their aliases clashing.
static NEXT_ALIAS: AtomicU64 = AtomicU64::new(1);

/// Names a session in a [`SessionSet`]: its QUIC connection.
pub type SessionId = ConnectionHandle;

/// Somewhere to find sessions by id.
pub trait SessionSet {
    /// The session with this id and the endpoint it runs on, if it is open.
    fn session(&mut self, id: SessionId) -> Option<(&mut Session, &mut Endpoint)>;
}

/// A single session and its endpoint, for code that drives them directly.
pub struct One<'a>(pub &'a mut Session, pub &'a mut Endpoint);

impl SessionSet for One<'_> {
    fn session(&mut self, id: SessionId) -> Option<(&mut Session, &mut Endpoint)> {
        (self.0.connection() == id).then_some((&mut *self.0, &mut *self.1))
    }
}

/// Where a new subscriber starts when it asks for the largest object or
/// gives no filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum JoinAt {
    /// At the first object of the group in progress, so a video subscriber
    /// gets the keyframe it needs right away. The default.
    #[default]
    GroupStart,
    /// At the largest object, as the filter's name says.
    LargestObject,
}

/// What a [`Publisher`] did with a session event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublisherEvent {
    /// A subscriber joined a track.
    Subscribed {
        session: SessionId,
        request_id: u64,
        track: Vec<u8>,
    },
    /// A subscriber left, or its session closed.
    Unsubscribed {
        session: SessionId,
        request_id: u64,
        track: Vec<u8>,
    },
    /// A SUBSCRIBE for a track this publisher does not have was refused.
    Refused {
        session: SessionId,
        request_id: u64,
        track: Vec<u8>,
    },
    /// The namespace announcement was accepted.
    Announced { session: SessionId },
    /// The namespace announcement was refused.
    AnnounceRefused {
        session: SessionId,
        code: u64,
        reason: String,
    },
}

#[derive(Debug)]
struct Cached {
    id: u64,
    properties: Kvps,
    payload: Bytes,
}

#[derive(Debug)]
struct Track {
    priority: u8,
    /// The group in progress, if any object has been written.
    group: Option<u64>,
    next_object: u64,
    /// The objects of the group in progress, for late joiners.
    cache: Vec<Cached>,
}

#[derive(Debug)]
struct Sub {
    track: Vec<u8>,
    alias: u64,
    /// The first group this subscriber gets.
    start_group: u64,
    /// The first object of `start_group` it gets.
    start_object: u64,
    /// The last group it gets, if the filter has an end.
    end_group: Option<u64>,
    /// The subgroup stream open for the group in progress.
    open: Option<(u64, StreamId)>,
    /// A group this subscriber missed the start of (no stream could be
    /// opened); it rejoins at the next group.
    skip: Option<u64>,
    streams: u64,
}

/// The tracks of one namespace, served to any number of subscribers.
///
/// Objects go out on one subgroup stream per group per subscriber, so a
/// subscriber that falls behind holds up only itself. Only the group in
/// progress is kept, for subscribers that join partway through it.
#[derive(Debug)]
pub struct Publisher {
    namespace: TrackNamespace,
    join_at: JoinAt,
    tracks: BTreeMap<Vec<u8>, Track>,
    subs: BTreeMap<(SessionId, u64), Sub>,
    /// PUBLISH_NAMESPACE requests in flight: session -> request id.
    announcing: BTreeMap<SessionId, u64>,
}

impl Publisher {
    pub fn new(namespace: TrackNamespace) -> Publisher {
        Publisher {
            namespace,
            join_at: JoinAt::default(),
            tracks: BTreeMap::new(),
            subs: BTreeMap::new(),
            announcing: BTreeMap::new(),
        }
    }

    /// Where new subscribers start (see [`JoinAt`]).
    pub fn join_at(mut self, join_at: JoinAt) -> Publisher {
        self.join_at = join_at;
        self
    }

    pub fn namespace(&self) -> &TrackNamespace {
        &self.namespace
    }

    /// Adds a track. Its objects are sent with this publisher priority
    /// (lower goes first). Adding a track that exists changes its priority.
    pub fn add_track(&mut self, name: impl Into<Vec<u8>>, priority: u8) {
        let t = self.tracks.entry(name.into()).or_insert(Track {
            priority,
            group: None,
            next_object: 0,
            cache: Vec::new(),
        });
        t.priority = priority;
    }

    /// How many subscribers a track has.
    pub fn subscribers(&self, track: &[u8]) -> usize {
        self.subs.values().filter(|s| s.track == track).count()
    }

    /// Where the next object of a track will go, as (group, object), or
    /// `None` before the first object.
    pub fn position(&self, track: &[u8]) -> Option<Location> {
        let t = self.tracks.get(track)?;
        Some(Location::new(t.group?, t.next_object))
    }

    /// Announces the namespace on a session with PUBLISH_NAMESPACE, so a
    /// relay sends this side the SUBSCRIBEs for it.
    pub fn announce(&mut self, s: &mut Session, ep: &mut Endpoint) -> Result<(), SessionError> {
        let rid = s.publish_namespace(ep, self.namespace.clone(), Kvps::new())?;
        self.announcing.insert(s.connection(), rid);
        Ok(())
    }

    /// Offers a session event to the publisher. Returns `None` if it was not
    /// about this publisher, so the caller handles it.
    pub fn handle(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        event: &SessionEvent,
    ) -> Option<PublisherEvent> {
        match event {
            SessionEvent::SubscribeRequested {
                request_id,
                namespace,
                name,
                params,
            } if *namespace == self.namespace => {
                Some(self.on_subscribe(sessions, session, *request_id, name, params))
            }
            SessionEvent::Unsubscribed { request_id } => {
                let sub = self.subs.remove(&(session, *request_id))?;
                if let (Some((_, st)), Some((s, ep))) = (sub.open, sessions.session(session)) {
                    s.close_subgroup(ep, st).ok();
                }
                Some(PublisherEvent::Unsubscribed {
                    session,
                    request_id: *request_id,
                    track: sub.track,
                })
            }
            SessionEvent::RequestOk { request_id, .. }
                if self.announcing.get(&session) == Some(request_id) =>
            {
                self.announcing.remove(&session);
                Some(PublisherEvent::Announced { session })
            }
            SessionEvent::RequestError {
                request_id,
                code,
                reason,
                ..
            } if self.announcing.get(&session) == Some(request_id) => {
                self.announcing.remove(&session);
                Some(PublisherEvent::AnnounceRefused {
                    session,
                    code: *code,
                    reason: reason.clone(),
                })
            }
            SessionEvent::Closed { .. } => {
                self.forget_session(session);
                None
            }
            _ => None,
        }
    }

    /// Drops every subscriber on a session that has gone.
    pub fn forget_session(&mut self, session: SessionId) {
        self.subs.retain(|(id, _), _| *id != session);
        self.announcing.remove(&session);
    }

    fn on_subscribe(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        request_id: u64,
        name: &[u8],
        params: &Kvps,
    ) -> PublisherEvent {
        let Some((s, ep)) = sessions.session(session) else {
            return PublisherEvent::Refused {
                session,
                request_id,
                track: name.to_vec(),
            };
        };
        let Some(track) = self.tracks.get(name) else {
            s.reject_request(
                ep,
                request_id,
                request_error::DOES_NOT_EXIST,
                "no such track",
            )
            .ok();
            return PublisherEvent::Refused {
                session,
                request_id,
                track: name.to_vec(),
            };
        };
        let filter = match params.subscription_filter() {
            Ok(f) => f,
            Err(_) => {
                s.reject_request(ep, request_id, request_error::INVALID_RANGE, "bad filter")
                    .ok();
                return PublisherEvent::Refused {
                    session,
                    request_id,
                    track: name.to_vec(),
                };
            }
        };
        let current = track.group;
        let next_group = current.map_or(0, |g| g + 1);
        let largest = current
            .and_then(|g| (track.next_object > 0).then(|| Location::new(g, track.next_object - 1)));
        let at_current = |object: u64| current.map_or((0, 0), |g| (g, object));
        let ((start_group, start_object), end_group) = match filter {
            Some(SubscriptionFilter::NextGroupStart) => ((next_group, 0), None),
            Some(SubscriptionFilter::AbsoluteStart(l)) => (clamp(l, current), None),
            Some(SubscriptionFilter::AbsoluteRange { start, end_group }) => {
                (clamp(start, current), Some(end_group))
            }
            Some(SubscriptionFilter::LargestObject) | None => match self.join_at {
                JoinAt::GroupStart => (at_current(0), None),
                JoinAt::LargestObject => (at_current(largest.map_or(0, |l| l.object)), None),
            },
        };
        if end_group.is_some_and(|e| current.is_some_and(|g| e < g)) {
            s.reject_request(
                ep,
                request_id,
                request_error::INVALID_RANGE,
                "range has passed",
            )
            .ok();
            return PublisherEvent::Refused {
                session,
                request_id,
                track: name.to_vec(),
            };
        }
        let alias = NEXT_ALIAS.fetch_add(1, Ordering::Relaxed);
        if s.accept_subscribe(ep, request_id, alias, largest, Kvps::new())
            .is_err()
        {
            return PublisherEvent::Refused {
                session,
                request_id,
                track: name.to_vec(),
            };
        }
        let mut sub = Sub {
            track: name.to_vec(),
            alias,
            start_group,
            start_object,
            end_group,
            open: None,
            skip: None,
            streams: 0,
        };
        // Catch up on the group in progress.
        if current == Some(start_group) {
            for o in track.cache.iter().filter(|o| o.id >= start_object) {
                send(s, ep, &mut sub, track.priority, start_group, o);
            }
        }
        self.subs.insert((session, request_id), sub);
        PublisherEvent::Subscribed {
            session,
            request_id,
            track: name.to_vec(),
        }
    }

    /// Writes the next object of a track, starting a new group first if
    /// `new_group` is set or the track has none yet. Returns where it went.
    ///
    /// A subscriber whose session cannot take a new stream right now misses
    /// the rest of this group and picks up at the next one.
    pub fn write(
        &mut self,
        sessions: &mut impl SessionSet,
        track: &[u8],
        new_group: bool,
        properties: Kvps,
        payload: impl Into<Bytes>,
    ) -> Result<Location, PublishError> {
        let t = self
            .tracks
            .get_mut(track)
            .ok_or(PublishError::UnknownTrack)?;
        if new_group || t.group.is_none() {
            let group = t.group.map_or(0, |g| g + 1);
            self.begin_group(sessions, track, group);
        }
        let t = self.tracks.get(track).expect("checked above");
        let at = Location::new(t.group.expect("a group was started"), t.next_object);
        self.emit(sessions, track, at, properties, payload.into());
        Ok(at)
    }

    /// Writes an object at a location the caller chooses, as a relay does
    /// with what it receives. A later group starts that group; within the
    /// group in progress, the object id must not go backwards. Ids may skip.
    pub fn write_at(
        &mut self,
        sessions: &mut impl SessionSet,
        track: &[u8],
        at: Location,
        properties: Kvps,
        payload: impl Into<Bytes>,
    ) -> Result<(), PublishError> {
        let t = self.tracks.get(track).ok_or(PublishError::UnknownTrack)?;
        match t.group {
            Some(g) if at.group < g => return Err(PublishError::GroupNotAfter),
            Some(g) if at.group == g && at.object < t.next_object => {
                return Err(PublishError::ObjectNotAfter)
            }
            Some(g) if at.group == g => {}
            _ => self.begin_group(sessions, track, at.group),
        }
        self.emit(sessions, track, at, properties, payload.into());
        Ok(())
    }

    /// Sends one object at `at` (in the group in progress) to every
    /// subscriber that wants it, and caches it for late joiners.
    fn emit(
        &mut self,
        sessions: &mut impl SessionSet,
        track: &[u8],
        at: Location,
        properties: Kvps,
        payload: Bytes,
    ) {
        let t = self.tracks.get_mut(track).expect("caller checked");
        let group = at.group;
        let o = Cached {
            id: at.object,
            properties,
            payload,
        };
        t.next_object = at.object + 1;
        let priority = t.priority;
        for (&(session, _), sub) in self.subs.iter_mut().filter(|(_, s)| s.track == track) {
            if sub.start_group > group || (sub.start_group == group && o.id < sub.start_object) {
                continue;
            }
            if let Some((s, ep)) = sessions.session(session) {
                send(s, ep, sub, priority, group, &o);
            }
        }
        t.cache.push(o);
    }

    /// Removes a track, ending its subscriptions as [`Publisher::end_track`]
    /// does. Later SUBSCRIBEs for it are refused.
    pub fn remove_track(&mut self, sessions: &mut impl SessionSet, track: &[u8]) {
        self.end_track(sessions, track);
        self.tracks.remove(track);
    }

    /// Whether the publisher has no tracks.
    pub fn is_empty(&self) -> bool {
        self.tracks.is_empty()
    }

    /// Whether a track exists.
    pub fn has_track(&self, track: &[u8]) -> bool {
        self.tracks.contains_key(track)
    }

    /// Starts a group with a number of your choosing, such as a timestamp,
    /// so group numbers keep rising across restarts. It must be above the
    /// group in progress. The next [`Publisher::write`] with `new_group`
    /// false goes into it.
    pub fn start_group(
        &mut self,
        sessions: &mut impl SessionSet,
        track: &[u8],
        group: u64,
    ) -> Result<(), PublishError> {
        let t = self.tracks.get(track).ok_or(PublishError::UnknownTrack)?;
        if t.group.is_some_and(|g| group <= g) {
            return Err(PublishError::GroupNotAfter);
        }
        self.begin_group(sessions, track, group);
        Ok(())
    }

    /// Closes the group in progress and moves the track to `group`. Ends
    /// subscriptions whose range is over.
    fn begin_group(&mut self, sessions: &mut impl SessionSet, track: &[u8], group: u64) {
        let t = self.tracks.get_mut(track).expect("caller checked");
        t.group = Some(group);
        t.next_object = 0;
        t.cache.clear();
        let mut ended = Vec::new();
        for (&(session, rid), sub) in self.subs.iter_mut().filter(|(_, s)| s.track == track) {
            let Some((s, ep)) = sessions.session(session) else {
                ended.push((session, rid));
                continue;
            };
            if let Some((_, st)) = sub.open.take() {
                s.close_subgroup(ep, st).ok();
            }
            if sub.end_group.is_some_and(|e| group > e) {
                s.publish_done(
                    ep,
                    rid,
                    publish_done::SUBSCRIPTION_ENDED,
                    sub.streams,
                    "range finished",
                )
                .ok();
                ended.push((session, rid));
            }
        }
        for k in ended {
            self.subs.remove(&k);
        }
    }

    /// Ends a track: closes its streams and tells each subscriber with
    /// PUBLISH_DONE. The track stays, and a later write starts a new group.
    pub fn end_track(&mut self, sessions: &mut impl SessionSet, track: &[u8]) {
        let keys: Vec<(SessionId, u64)> = self
            .subs
            .iter()
            .filter(|(_, s)| s.track == track)
            .map(|(k, _)| *k)
            .collect();
        for (session, rid) in keys {
            let sub = self.subs.remove(&(session, rid)).expect("listed above");
            if let Some((s, ep)) = sessions.session(session) {
                if let Some((_, st)) = sub.open {
                    s.close_subgroup(ep, st).ok();
                }
                s.publish_done(
                    ep,
                    rid,
                    publish_done::TRACK_ENDED,
                    sub.streams,
                    "track ended",
                )
                .ok();
            }
        }
    }
}

/// A start location, moved up to the group in progress if it is older: only
/// that group is kept.
fn clamp(l: Location, current: Option<u64>) -> (u64, u64) {
    match current {
        Some(g) if l.group < g => (g, 0),
        _ => (l.group, l.object),
    }
}

/// Sends one object to one subscriber, opening its stream for the group if
/// needed.
fn send(s: &mut Session, ep: &mut Endpoint, sub: &mut Sub, priority: u8, group: u64, o: &Cached) {
    if sub.skip == Some(group) || sub.end_group.is_some_and(|e| group > e) {
        return;
    }
    let st = match sub.open {
        Some((g, st)) if g == group => st,
        _ => {
            let mut header = SubgroupHeader::new(sub.alias, group, 0, priority);
            header.has_properties = true;
            match s.open_subgroup(ep, &header) {
                Ok(st) => {
                    sub.open = Some((group, st));
                    sub.streams += 1;
                    st
                }
                Err(_) => {
                    sub.skip = Some(group);
                    return;
                }
            }
        }
    };
    if s.write_object(ep, st, o.id, &o.properties, &o.payload)
        .is_err()
    {
        sub.open = None;
        sub.skip = Some(group);
    }
}

/// [`Publisher::write`] failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PublishError {
    #[error("no such track; add it with add_track first")]
    UnknownTrack,
    #[error("a new group must come after the group in progress")]
    GroupNotAfter,
    #[error("an object must come after the last one written in its group")]
    ObjectNotAfter,
}

/// What happened to a subscription made through a [`Subscriber`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubscriberEvent {
    /// The publisher accepted. `largest` is its largest object then, if any.
    Started { id: u64, largest: Option<Location> },
    /// An object arrived.
    Object {
        id: u64,
        group: u64,
        object: u64,
        properties: Kvps,
        payload: Bytes,
    },
    /// The publisher refused the subscription.
    Refused { id: u64, code: u64, reason: String },
    /// The publisher ended the subscription, or its session closed.
    Ended { id: u64, reason: String },
}

#[derive(Debug, Clone)]
struct Wanted {
    namespace: TrackNamespace,
    name: Vec<u8>,
}

/// The subscriptions one side has made, on any number of sessions.
#[derive(Debug, Default)]
pub struct Subscriber {
    subs: BTreeMap<(SessionId, u64), Wanted>,
}

impl Subscriber {
    pub fn new() -> Subscriber {
        Subscriber::default()
    }

    /// Subscribes to a track. Returns the request id, which names the
    /// subscription in [`SubscriberEvent`]s.
    pub fn subscribe(
        &mut self,
        s: &mut Session,
        ep: &mut Endpoint,
        namespace: TrackNamespace,
        name: impl Into<Vec<u8>>,
        filter: SubscriptionFilter,
    ) -> Result<u64, SessionError> {
        let name = name.into();
        let mut params = Kvps::new();
        params.set_subscription_filter(filter);
        let id = s.subscribe(ep, namespace.clone(), name.clone(), params)?;
        self.subs
            .insert((s.connection(), id), Wanted { namespace, name });
        Ok(id)
    }

    /// Cancels a subscription.
    pub fn unsubscribe(
        &mut self,
        s: &mut Session,
        ep: &mut Endpoint,
        id: u64,
    ) -> Result<(), SessionError> {
        self.subs.remove(&(s.connection(), id));
        s.unsubscribe(ep, id)
    }

    /// The track a subscription is for.
    pub fn track(&self, session: SessionId, id: u64) -> Option<(&TrackNamespace, &[u8])> {
        let w = self.subs.get(&(session, id))?;
        Some((&w.namespace, &w.name))
    }

    /// The subscriptions still open on a session.
    pub fn ids(&self, session: SessionId) -> impl Iterator<Item = u64> + '_ {
        self.subs
            .keys()
            .filter(move |(s, _)| *s == session)
            .map(|(_, id)| *id)
    }

    /// Offers a session event. Returns `None` if it was not about one of
    /// these subscriptions. When a session closes, call
    /// [`Subscriber::forget_session`] for it.
    pub fn handle(&mut self, session: SessionId, event: &SessionEvent) -> Option<SubscriberEvent> {
        let mine = |id: &u64| self.subs.contains_key(&(session, *id));
        match event {
            SessionEvent::SubscribeOk {
                request_id, params, ..
            } if mine(request_id) => Some(SubscriberEvent::Started {
                id: *request_id,
                largest: params.largest_object().ok().flatten(),
            }),
            SessionEvent::Object(o) => {
                let id = o.request_id?;
                if !mine(&id) || o.status.is_some() {
                    return None;
                }
                Some(SubscriberEvent::Object {
                    id,
                    group: o.group_id,
                    object: o.object_id,
                    properties: o.properties.clone(),
                    payload: o.payload.clone(),
                })
            }
            SessionEvent::RequestError {
                request_id,
                code,
                reason,
                ..
            } if mine(request_id) => {
                self.subs.remove(&(session, *request_id));
                Some(SubscriberEvent::Refused {
                    id: *request_id,
                    code: *code,
                    reason: reason.clone(),
                })
            }
            SessionEvent::PublishDone {
                request_id, reason, ..
            } if mine(request_id) => {
                self.subs.remove(&(session, *request_id));
                Some(SubscriberEvent::Ended {
                    id: *request_id,
                    reason: reason.clone(),
                })
            }
            SessionEvent::RequestClosed { request_id } if mine(request_id) => {
                self.subs.remove(&(session, *request_id));
                Some(SubscriberEvent::Ended {
                    id: *request_id,
                    reason: "the request stream closed".into(),
                })
            }
            _ => None,
        }
    }

    /// Ends every subscription on a session that has gone, and returns
    /// their ids.
    pub fn forget_session(&mut self, session: SessionId) -> Vec<u64> {
        let ids: Vec<u64> = self.ids(session).collect();
        for id in &ids {
            self.subs.remove(&(session, *id));
        }
        ids
    }
}
