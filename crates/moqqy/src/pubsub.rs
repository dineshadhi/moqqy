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
//! [`SessionSet`], which `moqqy::io::Client`, `moqqy::io::Server` and
//! [`One`] (a single session you drive yourself) implement.

use crate::coding::{param, property, Kvps, Location, TrackNamespace};
use crate::data::{
    Datagram, DatagramContent, FetchObject, FetchRecord, ObjectStatus, SubgroupHeader,
};
use crate::message::{
    publish_done, request_error, reset_code, FetchKind, GroupOrder, ParamsExt, SubscriptionFilter,
};
use crate::quic::{ConnectionHandle, Endpoint, StreamId};
use crate::session::{fetch_order, ReceivedObject, Session, SessionError, SessionEvent};
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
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

/// How many groups before the one in progress a relay keeps open, so
/// objects that arrive late still go out. A peer sends each group on
/// streams of its own, and a later group's stream can overtake the end of
/// an earlier one.
pub const LATE_GROUPS: u64 = 4;
/// Maximum retained payload bytes in one current group.
pub const MAX_CACHED_BYTES: usize = 32 * 1024 * 1024;
/// Maximum retained objects (including empty markers) in one current group.
pub const MAX_CACHED_OBJECTS: usize = 4096;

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
    TrackStatus {
        session: SessionId,
        request_id: u64,
    },
    Updated {
        session: SessionId,
        request_id: u64,
        track: Vec<u8>,
    },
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
    /// A SUBSCRIBE was refused, with the code and reason sent to the
    /// subscriber. If the subscriber's session was gone or could not take
    /// the answer, nothing was sent and the reason says so.
    Refused {
        session: SessionId,
        request_id: u64,
        track: Vec<u8>,
        code: u64,
        reason: String,
    },
    /// A FETCH was answered from what the publisher keeps.
    Fetched {
        session: SessionId,
        request_id: u64,
        track: Vec<u8>,
    },
    /// The namespace announcement was accepted.
    Announced {
        session: SessionId,
    },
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
    subgroup: u64,
    properties: Kvps,
    payload: Bytes,
    /// Set for an end-of-group or end-of-track marker, which has no payload.
    status: Option<ObjectStatus>,
    /// Sent as a datagram rather than on a subgroup stream.
    datagram: bool,
    /// A datagram that ends its group.
    end_of_group: bool,
    /// The publisher priority it came with; the track's when `None`.
    priority: Option<u8>,
}

impl Cached {
    fn object(id: u64, subgroup: u64, properties: Kvps, payload: Bytes) -> Cached {
        Cached {
            id,
            subgroup,
            properties,
            payload,
            status: None,
            datagram: false,
            end_of_group: false,
            priority: None,
        }
    }
}

/// How far one subgroup of an open group has got.
#[derive(Debug, Clone, Copy, Default)]
struct Progress {
    /// The smallest object id that may come next.
    next: u64,
    /// An end-of-group or end-of-track marker was written; nothing follows.
    ended: bool,
}

#[derive(Debug)]
struct Track {
    priority: u8,
    dynamic_groups: bool,
    upstream_properties: Option<Kvps>,
    new_group_request: Option<u64>,
    /// The group in progress, if any object has been written.
    group: Option<u64>,
    /// The oldest group still open for objects that arrive late. Only the
    /// `write_*_at` methods keep earlier groups open, as a relay needs;
    /// otherwise it is the group in progress.
    oldest: Option<u64>,
    /// Where [`Publisher::write`] puts its next object in `group`.
    next_object: u64,
    /// Each subgroup of the open groups, by (group, subgroup).
    progress: BTreeMap<(u64, u64), Progress>,
    /// The objects of the group in progress, for late joiners.
    cache: Vec<Cached>,
    cache_bytes: usize,
    /// The largest object written, or told of with
    /// [`Publisher::set_largest`].
    largest: Option<Location>,
    /// The largest object of the groups before the group in progress.
    before: Option<Location>,
}

impl Track {
    fn properties(&self) -> Kvps {
        let mut properties = Kvps::new();
        properties.set_int(
            property::DEFAULT_PUBLISHER_PRIORITY,
            u64::from(self.priority),
        );
        if self.dynamic_groups {
            properties.set_int(property::DYNAMIC_GROUPS, 1);
        }
        properties
    }

    fn wants_group(&self, group: u64) -> bool {
        self.dynamic_groups
            && (group == 0 || self.largest.is_none_or(|largest| group > largest.group))
    }

    fn request_group(&mut self, params: &Kvps) {
        if let Some(group) = params
            .get_int(param::NEW_GROUP_REQUEST)
            .filter(|&group| self.wants_group(group))
        {
            self.new_group_request = Some(
                self.new_group_request
                    .map_or(group, |previous| previous.max(group)),
            );
        }
    }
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
    /// FORWARD was 0: the subscription stands but no objects are sent.
    paused: bool,
    /// The largest object when it began, as SUBSCRIBE_OK or PUBLISH said:
    /// where a joining FETCH for it ends.
    joining: Option<Location>,
    /// We sent PUBLISH and await PUBLISH_OK, which starts the objects. Holds
    /// the forward state the PUBLISH asked for.
    awaiting_ok: Option<bool>,
    /// The subgroup streams open, by (group, subgroup).
    open: BTreeMap<(u64, u64), StreamId>,
    /// Subgroups this subscriber gets no more of, by (group, subgroup): no
    /// stream could be opened or a write failed. It picks up again at the
    /// next group.
    skip: BTreeSet<(u64, u64)>,
    streams: u64,
}

/// The tracks of one namespace, served to any number of subscribers.
///
/// Objects go out on one stream per subgroup per group per subscriber, so a
/// subscriber that falls behind holds up only itself. Only the group in
/// progress is kept, for subscribers that join partway through it.
///
/// [`Publisher::write`] makes the objects itself, in order. A relay that
/// passes on what it receives uses [`Publisher::forward`] (or
/// [`Publisher::write_object_at`] and its kin) instead: objects of different subgroups
/// may interleave, and the [`LATE_GROUPS`] groups before the one in progress
/// stay open for objects that arrive after a later group has started.
#[derive(Debug)]
pub struct Publisher {
    namespace: TrackNamespace,
    join_at: JoinAt,
    tracks: BTreeMap<Vec<u8>, Track>,
    // Each entry belongs to exactly one by_track set. Session teardown
    // walks a contiguous range in subs, while a group change walks only
    // the affected track. Update both indexes together in insert_sub and
    // remove_sub. end_track takes the entire set before removing its rows.
    subs: BTreeMap<(SessionId, u64), Sub>,
    by_track: BTreeMap<Vec<u8>, BTreeSet<(SessionId, u64)>>,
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
            by_track: BTreeMap::new(),
            announcing: BTreeMap::new(),
        }
    }

    fn insert_sub(&mut self, key: (SessionId, u64), sub: Sub) {
        self.remove_sub(&key);
        self.by_track
            .entry(sub.track.clone())
            .or_default()
            .insert(key);
        self.subs.insert(key, sub);
    }

    fn remove_sub(&mut self, key: &(SessionId, u64)) -> Option<Sub> {
        let sub = self.subs.remove(key)?;
        if let Some(keys) = self.by_track.get_mut(&sub.track) {
            keys.remove(key);
            if keys.is_empty() {
                self.by_track.remove(&sub.track);
            }
        }
        Some(sub)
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
            dynamic_groups: false,
            upstream_properties: None,
            new_group_request: None,
            group: None,
            oldest: None,
            next_object: 0,
            progress: BTreeMap::new(),
            cache: Vec::new(),
            cache_bytes: 0,
            largest: None,
            before: None,
        });
        t.priority = priority;
    }

    /// Advertise dynamic groups. The producer can consume feedback with
    /// [`Publisher::take_new_group_request`].
    pub fn set_dynamic_groups(&mut self, track: &[u8], enabled: bool) {
        if let Some(track) = self.tracks.get_mut(track) {
            track.dynamic_groups = enabled;
            if !enabled {
                track.new_group_request = None;
            }
        }
    }

    pub(crate) fn set_track_properties(&mut self, name: &[u8], properties: &Kvps) {
        if let Some(track) = self.tracks.get_mut(name) {
            track.dynamic_groups = properties.get_int(property::DYNAMIC_GROUPS) == Some(1);
            track.upstream_properties = Some(properties.clone());
        }
    }

    /// Takes pending feedback for this track. Zero means the subscriber
    /// had no group information.
    pub fn take_new_group_request(&mut self, track: &[u8]) -> Option<u64> {
        let track = self.tracks.get_mut(track)?;
        track
            .new_group_request
            .take()
            .filter(|&group| track.wants_group(group))
    }

    pub(crate) fn status(&self, name: &[u8]) -> Option<(Kvps, Kvps)> {
        let track = self.tracks.get(name)?;
        let mut params = Kvps::new();
        if let Some(largest) = track.largest {
            params.set_largest_object(largest);
        }
        Some((params, track.properties()))
    }

    /// How many subscribers a track has.
    pub fn subscribers(&self, track: &[u8]) -> usize {
        self.by_track.get(track).map_or(0, BTreeSet::len)
    }

    /// Where the next object of a track will go, as (group, object), or
    /// `None` before the first object.
    pub fn position(&self, track: &[u8]) -> Option<Location> {
        let t = self.tracks.get(track)?;
        Some(Location::new(t.group?, t.next_object))
    }

    /// The largest object of a track: the largest written, or told of
    /// with [`Publisher::set_largest`].
    pub fn largest(&self, track: &[u8]) -> Option<Location> {
        self.tracks.get(track)?.largest
    }

    /// Tells the publisher of an object of a track it has not seen, as a
    /// relay does with the LARGEST_OBJECT its upstream reports. Subscribers
    /// are told the largest in SUBSCRIBE_OK, and a joining FETCH ends there.
    pub fn set_largest(&mut self, track: &[u8], largest: Location) {
        if let Some(t) = self.tracks.get_mut(track) {
            t.largest = t.largest.max(Some(largest));
        }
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
            SessionEvent::TrackStatusRequested {
                request_id,
                namespace,
                name,
                ..
            } if *namespace == self.namespace => {
                if let Some((s, ep)) = sessions.session(session) {
                    if let Some((params, properties)) = self.status(name) {
                        let _ = s.accept_track_status(ep, *request_id, params, properties);
                    } else {
                        let _ = s.reject_request(
                            ep,
                            *request_id,
                            request_error::DOES_NOT_EXIST,
                            "no such track",
                        );
                    }
                }
                Some(PublisherEvent::TrackStatus {
                    session,
                    request_id: *request_id,
                })
            }
            SessionEvent::RequestUpdate {
                request_id,
                update_id,
                params,
            } if self.subs.contains_key(&(session, *request_id)) => {
                Some(self.on_update(sessions, session, *request_id, *update_id, params))
            }
            SessionEvent::Unsubscribed { request_id } => {
                let sub = self.remove_sub(&(session, *request_id))?;
                if let Some((s, ep)) = sessions.session(session) {
                    for st in sub.open.values() {
                        s.close_subgroup(ep, *st).ok();
                    }
                }
                Some(PublisherEvent::Unsubscribed {
                    session,
                    request_id: *request_id,
                    track: sub.track,
                })
            }
            SessionEvent::PublishOk { request_id, params } => {
                self.on_publish_ok(sessions, session, *request_id, params)
            }
            SessionEvent::FetchRequested {
                request_id,
                kind,
                params,
            } => self.on_fetch(sessions, session, *request_id, kind, params),
            SessionEvent::RequestError { request_id, .. }
                if self
                    .subs
                    .get(&(session, *request_id))
                    .is_some_and(|s| s.awaiting_ok.is_some()) =>
            {
                let sub = self.remove_sub(&(session, *request_id))?;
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

    /// Whether a session already has a subscription to a track, by
    /// SUBSCRIBE or by [`Publisher::push`].
    pub fn is_subscribed(&self, session: SessionId, track: &[u8]) -> bool {
        self.subs
            .range((session, 0)..=(session, u64::MAX))
            .any(|(_, sub)| sub.track == track)
    }

    /// The track of a subscription a session holds, and where a joining
    /// FETCH for it ends: the largest object when it began. The location is
    /// `None` when there was none, or the subscription forwards nothing
    /// (FORWARD 0), so a joining FETCH gets INVALID_RANGE.
    pub fn joining(
        &self,
        session: SessionId,
        request_id: u64,
    ) -> Option<(&[u8], Option<Location>)> {
        let sub = self.subs.get(&(session, request_id))?;
        Some((&sub.track, sub.joining.filter(|_| !sub.paused)))
    }

    /// Offers a track to a session with PUBLISH, as a relay does for a
    /// SUBSCRIBE_TRACKS. Objects start once the peer answers PUBLISH_OK
    /// (pass it to [`Publisher::handle`], which then reports
    /// [`PublisherEvent::Subscribed`]), from the start of the group in
    /// progress; with `forward` false they wait until a PUBLISH_OK or
    /// REQUEST_UPDATE asks for them. A refusal reports
    /// [`PublisherEvent::Unsubscribed`]. Returns the PUBLISH request id.
    pub fn push(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        track: &[u8],
        forward: bool,
    ) -> Result<u64, PushError> {
        let t = self.tracks.get(track).ok_or(PushError::UnknownTrack)?;
        let (s, ep) = sessions
            .session(session)
            .ok_or(PushError::Session(SessionError::Closed))?;
        let mut params = Kvps::new();
        if let Some(l) = t.largest {
            params.set_largest_object(l);
        }
        let joining = t.largest;
        if !forward {
            params.set_int(param::FORWARD, 0);
        }
        let alias = NEXT_ALIAS.fetch_add(1, Ordering::Relaxed);
        let rid = s
            .publish_with_properties(
                ep,
                self.namespace.clone(),
                track.to_vec(),
                alias,
                (params, t.properties()),
            )
            .map_err(PushError::Session)?;
        self.insert_sub(
            (session, rid),
            Sub {
                track: track.to_vec(),
                alias,
                start_group: 0,
                start_object: 0,
                end_group: None,
                paused: true,
                joining,
                awaiting_ok: Some(forward),
                open: BTreeMap::new(),
                skip: BTreeSet::new(),
                streams: 0,
            },
        );
        Ok(rid)
    }

    fn on_publish_ok(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        request_id: u64,
        params: &Kvps,
    ) -> Option<PublisherEvent> {
        let sub = self.subs.get_mut(&(session, request_id))?;
        let forward = sub.awaiting_ok.take()?;
        let track = self.tracks.get_mut(&sub.track)?;
        // PUBLISH_OK may change the forward state the PUBLISH set.
        let forward = params.get_int(param::FORWARD).map_or(forward, |f| f != 0);
        sub.paused = !forward;
        // Start at the group in progress, as a SUBSCRIBE that gives no
        // filter would, and catch up on it.
        sub.start_group = track.group.unwrap_or(0);
        sub.start_object = 0;
        if forward {
            if let (Some(g), Some((s, ep))) = (track.group, sessions.session(session)) {
                for o in &track.cache {
                    send(s, ep, sub, track.priority, g, o);
                }
            }
        }
        track.request_group(params);
        Some(PublisherEvent::Subscribed {
            session,
            request_id,
            track: sub.track.clone(),
        })
    }

    /// Answers a FETCH from what the publisher keeps: the objects of the
    /// group in progress. Earlier groups in the range are reported as of
    /// unknown status (in ascending order; a descending response leaves
    /// them out).
    fn on_fetch(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        request_id: u64,
        kind: &FetchKind,
        params: &Kvps,
    ) -> Option<PublisherEvent> {
        // Whose fetch is it? A standalone one names the track; a joining
        // one names a subscription of the same session.
        let (name, range) = match kind {
            FetchKind::Standalone {
                namespace,
                name,
                start,
                end,
            } => {
                if *namespace != self.namespace {
                    return None;
                }
                (name.clone(), Some((*start, *end)))
            }
            FetchKind::RelativeJoining {
                joining_request_id, ..
            }
            | FetchKind::AbsoluteJoining {
                joining_request_id, ..
            } => {
                let sub = self.subs.get(&(session, *joining_request_id))?;
                let range = (!sub.paused)
                    .then_some(sub.joining)
                    .flatten()
                    .map(|l| joining_range(kind, l).expect("a joining fetch"));
                (sub.track.clone(), range)
            }
        };
        let (s, ep) = sessions.session(session)?;
        let refuse = |s: &mut Session, ep: &mut Endpoint, code: u64, reason: &str| {
            s.reject_request(ep, request_id, code, reason).ok();
            PublisherEvent::Refused {
                session,
                request_id,
                track: name.clone(),
                code,
                reason: reason.into(),
            }
        };
        let Some(track) = self.tracks.get(&name) else {
            return Some(refuse(
                s,
                ep,
                request_error::DOES_NOT_EXIST,
                "no such track",
            ));
        };
        let (Some((start, end)), Some(largest)) = (range, track.largest) else {
            return Some(refuse(
                s,
                ep,
                request_error::INVALID_RANGE,
                "nothing to fetch",
            ));
        };
        // The last object asked for, and where the answer really ends.
        let last = match end.object {
            0 => Location::new(end.group, u64::MAX),
            o => Location::new(end.group, o - 1),
        };
        if start > largest || last < start {
            return Some(refuse(
                s,
                ep,
                request_error::INVALID_RANGE,
                "nothing in that range",
            ));
        }
        let (last, end) = if last > largest {
            (largest, Location::new(largest.group, largest.object + 1))
        } else {
            (last, end)
        };
        let order = fetch_order(params);
        if s.open_fetch(ep, request_id, order).is_err() {
            return Some(refuse(
                s,
                ep,
                request_error::INTERNAL_ERROR,
                "could not open a stream",
            ));
        }
        s.accept_fetch(ep, request_id, false, end, Kvps::new()).ok();
        let in_range = |l: Location| l >= start && l <= last;
        // What came before the group in progress is no longer kept.
        if let Some(before) = track.before.filter(|_| order == GroupOrder::Ascending) {
            if start <= before {
                let end = before.min(last);
                s.write_fetch(ep, request_id, &FetchRecord::Unknown { end }, &[])
                    .ok();
            }
        }
        if let Some(g) = track.group {
            let mut objects: Vec<&Cached> = track
                .cache
                .iter()
                .filter(|o| o.status.is_none() && in_range(Location::new(g, o.id)))
                .collect();
            objects.sort_by_key(|o| o.id);
            for o in objects {
                let record = FetchRecord::Object(FetchObject {
                    group_id: g,
                    subgroup_id: (!o.datagram).then_some(o.subgroup),
                    object_id: o.id,
                    publisher_priority: o.priority.unwrap_or(track.priority),
                    properties: o.properties.clone(),
                    payload_len: o.payload.len() as u64,
                });
                s.write_fetch_bytes(ep, request_id, &record, o.payload.clone())
                    .ok();
            }
        }
        s.finish_fetch(ep, request_id).ok();
        Some(PublisherEvent::Fetched {
            session,
            request_id,
            track: name,
        })
    }

    /// Drops every subscriber on a session that has gone.
    pub fn forget_session(&mut self, session: SessionId) {
        let keys: Vec<_> = self
            .subs
            .range((session, 0)..=(session, u64::MAX))
            .map(|(&key, _)| key)
            .collect();
        for key in keys {
            self.remove_sub(&key);
        }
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
        let refused = |code: u64, reason: &str| PublisherEvent::Refused {
            session,
            request_id,
            track: name.to_vec(),
            code,
            reason: reason.into(),
        };
        let Some((s, ep)) = sessions.session(session) else {
            return refused(request_error::INTERNAL_ERROR, "the session is gone");
        };
        let mut reject = |code: u64, reason: &str| {
            s.reject_request(ep, request_id, code, reason).ok();
            refused(code, reason)
        };
        let Some(track) = self.tracks.get(name) else {
            return reject(request_error::DOES_NOT_EXIST, "no such track");
        };
        let Ok(filter) = params.subscription_filter() else {
            return reject(request_error::INVALID_RANGE, "bad filter");
        };
        let current = track.group;
        let largest = current
            .and_then(|g| (track.next_object > 0).then(|| Location::new(g, track.next_object - 1)));
        let at_current = |object: u64| current.map_or((0, 0), |g| (g, object));
        let ((start_group, start_object), end_group) = match filter {
            Some(SubscriptionFilter::NextGroupStart) => {
                let next_group = match current {
                    None => 0,
                    Some(u64::MAX) => {
                        return reject(request_error::INVALID_RANGE, "group id space exhausted")
                    }
                    Some(group) => group + 1,
                };
                ((next_group, 0), None)
            }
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
            return reject(request_error::INVALID_RANGE, "range has passed");
        }
        let alias = NEXT_ALIAS.fetch_add(1, Ordering::Relaxed);
        let largest = largest.max(track.largest);
        if let Err(e) = s.accept_subscribe(ep, request_id, alias, largest, track.properties()) {
            return refused(
                request_error::INTERNAL_ERROR,
                &format!("could not accept: {e}"),
            );
        }
        let mut sub = Sub {
            track: name.to_vec(),
            alias,
            start_group,
            start_object,
            end_group,
            paused: params.get_int(param::FORWARD) == Some(0),
            joining: largest,
            awaiting_ok: None,
            open: BTreeMap::new(),
            skip: BTreeSet::new(),
            streams: 0,
        };
        // Catch up on the group in progress.
        if current == Some(start_group) && !sub.paused {
            for o in track.cache.iter().filter(|o| o.id >= start_object) {
                send(s, ep, &mut sub, track.priority, start_group, o);
            }
        }
        self.insert_sub((session, request_id), sub);
        self.tracks
            .get_mut(name)
            .expect("subscribed track")
            .request_group(params);
        PublisherEvent::Subscribed {
            session,
            request_id,
            track: name.to_vec(),
        }
    }

    fn on_update(
        &mut self,
        sessions: &mut impl SessionSet,
        session: SessionId,
        request_id: u64,
        update_id: u64,
        params: &Kvps,
    ) -> PublisherEvent {
        let key = (session, request_id);
        let sub = self.subs.get_mut(&key).expect("known subscription");
        let name = sub.track.clone();
        let track = self.tracks.get_mut(&name).expect("subscribed track");
        let filter = params.subscription_filter();
        let forward = params.get_int(param::FORWARD);
        let invalid = filter.is_err()
            || forward.is_some_and(|value| value > 1)
            || (params.get_int(param::NEW_GROUP_REQUEST).is_some() && !track.dynamic_groups)
            || matches!(filter, Ok(Some(SubscriptionFilter::AbsoluteRange { start, end_group })) if start.group > end_group || track.group.is_some_and(|group| group > end_group));
        let unsupported = [
            param::DELIVERY_TIMEOUT,
            param::SUBSCRIBER_PRIORITY,
            param::GROUP_ORDER,
            param::AUTHORIZATION_TOKEN,
            param::EXPIRES,
        ]
        .into_iter()
        .any(|param| params.get(param).is_some());
        if invalid || unsupported {
            let sub = self.remove_sub(&key).expect("known subscription");
            let (code, reason) = if invalid {
                (request_error::INVALID_RANGE, "invalid subscription update")
            } else {
                (
                    request_error::NOT_SUPPORTED,
                    "unsupported subscription parameter",
                )
            };
            if let Some((s, ep)) = sessions.session(session) {
                let _ = s.reject_update(ep, request_id, update_id, code, reason);
                for stream in sub.open.values() {
                    let _ = s.close_subgroup(ep, *stream);
                }
                let _ = s.publish_done(
                    ep,
                    request_id,
                    publish_done::UPDATE_FAILED,
                    sub.streams,
                    reason,
                );
            }
            return PublisherEvent::Unsubscribed {
                session,
                request_id,
                track: name,
            };
        }
        if let Some(filter) = filter.expect("validated filter") {
            let (start, end) = match filter {
                SubscriptionFilter::NextGroupStart => (
                    Location::new(track.group.map_or(0, |g| g.saturating_add(1)), 0),
                    None,
                ),
                SubscriptionFilter::LargestObject => (track.largest.unwrap_or_default(), None),
                SubscriptionFilter::AbsoluteStart(start) => (start, None),
                SubscriptionFilter::AbsoluteRange { start, end_group } => (start, Some(end_group)),
            };
            sub.start_group = start.group;
            sub.start_object = start.object;
            sub.end_group = end;
        }
        if let Some(forward) = forward {
            sub.paused = forward == 0;
        }
        track.request_group(params);
        let mut reply = Kvps::new();
        if let Some(largest) = track.largest {
            reply.set_largest_object(largest);
        }
        if let Some((s, ep)) = sessions.session(session) {
            let _ = s.accept_update(ep, request_id, update_id, reply);
        }
        PublisherEvent::Updated {
            session,
            request_id,
            track: name,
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
        let t = self.tracks.get(track).ok_or(PublishError::UnknownTrack)?;
        let starts_group = new_group || t.group.is_none();
        let group = if starts_group {
            match t.group {
                Some(g) => g.checked_add(1).ok_or(PublishError::IdExhausted)?,
                None => 0,
            }
        } else {
            t.group.expect("existing group")
        };
        let at = Location::new(group, if starts_group { 0 } else { t.next_object });
        if at.object == u64::MAX {
            return Err(PublishError::IdExhausted);
        }
        let payload = payload.into();
        let (count, bytes) = if starts_group {
            (0, 0)
        } else {
            (t.cache.len(), t.cache_bytes)
        };
        if count >= MAX_CACHED_OBJECTS || payload.len() > MAX_CACHED_BYTES.saturating_sub(bytes) {
            return Err(PublishError::CacheFull);
        }
        // Do not clear the old cache, close streams, or end ranged subscriptions
        // until all checks on the proposed write have succeeded.
        if starts_group {
            self.begin_group(sessions, track, group, false);
        }
        self.advance(sessions, track, at, 0)?;
        self.emit(
            sessions,
            track,
            at.group,
            Cached {
                id: at.object,
                subgroup: 0,
                properties,
                payload,
                status: None,
                datagram: false,
                end_of_group: false,
                priority: None,
            },
        );
        Ok(at)
    }

    /// Writes an object at a location the caller chooses, on subgroup 0.
    /// See [`Publisher::write_object_at`].
    pub fn write_at(
        &mut self,
        sessions: &mut impl SessionSet,
        track: &[u8],
        at: Location,
        properties: Kvps,
        payload: impl Into<Bytes>,
    ) -> Result<(), PublishError> {
        self.write_object_at(sessions, track, at, 0, properties, payload)
    }

    /// Writes an object at a location and subgroup the caller chooses, as a
    /// relay does with what it receives.
    ///
    /// A later group starts that group, and the [`LATE_GROUPS`] groups
    /// before it stay open for objects that arrive late, as they do when a
    /// peer sends its groups on streams of their own; anything older is
    /// refused with [`PublishError::GroupNotAfter`]. Within a subgroup the object
    /// id must go up ([`PublishError::ObjectNotAfter`]); ids may skip, and
    /// subgroups may interleave.
    pub fn write_object_at(
        &mut self,
        sessions: &mut impl SessionSet,
        track: &[u8],
        at: Location,
        subgroup: u64,
        properties: Kvps,
        payload: impl Into<Bytes>,
    ) -> Result<(), PublishError> {
        let c = Cached::object(at.object, subgroup, properties, payload.into());
        self.place(sessions, track, at.group, c)
    }

    /// Writes an end-of-group or end-of-track marker at a location and
    /// subgroup, as a relay does with one it receives. Each subscriber's
    /// stream for that subgroup gets the marker and is closed, and nothing
    /// more can be written to the subgroup. The rules for `at` are those
    /// of [`Publisher::write_object_at`]. [`ObjectStatus::Normal`] writes
    /// an empty object.
    pub fn write_status_at(
        &mut self,
        sessions: &mut impl SessionSet,
        track: &[u8],
        at: Location,
        subgroup: u64,
        status: ObjectStatus,
    ) -> Result<(), PublishError> {
        let mut c = Cached::object(at.object, subgroup, Kvps::new(), Bytes::new());
        c.status = Some(status).filter(|s| *s != ObjectStatus::Normal);
        self.place(sessions, track, at.group, c)
    }

    /// Writes an object as a datagram, as a relay does with one it
    /// receives: each subscriber gets it as a datagram too. A later group
    /// starts that group; the rules for `at` are those of
    /// [`Publisher::write_object_at`], except that datagrams may arrive in
    /// any order within their group. `end_of_group` marks the group's last
    /// object.
    pub fn write_datagram_at(
        &mut self,
        sessions: &mut impl SessionSet,
        track: &[u8],
        at: Location,
        end_of_group: bool,
        properties: Kvps,
        content: DatagramContent,
    ) -> Result<(), PublishError> {
        let mut c = match content {
            DatagramContent::Payload(p) => Cached::object(at.object, 0, properties, p),
            DatagramContent::Status(s) => {
                let mut c = Cached::object(at.object, 0, properties, Bytes::new());
                c.status = Some(s);
                c
            }
        };
        c.datagram = true;
        c.end_of_group = end_of_group;
        self.place(sessions, track, at.group, c)
    }

    /// Passes on an object received from a [`Session`], as a relay does:
    /// a datagram as a datagram, a marker as a marker, and with the
    /// publisher priority it came with (the track's when it came with
    /// none). The rules for its location are those of
    /// [`Publisher::write_object_at`].
    pub fn forward(
        &mut self,
        sessions: &mut impl SessionSet,
        track: &[u8],
        o: &ReceivedObject,
    ) -> Result<(), PublishError> {
        let subgroup = if o.datagram {
            0
        } else {
            o.subgroup_id.unwrap_or(0)
        };
        let mut c = Cached::object(
            o.object_id,
            subgroup,
            o.properties.clone(),
            o.payload.clone(),
        );
        c.status = o.status.filter(|s| *s != ObjectStatus::Normal);
        c.datagram = o.datagram;
        c.end_of_group = o.datagram && o.end_of_group;
        c.priority = o.publisher_priority;
        self.place(sessions, track, o.group_id, c)
    }

    /// Checks where an object of `group` may go, records it and sends it.
    fn place(
        &mut self,
        sessions: &mut impl SessionSet,
        track: &[u8],
        group: u64,
        c: Cached,
    ) -> Result<(), PublishError> {
        if c.id == u64::MAX {
            return Err(PublishError::IdExhausted);
        }
        let t = self.tracks.get(track).ok_or(PublishError::UnknownTrack)?;
        if t.group.is_none_or(|g| group >= g) {
            let (count, bytes) = if t.group == Some(group) {
                (t.cache.len(), t.cache_bytes)
            } else {
                (0, 0)
            };
            if count >= MAX_CACHED_OBJECTS
                || c.payload.len() > MAX_CACHED_BYTES.saturating_sub(bytes)
            {
                return Err(PublishError::CacheFull);
            }
        }
        let at = Location::new(group, c.id);
        if c.datagram {
            // Datagrams may come in any order within their group.
            self.advance_group(sessions, track, group)?;
            let t = self
                .tracks
                .get_mut(track)
                .expect("checked by advance_group");
            if t.group == Some(group) {
                t.next_object = t.next_object.max(c.id + 1);
            }
        } else {
            self.advance(sessions, track, at, c.subgroup)?;
            if c.status.is_some() {
                let t = self.tracks.get_mut(track).expect("checked by advance");
                if let Some(p) = t.progress.get_mut(&(group, c.subgroup)) {
                    p.ended = true;
                }
            }
        }
        self.emit(sessions, track, group, c);
        Ok(())
    }

    /// Starts `group` if it is later than the group in progress; refuses
    /// one older than the groups still open.
    fn advance_group(
        &mut self,
        sessions: &mut impl SessionSet,
        track: &[u8],
        group: u64,
    ) -> Result<(), PublishError> {
        let t = self.tracks.get(track).ok_or(PublishError::UnknownTrack)?;
        match t.group {
            Some(g) if group == g => {}
            Some(g) if group < g && t.oldest.is_some_and(|o| group >= o) => {}
            Some(g) if group < g => return Err(PublishError::GroupNotAfter),
            _ => self.begin_group(sessions, track, group, true),
        }
        Ok(())
    }

    /// Checks that an object may go at `at` on `subgroup`, starting its
    /// group first if it is a later one, and records that it did.
    fn advance(
        &mut self,
        sessions: &mut impl SessionSet,
        track: &[u8],
        at: Location,
        subgroup: u64,
    ) -> Result<(), PublishError> {
        self.advance_group(sessions, track, at.group)?;
        let t = self.tracks.get_mut(track).expect("checked above");
        let p = t.progress.entry((at.group, subgroup)).or_default();
        if p.ended {
            return Err(PublishError::SubgroupEnded);
        }
        if at.object < p.next {
            return Err(PublishError::ObjectNotAfter);
        }
        p.next = at.object + 1;
        if t.group == Some(at.group) {
            t.next_object = t.next_object.max(at.object + 1);
        }
        Ok(())
    }

    /// Sends one object of `group` (the group in progress or the one
    /// before) to every subscriber that wants it, and caches it for late
    /// joiners if it is in the group in progress.
    fn emit(&mut self, sessions: &mut impl SessionSet, track: &[u8], group: u64, o: Cached) {
        let t = self.tracks.get_mut(track).expect("caller checked");
        let priority = t.priority;
        for &(session, rid) in self.by_track.get(track).into_iter().flatten() {
            let sub = self
                .subs
                .get_mut(&(session, rid))
                .expect("indexed subscriber");
            if sub.paused
                || sub.start_group > group
                || (sub.start_group == group && o.id < sub.start_object)
                || sub.end_group.is_some_and(|end| group > end)
            {
                if !o.datagram {
                    let key = (group, o.subgroup);
                    if let Some(stream) = sub.open.remove(&key) {
                        sub.skip.insert(key);
                        if let Some((s, ep)) = sessions.session(session) {
                            let _ = s.reset_subgroup(ep, stream, reset_code::CANCELLED);
                        }
                    }
                }
                continue;
            }
            if let Some((s, ep)) = sessions.session(session) {
                send(s, ep, sub, priority, group, &o);
            }
        }
        let at = Some(Location::new(group, o.id));
        t.largest = t.largest.max(at);
        if t.group == Some(group) {
            t.cache_bytes += o.payload.len();
            t.cache.push(o);
        } else {
            t.before = t.before.max(at);
        }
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
        self.begin_group(sessions, track, group, false);
        Ok(())
    }

    /// Moves the track to `group`. Closes the streams of the groups before
    /// it, unless `keep_late`, which keeps the last [`LATE_GROUPS`] of them
    /// open for objects that arrive late. A group once closed stays closed.
    /// Ends subscriptions whose range is over.
    fn begin_group(
        &mut self,
        sessions: &mut impl SessionSet,
        track: &[u8],
        group: u64,
        keep_late: bool,
    ) {
        let t = self.tracks.get_mut(track).expect("caller checked");
        let oldest = if keep_late {
            let floor = group.saturating_sub(LATE_GROUPS);
            // Groups closed before stay closed.
            match t.oldest {
                Some(o) => o.max(floor),
                None => floor,
            }
        } else {
            group
        };
        t.oldest = Some(oldest);
        t.group = Some(group);
        t.next_object = 0;
        t.cache.clear();
        t.cache_bytes = 0;
        t.before = t.largest.filter(|l| l.group < group).max(t.before);
        t.progress.retain(|&(g, _), _| g >= oldest);
        let mut ended = Vec::new();
        for &(session, rid) in self.by_track.get(track).into_iter().flatten() {
            let sub = self
                .subs
                .get_mut(&(session, rid))
                .expect("indexed subscriber");
            let Some((s, ep)) = sessions.session(session) else {
                ended.push((session, rid));
                continue;
            };
            let over = sub.end_group.is_some_and(|e| group > e);
            sub.open.retain(|&(g, _), st| {
                let keep = !over && g >= oldest;
                if !keep {
                    s.close_subgroup(ep, *st).ok();
                }
                keep
            });
            sub.skip.retain(|&(g, _)| g >= oldest);
            if over {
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
            self.remove_sub(&k);
        }
    }

    /// Ends a track: closes its streams and tells each subscriber with
    /// PUBLISH_DONE. The track stays, and a later write starts a new group.
    pub fn end_track(&mut self, sessions: &mut impl SessionSet, track: &[u8]) {
        let Some(keys) = self.by_track.remove(track) else {
            return;
        };
        for key @ (session, rid) in keys {
            let sub = self.subs.remove(&key).expect("indexed subscriber");
            if let Some((s, ep)) = sessions.session(session) {
                for st in sub.open.values() {
                    s.close_subgroup(ep, *st).ok();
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

/// The range a joining FETCH asks for, given the Joining Location of the
/// subscription it joins (the largest object its SUBSCRIBE_OK or PUBLISH
/// gave), as (start, end) in the form of a standalone FETCH: the end is
/// the last object plus one. `None` for a standalone FETCH.
pub fn joining_range(kind: &FetchKind, joining: Location) -> Option<(Location, Location)> {
    let start = match kind {
        FetchKind::Standalone { .. } => return None,
        FetchKind::RelativeJoining { joining_start, .. } => {
            Location::new(joining.group.saturating_sub(*joining_start), 0)
        }
        FetchKind::AbsoluteJoining { joining_start, .. } => Location::new(*joining_start, 0),
    };
    Some((start, Location::new(joining.group, joining.object + 1)))
}

/// A start location, moved up to the group in progress if it is older: only
/// that group is kept.
fn clamp(l: Location, current: Option<u64>) -> (u64, u64) {
    match current {
        Some(g) if l.group < g => (g, 0),
        _ => (l.group, l.object),
    }
}

/// Sends one object to one subscriber, opening its stream for the
/// subgroup if needed. A marker goes only to a stream already open, and
/// closes it.
fn send(s: &mut Session, ep: &mut Endpoint, sub: &mut Sub, priority: u8, group: u64, o: &Cached) {
    // An object keeps the priority it came with.
    let priority = o.priority.unwrap_or(priority);
    let key = (group, o.subgroup);
    // A failed stream cannot be resumed on a fresh stream halfway
    // through the same subgroup. Remember the failure per subscriber.
    // Other subgroups can still progress, and begin_group retires skip
    // entries once even late objects for that group are out of range.
    if sub.skip.contains(&key) || sub.end_group.is_some_and(|e| group > e) {
        return;
    }
    if o.datagram {
        let content = match o.status {
            Some(status) => DatagramContent::Status(status),
            None => DatagramContent::Payload(o.payload.clone()),
        };
        let d = Datagram {
            track_alias: sub.alias,
            group_id: group,
            object_id: o.id,
            publisher_priority: Some(priority),
            properties: o.properties.clone(),
            end_of_group: o.end_of_group && o.status.is_none(),
            content,
        };
        // A datagram that does not fit or cannot go now is lost, as
        // datagrams may be.
        s.send_datagram(ep, &d).ok();
        return;
    }
    if let Some(status) = o.status {
        if let Some(st) = sub.open.remove(&key) {
            s.write_status(ep, st, o.id, status).ok();
            s.close_subgroup(ep, st).ok();
        }
        return;
    }
    let st = match sub.open.get(&key) {
        Some(&st) => st,
        None => {
            let mut header = SubgroupHeader::new(sub.alias, group, o.subgroup, priority);
            header.has_properties = true;
            match s.open_subgroup(ep, &header) {
                Ok(st) => {
                    sub.open.insert(key, st);
                    sub.streams += 1;
                    st
                }
                Err(_) => {
                    sub.skip.insert(key);
                    return;
                }
            }
        }
    };
    if s.write_object_bytes(ep, st, o.id, &o.properties, o.payload.clone())
        .is_err()
    {
        // Finish the stream rather than leave it open with nothing to come.
        sub.open.remove(&key);
        s.close_subgroup(ep, st).ok();
        sub.skip.insert(key);
    }
}

/// [`Publisher::push`] failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PushError {
    #[error("no such track; add it with add_track first")]
    UnknownTrack,
    /// [`SessionError::StreamLimit`] means the peer takes no more streams
    /// now; a relay answers with PUBLISH_BLOCKED.
    #[error(transparent)]
    Session(SessionError),
}

/// [`Publisher::write`] failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PublishError {
    #[error("the current group cache is full; start a new group")]
    CacheFull,
    #[error("the object or group id space is exhausted")]
    IdExhausted,
    #[error("no such track; add it with add_track first")]
    UnknownTrack,
    #[error("a new group must come after the group in progress")]
    GroupNotAfter,
    #[error("an object must come after the last one written in its subgroup")]
    ObjectNotAfter,
    #[error("the subgroup has ended; nothing can follow its end marker")]
    SubgroupEnded,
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
            .range((session, 0)..=(session, u64::MAX))
            .map(|((_, id), _)| *id)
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

#[cfg(test)]
mod regression_tests {
    use super::*;
    struct Empty;
    impl SessionSet for Empty {
        fn session(&mut self, _: SessionId) -> Option<(&mut Session, &mut Endpoint)> {
            None
        }
    }
    fn publisher() -> Publisher {
        let mut p = Publisher::new(TrackNamespace::from_path("test"));
        p.add_track("video", 128);
        p
    }
    #[test]
    fn exhausted_ids_return_errors_without_advancing() {
        let mut p = publisher();
        assert_eq!(
            p.write_at(
                &mut Empty,
                b"video",
                Location::new(0, u64::MAX),
                Kvps::new(),
                Bytes::new()
            ),
            Err(PublishError::IdExhausted)
        );
        assert_eq!(p.position(b"video"), None);
        p.write_at(
            &mut Empty,
            b"video",
            Location::new(u64::MAX, 0),
            Kvps::new(),
            Bytes::new(),
        )
        .unwrap();
        assert_eq!(
            p.write(&mut Empty, b"video", true, Kvps::new(), Bytes::new()),
            Err(PublishError::IdExhausted)
        );
    }
    #[test]
    fn cache_limits_bound_empty_objects_and_payloads_and_reset_per_group() {
        let mut p = publisher();
        for _ in 0..MAX_CACHED_OBJECTS {
            p.write(&mut Empty, b"video", false, Kvps::new(), Bytes::new())
                .unwrap();
        }
        let position = p.position(b"video");
        assert_eq!(
            p.write(&mut Empty, b"video", false, Kvps::new(), Bytes::new()),
            Err(PublishError::CacheFull)
        );
        assert_eq!(p.position(b"video"), position);
        let data = Bytes::from(vec![0; MAX_CACHED_BYTES / 2]);
        p.write(&mut Empty, b"video", true, Kvps::new(), data.clone())
            .unwrap();
        p.write(&mut Empty, b"video", false, Kvps::new(), data)
            .unwrap();
        assert_eq!(
            p.write(
                &mut Empty,
                b"video",
                false,
                Kvps::new(),
                Bytes::from_static(b"x")
            ),
            Err(PublishError::CacheFull)
        );
        p.write(
            &mut Empty,
            b"video",
            true,
            Kvps::new(),
            Bytes::from_static(b"new group"),
        )
        .unwrap();
        assert_eq!(p.tracks[b"video".as_slice()].cache.len(), 1);
    }
    #[test]
    fn rejected_new_group_does_not_discard_the_current_group() {
        let mut p = publisher();
        let too_large = Bytes::from(vec![0; MAX_CACHED_BYTES + 1]);
        assert_eq!(
            p.write(&mut Empty, b"video", true, Kvps::new(), too_large.clone()),
            Err(PublishError::CacheFull)
        );
        assert_eq!(p.position(b"video"), None);
        p.write(
            &mut Empty,
            b"video",
            false,
            Kvps::new(),
            Bytes::from_static(b"keyframe"),
        )
        .unwrap();
        let position = p.position(b"video");
        let largest = p.largest(b"video");
        assert_eq!(
            p.write(&mut Empty, b"video", true, Kvps::new(), too_large),
            Err(PublishError::CacheFull)
        );
        assert_eq!(p.position(b"video"), position);
        assert_eq!(p.largest(b"video"), largest);
        let track = &p.tracks[b"video".as_slice()];
        assert_eq!(track.cache.len(), 1);
        assert_eq!(track.cache[0].payload, Bytes::from_static(b"keyframe"));
        assert_eq!(track.cache_bytes, 8);
        // Retrying in the original group keeps the next object contiguous.
        assert_eq!(
            p.write(
                &mut Empty,
                b"video",
                false,
                Kvps::new(),
                Bytes::from_static(b"delta")
            )
            .unwrap(),
            Location::new(0, 1)
        );
    }

    #[test]
    fn subscriber_index_tracks_replacement_and_session_cleanup() {
        let mut p = publisher();
        let make = |track: &[u8]| Sub {
            track: track.to_vec(),
            alias: 1,
            start_group: 0,
            start_object: 0,
            end_group: None,
            paused: false,
            joining: None,
            awaiting_ok: None,
            open: BTreeMap::new(),
            skip: BTreeSet::new(),
            streams: 0,
        };
        let key = (crate::quic::ConnectionHandle(1), 0);
        p.insert_sub(key, make(b"video"));
        p.insert_sub((crate::quic::ConnectionHandle(2), 0), make(b"video"));
        assert_eq!(p.subscribers(b"video"), 2);
        p.insert_sub(key, make(b"audio"));
        assert_eq!(p.subscribers(b"video"), 1);
        assert_eq!(p.subscribers(b"audio"), 1);
        p.forget_session(crate::quic::ConnectionHandle(1));
        assert!(!p.by_track.contains_key(b"audio".as_slice()));
        p.remove_sub(&(crate::quic::ConnectionHandle(2), 0));
        assert!(p.by_track.is_empty());
    }
}
