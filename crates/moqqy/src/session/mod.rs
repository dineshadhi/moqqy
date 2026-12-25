//! The MoQ Transport session (draft-18), sans-io.
//!
//! A [`Session`] runs over a [`Transport`]: raw QUIC or WebTransport. Feed
//! it the QUIC events for its connection with [`Session::handle`], read
//! [`Session::poll_event`], and call its methods to subscribe, publish and
//! send objects. Writes are buffered inside the session and flushed as flow
//! control allows, so the application never sees a partial write.
//!
//! What it does:
//!
//! * SETUP on each side's unidirectional control stream; GOAWAY.
//! * Requests on their own bidirectional streams: SUBSCRIBE, PUBLISH,
//!   PUBLISH_NAMESPACE, SUBSCRIBE_NAMESPACE, SUBSCRIBE_TRACKS, FETCH and
//!   TRACK_STATUS, with their answers (SUBSCRIBE_OK, PUBLISH_OK, FETCH_OK,
//!   REQUEST_OK, REQUEST_ERROR) and follow-ups (PUBLISH_DONE, NAMESPACE,
//!   NAMESPACE_DONE, PUBLISH_BLOCKED). A request is cancelled by resetting
//!   its stream ([`Session::cancel_request`]). Requests the session does not
//!   serve get REQUEST_ERROR NOT_SUPPORTED.
//! * Objects on subgroup streams and in datagrams, both ways, and on FETCH
//!   response streams.
//!
//! # Following an object across streams
//!
//! QUIC orders bytes within one stream. SUBSCRIBE_OK and PUBLISH_DONE
//! share the request stream, while objects travel separately. An object
//! can beat the first reply or arrive after the final one. Three
//! identifiers tie the pieces together.
//!
//! * The QUIC stream ID selects a decoder and its partial input.
//! * The request ID identifies the subscription on this connection.
//! * The track alias appears on data streams and datagrams. SUBSCRIBE_OK
//!   supplies the mapping back to the request ID.
//!
//! An object can arrive while that mapping is unknown. The session holds
//! a bounded number of early objects and retries the mapping after an
//! answer. At the other end of the subscription, PUBLISH_DONE declares
//! how many streams to expect. The session tracks both streams seen and
//! streams still open. Zero open streams alone can also mean the first
//! stream has yet to arrive. The grace timer bounds this wait.
//!
//! # Driving a session without a socket driver
//!
//! Route each [`Event`] by connection handle, call [`Session::handle`],
//! then drain [`Session::poll_event`]. Application replies may queue
//! output, so drain [`Endpoint::poll_transmit`] before sleeping. Wake for
//! incoming packets or the earliest endpoint, session, or relay deadline.
//! Use one monotonic clock for all three. After a timer fires, drain events
//! and transmits again, even if no packet arrived.

mod input;
mod streams;
mod transport;

use input::*;
use streams::*;

pub use transport::{Transport, TransportError, TransportEvent, ALPN, H3_ALPN, PROTOCOL};

use crate::coding::param;
use crate::coding::{
    setup_option, Decode, DecodeError, EncodeError, Kvps, Location, Reason, TrackNamespace,
};
use crate::data::{
    DataEvent, DataStreamDecoder, Datagram, DatagramContent, FetchObject, FetchRecord,
    FetchRecordEncoder, ObjectHeader, ObjectStatus, SubgroupEncoder, SubgroupHeader, SubgroupId,
};
use crate::message::{
    self, request_error, reset_code, Fetch, FetchKind, FetchOk, GoAway, GroupOrder, Message,
    Namespace, NamespaceDone, ParamsExt, Publish, PublishBlocked, PublishDone, PublishNamespace,
    PublishOk, RequestError, RequestOk, RequestUpdate, Setup, Subscribe, SubscribeNamespace,
    SubscribeOk, SubscribeTracks, TrackStatus,
};
use crate::quic::{Chunk, ConnectionHandle, Dir, Endpoint, Event, Read, StreamId};
use bytes::{Buf, Bytes};
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

/// MoQT session termination codes (draft-18, section 3.4).
pub mod close_code {
    pub const NO_ERROR: u64 = 0x0;
    pub const INTERNAL_ERROR: u64 = 0x1;
    pub const UNAUTHORIZED: u64 = 0x2;
    pub const PROTOCOL_VIOLATION: u64 = 0x3;
    pub const INVALID_REQUEST_ID: u64 = 0x4;
    pub const GOAWAY_TIMEOUT: u64 = 0x10;
}

/// The largest object this session will assemble in memory.
pub const MAX_OBJECT: usize = 16 * 1024 * 1024;
/// Maximum application data waiting for transport on one subgroup stream.
pub const MAX_STREAM_BACKLOG: usize = 32 * 1024 * 1024;
/// Maximum application data waiting across a session's streams.
pub const MAX_SESSION_BACKLOG: usize = 128 * 1024 * 1024;
/// The largest control message buffered on one stream.
const MAX_CONTROL: usize = 64 * 1024;
/// How much one stream read asks the transport for.
const READ_CHUNK: usize = 16 * 1024;

/// How a client session introduces itself.
#[derive(Debug, Clone, Default)]
pub struct SessionConfig {
    /// Over raw QUIC: the PATH setup option (path and query). Ignored over
    /// WebTransport, where the CONNECT carries the path.
    pub path: Option<String>,
    /// Over raw QUIC: the AUTHORITY setup option.
    pub authority: Option<String>,
    /// Sent as MOQT_IMPLEMENTATION.
    pub implementation: Option<String>,
}

/// An object that arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceivedObject {
    pub track_alias: u64,
    /// The subscription (or PUBLISH) the alias belongs to, if known.
    pub request_id: Option<u64>,
    pub group_id: u64,
    /// `None` for datagrams.
    pub subgroup_id: Option<u64>,
    pub object_id: u64,
    pub publisher_priority: Option<u8>,
    pub properties: Kvps,
    pub payload: Bytes,
    /// Set for objects that carry a status instead of a payload, such as
    /// end of group. An object with an empty payload is a normal object,
    /// so its status is `None`, never `Some(ObjectStatus::Normal)`.
    pub status: Option<ObjectStatus>,
    pub datagram: bool,
    /// A datagram marked as the last object of its group. Always false for
    /// objects that came on a subgroup stream, which mark the end of a
    /// group with an end-of-group status instead.
    pub end_of_group: bool,
}

/// An object that arrived on the response stream of a FETCH of ours.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchedObject {
    /// The FETCH it answers.
    pub request_id: u64,
    pub group_id: u64,
    /// `None` when the object was published as a datagram.
    pub subgroup_id: Option<u64>,
    pub object_id: u64,
    pub publisher_priority: u8,
    pub properties: Kvps,
    pub payload: Bytes,
}

impl FetchedObject {
    pub fn location(&self) -> Location {
        Location::new(self.group_id, self.object_id)
    }
}

/// The group order a FETCH asks for in its GROUP_ORDER parameter;
/// ascending when it names none.
pub fn fetch_order(params: &Kvps) -> GroupOrder {
    match params.get_int(param::GROUP_ORDER) {
        Some(2) => GroupOrder::Descending,
        _ => GroupOrder::Ascending,
    }
}

/// Things that happened on the session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionEvent {
    /// Server over WebTransport: a client asked for a session at `path`
    /// (path and query). Answer with [`Session::accept`] or
    /// [`Session::reject`]. Over raw QUIC the path is in the client's SETUP
    /// instead, in [`SessionEvent::Ready`]'s options.
    Requested {
        authority: String,
        path: String,
    },
    /// Both SETUPs are exchanged; requests can be sent.
    Ready {
        peer_options: Kvps,
    },

    /// The peer wants a track we publish. Answer with
    /// [`Session::accept_subscribe`] or [`Session::reject_request`].
    SubscribeRequested {
        request_id: u64,
        namespace: TrackNamespace,
        name: Vec<u8>,
        params: Kvps,
    },
    /// The peer announced a namespace. Answer with [`Session::accept_request`]
    /// or [`Session::reject_request`].
    NamespacePublished {
        request_id: u64,
        namespace: TrackNamespace,
        params: Kvps,
    },
    /// The peer wants to push a track to us. Answer with
    /// [`Session::accept_publish`] or [`Session::reject_request`].
    PublishRequested {
        request_id: u64,
        namespace: TrackNamespace,
        name: Vec<u8>,
        track_alias: u64,
        params: Kvps,
        track_properties: Kvps,
    },
    /// The peer wants to hear about namespaces under `prefix`.
    NamespaceSubscribeRequested {
        request_id: u64,
        prefix: TrackNamespace,
        params: Kvps,
    },
    /// The peer wants a PUBLISH for every track under `prefix`, now and
    /// later (SUBSCRIBE_TRACKS). Answer with [`Session::accept_request`] or
    /// [`Session::reject_request`]; the request stream closing ends it
    /// ([`SessionEvent::RequestClosed`]).
    TracksSubscribeRequested {
        request_id: u64,
        prefix: TrackNamespace,
        params: Kvps,
    },
    /// The peer could not send a PUBLISH for a track under the prefix of
    /// our SUBSCRIBE_TRACKS `request_id` (PUBLISH_BLOCKED); SUBSCRIBE to it
    /// instead. `suffix` follows the prefix.
    PublishBlocked {
        request_id: u64,
        suffix: TrackNamespace,
        name: Vec<u8>,
    },
    /// The peer asked for past objects of a track (FETCH). Answer with
    /// [`Session::accept_fetch`] or [`Session::reject_request`], and send
    /// the objects with [`Session::open_fetch`],
    /// [`Session::write_fetch`] and [`Session::finish_fetch`]. A joining
    /// fetch names one of the peer's subscriptions on this session.
    FetchRequested {
        request_id: u64,
        kind: FetchKind,
        params: Kvps,
    },
    /// An update to an existing request. Answer in stream order with
    /// [`Session::accept_update`] or [`Session::reject_update`].
    RequestUpdate {
        request_id: u64,
        update_id: u64,
        params: Kvps,
    },
    UpdateOk {
        request_id: u64,
        update_id: u64,
        params: Kvps,
    },
    UpdateError {
        request_id: u64,
        update_id: u64,
        code: u64,
        reason: String,
    },
    /// The peer asked for a track's status.
    TrackStatusRequested {
        request_id: u64,
        namespace: TrackNamespace,
        name: Vec<u8>,
        params: Kvps,
    },
    /// The peer cancelled a subscription we serve.
    Unsubscribed {
        request_id: u64,
    },
    /// The peer withdrew a namespace it had published.
    NamespaceDone {
        request_id: u64,
    },
    /// NAMESPACE on a namespace subscription of ours: the namespace
    /// `suffix` (what follows the subscribed prefix) is published.
    NamespaceAdded {
        request_id: u64,
        suffix: TrackNamespace,
    },
    /// NAMESPACE_DONE on a namespace subscription of ours: `suffix` is no
    /// longer published.
    NamespaceRemoved {
        request_id: u64,
        suffix: TrackNamespace,
    },

    SubscribeOk {
        request_id: u64,
        track_alias: u64,
        params: Kvps,
        track_properties: Kvps,
    },
    PublishOk {
        request_id: u64,
        params: Kvps,
    },
    /// FETCH_OK for a FETCH of ours. Its objects may come before or after.
    FetchOk {
        request_id: u64,
        end_of_track: bool,
        /// The last object of the response, plus one (object 0 means the
        /// whole group), as in the FETCH.
        end_location: Location,
        params: Kvps,
        track_properties: Kvps,
    },
    /// REQUEST_OK for a PUBLISH_NAMESPACE, SUBSCRIBE_NAMESPACE or TRACK_STATUS.
    RequestOk {
        request_id: u64,
        params: Kvps,
        track_properties: Kvps,
    },
    RequestError {
        request_id: u64,
        code: u64,
        retry_interval: u64,
        reason: String,
    },
    /// The publisher finished a subscription.
    PublishDone {
        request_id: u64,
        status_code: u64,
        stream_count: u64,
        reason: String,
    },
    /// A request's stream ended or was reset with no answer to report.
    RequestClosed {
        request_id: u64,
    },

    Object(ReceivedObject),
    /// An object on the response stream of a FETCH of ours.
    FetchObject(FetchedObject),
    /// On the response stream of a FETCH of ours: the objects up to and
    /// including `end` do not exist, or, when `unknown` is set, the
    /// publisher does not know whether they do.
    FetchSkipped {
        request_id: u64,
        end: Location,
        unknown: bool,
    },
    /// The response stream of a FETCH of ours ended: `complete` when it
    /// ended with a FIN (every object in the range has been sent), false
    /// when it was reset.
    FetchDone {
        request_id: u64,
        complete: bool,
    },
    /// The peer asked us to move to `uri` (empty means reconnect to the same).
    GoAway {
        uri: Vec<u8>,
    },
    /// The session is over.
    Closed {
        reason: String,
    },
}

/// A session call failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SessionError {
    #[error("the subscriber output backlog is full")]
    Backpressure,
    #[error("the session is not ready")]
    NotReady,
    #[error("no such request {0}")]
    UnknownRequest(u64),
    #[error("no such stream")]
    UnknownStream,
    #[error("the peer allows no more streams now; wait for StreamsAvailable")]
    StreamLimit,
    #[error("cannot encode: {0}")]
    Encode(#[from] EncodeError),
    #[error("transport: {0}")]
    Transport(#[from] TransportError),
    #[error("the session is closed")]
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Client,
    Server,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Connecting,
    /// Our SETUP is sent (client) or not yet (server); waiting for theirs.
    SetupSent,
    Ready,
    Closed,
}

/// What a request stream is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReqKind {
    // We sent the request.
    Subscribe,
    Publish,
    PublishNamespace,
    SubscribeNamespace,
    SubscribeTracks,
    TrackStatus,
    Fetch,
    // The peer sent the request.
    Subscribed,
    PublishReceived,
    NamespacePublished,
    NamespaceSubscribed,
    TracksSubscribed,
    TrackStatusAsked,
    Fetched,
    /// Not known yet: waiting for the first message.
    Unknown,
}

#[derive(Debug)]
struct ReqStream {
    request_id: Option<u64>,
    kind: ReqKind,
    inbuf: Vec<u8>,
    /// We have answered (incoming) or been answered (outgoing).
    answered: bool,
    /// Its final message was seen; the stream ending says nothing more.
    done: bool,
    incoming_updates: VecDeque<u64>,
    outgoing_updates: VecDeque<u64>,
}

impl ReqStream {
    fn new(request_id: Option<u64>, kind: ReqKind) -> ReqStream {
        ReqStream {
            request_id,
            kind,
            inbuf: Vec::new(),
            answered: false,
            done: false,
            incoming_updates: VecDeque::new(),
            outgoing_updates: VecDeque::new(),
        }
    }
}

/// A MoQ Transport session on one connection.
#[derive(Debug)]
pub struct Session {
    transport: Transport,
    role: Role,
    state: State,
    config: SessionConfig,
    next_request_id: u64,
    control_out: Option<StreamId>,
    control_in: Option<StreamId>,
    /// Every open stream; see [`Stream`].
    streams: HashMap<StreamId, Stream>,
    /// Bytes queued across all streams.
    out_bytes: usize,
    /// Request id to its request stream.
    by_request: HashMap<u64, StreamId>,
    /// SUBSCRIBEs of ours with no answer yet: while there are any, objects
    /// with an unknown alias are held.
    unanswered_subscribes: usize,
    peer_request_ids: HashSet<u64>,
    /// Track alias to the request it arrived under.
    aliases: HashMap<u64, u64>,
    /// FETCHes of ours whose response stream may still come or is open,
    /// with the group order asked for.
    fetches_in: HashMap<u64, GroupOrder>,
    /// Response streams of the peer's FETCHes, by request id.
    fetches_out: HashMap<u64, StreamId>,
    /// Request streams whose side we end once the event is handled.
    to_finish: Vec<StreamId>,
    events: VecDeque<SessionEvent>,
    /// Objects whose alias is not known yet, held while a SUBSCRIBE of ours
    /// waits for its answer (the data can overtake SUBSCRIBE_OK).
    held: Vec<ReceivedObject>,
    held_bytes: usize,
    /// Reused for stream reads.
    scratch: Vec<u8>,
    /// Data streams per track alias: how many have started, and how many of
    /// those are still open.
    alias_streams: HashMap<u64, AliasStreams>,
    /// PUBLISH_DONEs held until the data streams they count have arrived
    /// and ended, so no object comes after the end of its subscription.
    pending_done: Vec<PendingDone>,
    /// The time of the event being handled.
    now: Option<Instant>,
    /// The options of the peer's SETUP, once it has arrived.
    peer_options: Option<Kvps>,
}

/// How long a PUBLISH_DONE waits for the data streams it counts. A peer
/// whose count is wrong (or whose streams were reset before their header)
/// must not hold the subscription open for ever.
const DONE_GRACE: Duration = Duration::from_secs(2);

#[derive(Debug, Default, Clone, Copy)]
struct AliasStreams {
    seen: u64,
    open: u64,
}

#[derive(Debug)]
struct PendingDone {
    request_id: u64,
    track_alias: u64,
    stream_count: u64,
    event: SessionEvent,
    /// Reported anyway after this time.
    deadline: Option<Instant>,
}

impl Session {
    /// A client session. It sends SETUP once the transport is ready.
    pub fn client(transport: Transport, config: SessionConfig) -> Session {
        Session::new(transport, Role::Client, config)
    }

    /// A server session. It answers the client's SETUP with its own.
    pub fn server(transport: Transport) -> Session {
        Session::new(transport, Role::Server, SessionConfig::default())
    }

    fn new(transport: Transport, role: Role, config: SessionConfig) -> Session {
        Session {
            transport,
            role,
            state: State::Connecting,
            config,
            next_request_id: if role == Role::Client { 0 } else { 1 },
            control_out: None,
            control_in: None,
            streams: HashMap::new(),
            out_bytes: 0,
            by_request: HashMap::new(),
            unanswered_subscribes: 0,
            peer_request_ids: HashSet::new(),
            aliases: HashMap::new(),
            fetches_in: HashMap::new(),
            fetches_out: HashMap::new(),
            to_finish: Vec::new(),
            events: VecDeque::new(),
            held: Vec::new(),
            held_bytes: 0,
            scratch: vec![0; READ_CHUNK],
            alias_streams: HashMap::new(),
            pending_done: Vec::new(),
            peer_options: None,
            now: None,
        }
    }

    pub fn connection(&self) -> ConnectionHandle {
        self.transport.connection()
    }

    pub fn transport(&self) -> &Transport {
        &self.transport
    }

    /// The options of the peer's SETUP, once the session is ready.
    pub fn peer_options(&self) -> Option<&Kvps> {
        self.peer_options.as_ref()
    }

    /// The software the peer named in its SETUP (MOQT_IMPLEMENTATION), if
    /// it named any.
    pub fn peer_implementation(&self) -> Option<String> {
        let bytes = self
            .peer_options
            .as_ref()?
            .get_bytes(setup_option::MOQT_IMPLEMENTATION)?;
        Some(String::from_utf8_lossy(bytes).into_owned())
    }

    pub fn is_ready(&self) -> bool {
        self.state == State::Ready
    }

    pub fn is_closed(&self) -> bool {
        self.state == State::Closed
    }

    /// The next session deadline, independent of QUIC's loss and idle timers.
    ///
    /// A sans-I/O driver should wake at the earlier of this deadline and
    /// [`Endpoint::poll_timeout`]. The blocking and Tokio drivers do this
    /// automatically. No timer is needed while all stream counts agree.
    pub fn poll_timeout(&self) -> Option<Instant> {
        self.pending_done.iter().filter_map(|p| p.deadline).min()
    }

    /// Releases overdue PUBLISH_DONE events even on a quiet connection.
    /// Drain [`Session::poll_event`] after calling this with the same clock
    /// used for [`Session::handle`].
    pub fn handle_timeout(&mut self, now: Instant) {
        if self.poll_timeout().is_some_and(|deadline| deadline <= now) {
            self.now = Some(now);
            self.release_done();
        }
    }

    pub fn poll_event(&mut self) -> Option<SessionEvent> {
        self.events.pop_front()
    }

    // ---------------------------------------------------------------
    // Driving the session
    // ---------------------------------------------------------------

    /// Handles one QUIC event. Events for other connections are ignored.
    pub fn handle(
        &mut self,
        ep: &mut Endpoint,
        now: Instant,
        conn: ConnectionHandle,
        event: &Event,
    ) {
        if conn != self.connection() || self.state == State::Closed {
            return;
        }
        self.now = Some(now);
        let mut tev = Vec::new();
        self.transport.handle(ep, now, conn, event, &mut tev);
        for e in tev {
            if let Err(reason) = self.on_transport(ep, e) {
                self.fail(ep, now, close_code::PROTOCOL_VIOLATION, &reason);
                return;
            }
        }
        for id in std::mem::take(&mut self.to_finish) {
            if self.req(id).is_none() {
                continue;
            }
            self.finish(ep, id);
            if self.streams.get(&id).is_some_and(|st| st.read_over) {
                self.remove_request(id);
            }
        }
        self.release_done();
    }

    fn fail(&mut self, ep: &mut Endpoint, now: Instant, code: u64, reason: &str) {
        tracing::debug!(code, reason, "closing MoQT session");
        self.transport.close(ep, now, code, reason);
        self.closed(reason.to_string());
    }

    fn closed(&mut self, reason: String) {
        if self.state != State::Closed {
            self.state = State::Closed;
            for p in std::mem::take(&mut self.pending_done) {
                self.events.push_back(p.event);
            }
            self.events.push_back(SessionEvent::Closed { reason });
        }
    }

    fn on_transport(&mut self, ep: &mut Endpoint, e: TransportEvent) -> Result<(), String> {
        match e {
            TransportEvent::Requested(req) => {
                self.events.push_back(SessionEvent::Requested {
                    path: req.path,
                    authority: req.authority,
                });
            }
            TransportEvent::Ready => self.on_ready(ep).map_err(|e| e.to_string())?,
            TransportEvent::StreamOpened(id) => {
                let kind = if id.is_uni() {
                    StreamKind::Unclassified(Vec::new())
                } else {
                    StreamKind::Request(Box::new(ReqStream::new(None, ReqKind::Unknown)))
                };
                self.streams.insert(id, Stream::new(id, kind, false));
                self.on_readable(ep, id)?;
            }
            TransportEvent::Readable(id) => self.on_readable(ep, id)?,
            TransportEvent::Writable(id) => self.flush(ep, id),
            TransportEvent::StreamStopped { id, .. } => {
                if Some(id) == self.control_out {
                    return Err("peer stopped our control stream".into());
                }
                self.discard_output(id);
                if let Some(st) = self.streams.get_mut(&id) {
                    if matches!(
                        st.kind,
                        StreamKind::SubgroupOut(_) | StreamKind::FetchOut(_)
                    ) {
                        st.kind = StreamKind::Done;
                    }
                }
                self.retire(id);
            }
            TransportEvent::StreamsAvailable(_) => {}
            TransportEvent::DatagramReceived => {
                while let Some(d) = self.transport.recv_datagram(ep) {
                    let dg = Datagram::decode_bytes(d).map_err(|e| format!("bad datagram: {e}"))?;
                    let (payload, status) = match dg.content {
                        DatagramContent::Payload(p) => (p, None),
                        DatagramContent::Status(s) => (Bytes::new(), Some(s)),
                    };
                    self.emit_object(ReceivedObject {
                        track_alias: dg.track_alias,
                        request_id: None,
                        group_id: dg.group_id,
                        subgroup_id: None,
                        object_id: dg.object_id,
                        publisher_priority: dg.publisher_priority,
                        properties: dg.properties,
                        payload,
                        status,
                        datagram: true,
                        end_of_group: dg.end_of_group,
                    });
                }
            }
            TransportEvent::Closed(reason) => self.closed(reason),
        }
        Ok(())
    }

    /// Server over WebTransport: accepts the session that
    /// [`SessionEvent::Requested`] asked for, agreeing on `moqt-18`.
    pub fn accept(&mut self, ep: &mut Endpoint) -> Result<(), SessionError> {
        self.transport.accept(ep)?;
        Ok(())
    }

    /// Server over WebTransport: refuses the session that
    /// [`SessionEvent::Requested`] asked for with an HTTP status.
    pub fn reject(&mut self, ep: &mut Endpoint, status: u16) -> Result<(), SessionError> {
        self.transport.reject(ep, status)?;
        self.closed(format!("rejected with {status}"));
        Ok(())
    }

    fn on_ready(&mut self, ep: &mut Endpoint) -> Result<(), SessionError> {
        if self.state != State::Connecting {
            return Ok(());
        }
        self.state = State::SetupSent;
        if self.role == Role::Client {
            self.send_setup(ep)?;
        }
        Ok(())
    }

    fn send_setup(&mut self, ep: &mut Endpoint) -> Result<(), SessionError> {
        let id = self.open(ep, Dir::Uni, StreamKind::ControlOut)?;
        self.control_out = Some(id);
        let mut setup = Setup::default();
        if self.role == Role::Client && !self.transport.is_webtransport() {
            if let Some(p) = &self.config.path {
                setup
                    .options
                    .set_bytes(setup_option::PATH, p.as_bytes().to_vec());
            }
            if let Some(a) = &self.config.authority {
                setup
                    .options
                    .set_bytes(setup_option::AUTHORITY, a.as_bytes().to_vec());
            }
        }
        let imp = self
            .config
            .implementation
            .clone()
            .unwrap_or_else(|| format!("moqqy/{}", env!("CARGO_PKG_VERSION")));
        setup
            .options
            .set_bytes(setup_option::MOQT_IMPLEMENTATION, imp.into_bytes());
        let mut buf = Vec::new();
        setup.encode(&mut buf)?;
        self.send(ep, id, buf, false);
        Ok(())
    }

    fn ready(&self) -> Result<(), SessionError> {
        match self.state {
            State::Ready => Ok(()),
            State::Closed => Err(SessionError::Closed),
            _ => Err(SessionError::NotReady),
        }
    }

    fn new_request(
        &mut self,
        ep: &mut Endpoint,
        kind: ReqKind,
        build: impl FnOnce(u64) -> Message,
    ) -> Result<u64, SessionError> {
        self.ready()?;
        let rid = self.next_request_id;
        // Encoded before the stream opens, so a bad message opens nothing.
        let bytes = build(rid).to_vec()?;
        let request = StreamKind::Request(Box::new(ReqStream::new(Some(rid), kind)));
        let id = self.open(ep, Dir::Bi, request)?;
        self.next_request_id += 2;
        if kind == ReqKind::Subscribe {
            self.unanswered_subscribes += 1;
        }
        self.by_request.insert(rid, id);
        self.send(ep, id, bytes, false);
        Ok(rid)
    }

    fn request_stream(&self, rid: u64) -> Result<StreamId, SessionError> {
        self.by_request
            .get(&rid)
            .copied()
            .ok_or(SessionError::UnknownRequest(rid))
    }

    fn reply(
        &mut self,
        ep: &mut Endpoint,
        rid: u64,
        msg: Message,
        fin: bool,
    ) -> Result<(), SessionError> {
        let id = self.request_stream(rid)?;
        let bytes = msg.to_vec()?;
        self.mark_answered(id);
        if let Some(r) = self.req_mut(id) {
            // Ending our side ends the request; its stream closing is no news.
            r.done |= fin;
        }
        self.send(ep, id, bytes, fin);
        Ok(())
    }

    fn answer_error(&mut self, ep: &mut Endpoint, id: StreamId, code: u64, reason: &str) {
        let msg = Message::RequestError(RequestError {
            error_code: code,
            retry_interval: 0,
            reason: Reason::new(reason),
        });
        if let Ok(bytes) = msg.to_vec() {
            self.send(ep, id, bytes, true);
        }
    }

    // ---------------------------------------------------------------
    // Subscriber
    // ---------------------------------------------------------------

    /// Subscribes to a track. Set the subscription filter and other
    /// parameters in `params` (see [`crate::message::ParamsExt`]). Returns
    /// the request id; the answer is [`SessionEvent::SubscribeOk`] or
    /// [`SessionEvent::RequestError`].
    pub fn subscribe(
        &mut self,
        ep: &mut Endpoint,
        namespace: TrackNamespace,
        name: impl Into<Vec<u8>>,
        params: Kvps,
    ) -> Result<u64, SessionError> {
        let name = name.into();
        self.new_request(ep, ReqKind::Subscribe, |request_id| {
            Message::Subscribe(Subscribe {
                request_id,
                namespace,
                name,
                params,
            })
        })
    }

    /// Cancels a subscription (draft-18 has no UNSUBSCRIBE message: the
    /// request stream is reset). Same as [`Session::cancel_request`].
    pub fn unsubscribe(&mut self, ep: &mut Endpoint, request_id: u64) -> Result<(), SessionError> {
        self.cancel_request(ep, request_id)
    }

    /// Cancels any request, ours or the peer's (draft-18 §3.3.2): resets
    /// both directions of its stream with CANCELLED and forgets it, with no
    /// event. This unsubscribes, withdraws a PUBLISH_NAMESPACE, ends a
    /// SUBSCRIBE_NAMESPACE, or revokes a namespace we accepted.
    pub fn cancel_request(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
    ) -> Result<(), SessionError> {
        let id = self.request_stream(request_id)?;
        self.remove_request(id);
        // Either direction may already be over; that is not an error.
        let _ = self.reset_stream(ep, id, reset_code::CANCELLED);
        self.stop_stream(ep, id, reset_code::CANCELLED);
        self.discard_incoming_fetch(ep, request_id);
        if let Some(stream) = self.fetches_out.remove(&request_id) {
            let _ = self.reset_stream(ep, stream, reset_code::CANCELLED);
        }
        self.pending_done.retain(|p| p.request_id != request_id);
        self.forget_alias(request_id);
        self.release_held();
        Ok(())
    }

    /// Asks for past objects of a track with FETCH. Set GROUP_ORDER and
    /// other parameters in `params`. Returns the request id; the answer is
    /// [`SessionEvent::FetchOk`] or [`SessionEvent::RequestError`], the
    /// objects come as [`SessionEvent::FetchObject`] (and
    /// [`SessionEvent::FetchSkipped`]), and [`SessionEvent::FetchDone`]
    /// ends them.
    pub fn fetch(
        &mut self,
        ep: &mut Endpoint,
        kind: FetchKind,
        params: Kvps,
    ) -> Result<u64, SessionError> {
        let order = fetch_order(&params);
        let rid = self.new_request(ep, ReqKind::Fetch, |request_id| {
            Message::Fetch(Fetch {
                request_id,
                kind,
                params,
            })
        })?;
        self.fetches_in.insert(rid, order);
        Ok(rid)
    }

    /// Accepts a FETCH from the peer with FETCH_OK. `end_location` is the
    /// last object the response covers, plus one, as in the FETCH. The
    /// objects can be sent before or after.
    pub fn accept_fetch(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        end_of_track: bool,
        end_location: Location,
        track_properties: Kvps,
    ) -> Result<(), SessionError> {
        self.reply(
            ep,
            request_id,
            Message::FetchOk(FetchOk {
                end_of_track,
                end_location,
                params: Kvps::new(),
                track_properties,
            }),
            false,
        )
    }

    fn peer_fetch(&self, request_id: u64) -> Result<StreamId, SessionError> {
        let id = self.request_stream(request_id)?;
        match self.req(id) {
            Some(r) if r.kind == ReqKind::Fetched => Ok(id),
            _ => Err(SessionError::UnknownRequest(request_id)),
        }
    }

    /// Opens the response stream of a FETCH from the peer, for objects in
    /// `order` (the FETCH's GROUP_ORDER; see [`fetch_order`]).
    pub fn open_fetch(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        order: GroupOrder,
    ) -> Result<(), SessionError> {
        self.ready()?;
        self.peer_fetch(request_id)?;
        if self.fetches_out.contains_key(&request_id) {
            return Ok(());
        }
        let mut buf = Vec::new();
        FetchRecordEncoder::header(request_id, &mut buf)?;
        let id = self.open(
            ep,
            Dir::Uni,
            StreamKind::FetchOut(FetchRecordEncoder::new(order)),
        )?;
        self.fetches_out.insert(request_id, id);
        self.send(ep, id, buf, false);
        Ok(())
    }

    /// Writes one record to the response stream of a FETCH from the peer.
    /// An object's payload length is taken from `payload`; records other
    /// than objects take an empty payload.
    pub fn write_fetch(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        record: &FetchRecord,
        payload: &[u8],
    ) -> Result<(), SessionError> {
        self.write_fetch_bytes(ep, request_id, record, Bytes::copy_from_slice(payload))
    }

    /// [`Session::write_fetch`] with a shared payload, which is queued
    /// without being copied, as [`Session::write_object_bytes`] does.
    pub fn write_fetch_bytes(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        record: &FetchRecord,
        payload: Bytes,
    ) -> Result<(), SessionError> {
        let stream = *self
            .fetches_out
            .get(&request_id)
            .ok_or(SessionError::UnknownRequest(request_id))?;
        let Some(StreamKind::FetchOut(enc)) = self.streams.get_mut(&stream).map(|st| &mut st.kind)
        else {
            return Err(SessionError::UnknownRequest(request_id));
        };
        let mut header = Vec::with_capacity(16);
        match record {
            FetchRecord::Object(o) => {
                let mut o = o.clone();
                o.payload_len = payload.len() as u64;
                enc.encode(&FetchRecord::Object(o), &mut header)?;
            }
            other => enc.encode(other, &mut header)?,
        }
        // Header and payload are queued together, then flushed, in order.
        self.queue_output(stream, Bytes::from(header), false);
        if matches!(record, FetchRecord::Object(_)) {
            self.queue_output(stream, payload, false);
        }
        self.flush(ep, stream);
        Ok(())
    }

    /// Ends a FETCH from the peer once its objects are written: the
    /// response stream ends with a FIN (opened first, empty, if it never
    /// was), and so does our side of the request.
    pub fn finish_fetch(&mut self, ep: &mut Endpoint, request_id: u64) -> Result<(), SessionError> {
        if !self.fetches_out.contains_key(&request_id) {
            self.open_fetch(ep, request_id, GroupOrder::Ascending)?;
        }
        if let Some(stream) = self.fetches_out.remove(&request_id) {
            self.finish(ep, stream);
        }
        let id = self.peer_fetch(request_id)?;
        self.finish(ep, id);
        self.forget_request(ep, request_id);
        Ok(())
    }

    /// Accepts a PUBLISH from the peer.
    pub fn accept_publish(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        params: Kvps,
    ) -> Result<(), SessionError> {
        self.reply(
            ep,
            request_id,
            Message::PublishOk(PublishOk { params }),
            false,
        )
    }

    /// Asks to hear about namespaces under `prefix`.
    pub fn subscribe_namespace(
        &mut self,
        ep: &mut Endpoint,
        prefix: TrackNamespace,
        params: Kvps,
    ) -> Result<u64, SessionError> {
        self.new_request(ep, ReqKind::SubscribeNamespace, |request_id| {
            Message::SubscribeNamespace(SubscribeNamespace {
                request_id,
                prefix,
                params,
            })
        })
    }

    /// Asks for a PUBLISH for every track under `prefix`, now and later
    /// (SUBSCRIBE_TRACKS). The answer is [`SessionEvent::RequestOk`] or
    /// [`SessionEvent::RequestError`]; then each track comes as
    /// [`SessionEvent::PublishRequested`]. [`Session::cancel_request`]
    /// stops new ones.
    pub fn subscribe_tracks(
        &mut self,
        ep: &mut Endpoint,
        prefix: TrackNamespace,
        params: Kvps,
    ) -> Result<u64, SessionError> {
        self.new_request(ep, ReqKind::SubscribeTracks, |request_id| {
            Message::SubscribeTracks(SubscribeTracks {
                request_id,
                prefix,
                params,
            })
        })
    }

    /// Tells the peer that a track under its SUBSCRIBE_TRACKS `request_id`
    /// could not be published to it (PUBLISH_BLOCKED). `suffix` follows
    /// the prefix.
    pub fn publish_blocked(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        suffix: TrackNamespace,
        name: impl Into<Vec<u8>>,
    ) -> Result<(), SessionError> {
        let msg = Message::PublishBlocked(PublishBlocked {
            suffix,
            name: name.into(),
        });
        self.reply(ep, request_id, msg, false)
    }

    /// Sends an update on an established request stream. Replies are
    /// correlated in send order because REQUEST_OK carries no request ID.
    pub fn update_request(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        params: Kvps,
    ) -> Result<u64, SessionError> {
        let id = self.request_stream(request_id)?;
        let req =
            request_mut(&mut self.streams, id).ok_or(SessionError::UnknownRequest(request_id))?;
        if !req.answered
            || req.done
            || !matches!(
                req.kind,
                ReqKind::Subscribe
                    | ReqKind::PublishReceived
                    | ReqKind::Publish
                    | ReqKind::Fetch
                    | ReqKind::PublishNamespace
                    | ReqKind::SubscribeNamespace
                    | ReqKind::SubscribeTracks
            )
        {
            return Err(SessionError::UnknownRequest(request_id));
        }
        let update_id = self.next_request_id;
        let bytes = Message::RequestUpdate(RequestUpdate {
            request_id: update_id,
            params,
        })
        .to_vec()?;
        self.next_request_id += 2;
        req.outgoing_updates.push_back(update_id);
        self.send(ep, id, bytes, false);
        Ok(update_id)
    }

    /// Acknowledges the oldest outstanding update on the request stream.
    pub fn accept_update(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        update_id: u64,
        params: Kvps,
    ) -> Result<(), SessionError> {
        self.reply_update(
            ep,
            request_id,
            update_id,
            Message::RequestOk(RequestOk {
                params,
                track_properties: Kvps::new(),
            }),
        )
    }

    /// Rejects the oldest outstanding update. For a subscription the caller
    /// must follow with PUBLISH_DONE. Other request types finish here.
    pub fn reject_update(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        update_id: u64,
        code: u64,
        reason: &str,
    ) -> Result<(), SessionError> {
        let id = self.request_stream(request_id)?;
        let kind = self
            .req(id)
            .ok_or(SessionError::UnknownRequest(request_id))?
            .kind;
        self.reply_update(
            ep,
            request_id,
            update_id,
            Message::RequestError(RequestError {
                error_code: code,
                retry_interval: 0,
                reason: Reason::new(reason),
            }),
        )?;
        if !matches!(kind, ReqKind::Subscribed | ReqKind::Publish) {
            self.finish(ep, id);
            self.forget_request(ep, request_id);
        }
        Ok(())
    }

    fn reply_update(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        update_id: u64,
        message: Message,
    ) -> Result<(), SessionError> {
        let id = self.request_stream(request_id)?;
        let req =
            request_mut(&mut self.streams, id).ok_or(SessionError::UnknownRequest(request_id))?;
        if req.incoming_updates.front() != Some(&update_id) {
            return Err(SessionError::UnknownRequest(update_id));
        }
        let bytes = message.to_vec()?;
        req.incoming_updates.pop_front();
        self.send(ep, id, bytes, false);
        Ok(())
    }

    /// Asks for a track's status.
    pub fn track_status(
        &mut self,
        ep: &mut Endpoint,
        namespace: TrackNamespace,
        name: impl Into<Vec<u8>>,
        params: Kvps,
    ) -> Result<u64, SessionError> {
        let name = name.into();
        self.new_request(ep, ReqKind::TrackStatus, |request_id| {
            Message::TrackStatus(TrackStatus {
                request_id,
                namespace,
                name,
                params,
            })
        })
    }

    // ---------------------------------------------------------------
    // Publisher
    // ---------------------------------------------------------------

    /// Announces a namespace. The answer is [`SessionEvent::RequestOk`] or
    /// [`SessionEvent::RequestError`].
    pub fn publish_namespace(
        &mut self,
        ep: &mut Endpoint,
        namespace: TrackNamespace,
        params: Kvps,
    ) -> Result<u64, SessionError> {
        self.new_request(ep, ReqKind::PublishNamespace, |request_id| {
            Message::PublishNamespace(PublishNamespace {
                request_id,
                namespace,
                params,
            })
        })
    }

    /// Withdraws a namespace announced with [`Session::publish_namespace`]
    /// by cancelling its request (draft-18 has no PUBLISH_NAMESPACE_DONE
    /// message). Same as [`Session::cancel_request`].
    pub fn publish_namespace_done(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
    ) -> Result<(), SessionError> {
        self.cancel_request(ep, request_id)
    }

    /// Tells a namespace subscriber (an accepted
    /// [`SessionEvent::NamespaceSubscribeRequested`]) that `suffix`, the
    /// part after its prefix, is published (NAMESPACE).
    pub fn send_namespace(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        suffix: TrackNamespace,
    ) -> Result<(), SessionError> {
        self.reply(
            ep,
            request_id,
            Message::Namespace(Namespace { suffix }),
            false,
        )
    }

    /// Tells a namespace subscriber that `suffix` is gone (NAMESPACE_DONE).
    /// Send it only after a NAMESPACE for the same suffix.
    pub fn send_namespace_done(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        suffix: TrackNamespace,
    ) -> Result<(), SessionError> {
        self.reply(
            ep,
            request_id,
            Message::NamespaceDone(NamespaceDone { suffix }),
            false,
        )
    }

    /// Offers a track to the peer without waiting for a SUBSCRIBE. Objects
    /// use `track_alias`, which this session must not reuse.
    pub fn publish(
        &mut self,
        ep: &mut Endpoint,
        namespace: TrackNamespace,
        name: impl Into<Vec<u8>>,
        track_alias: u64,
        params: Kvps,
    ) -> Result<u64, SessionError> {
        self.publish_with_properties(ep, namespace, name, track_alias, (params, Kvps::new()))
    }

    /// Offers a track with its properties, including DYNAMIC_GROUPS.
    pub fn publish_with_properties(
        &mut self,
        ep: &mut Endpoint,
        namespace: TrackNamespace,
        name: impl Into<Vec<u8>>,
        track_alias: u64,
        (params, track_properties): (Kvps, Kvps),
    ) -> Result<u64, SessionError> {
        let name = name.into();
        self.new_request(ep, ReqKind::Publish, |request_id| {
            Message::Publish(Publish {
                request_id,
                namespace,
                name,
                track_alias,
                params,
                track_properties,
            })
        })
    }

    /// Accepts a subscription, naming the alias objects will carry and, if
    /// any objects exist, the largest one.
    pub fn accept_subscribe(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        track_alias: u64,
        largest: Option<Location>,
        track_properties: Kvps,
    ) -> Result<(), SessionError> {
        let mut params = Kvps::new();
        if let Some(l) = largest {
            params.set_largest_object(l);
        }
        self.reply(
            ep,
            request_id,
            Message::SubscribeOk(SubscribeOk {
                track_alias,
                params,
                track_properties,
            }),
            false,
        )
    }

    /// Answers a track status query and finishes the response stream.
    pub fn accept_track_status(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        params: Kvps,
        track_properties: Kvps,
    ) -> Result<(), SessionError> {
        let id = self.request_stream(request_id)?;
        let req = self
            .req(id)
            .ok_or(SessionError::UnknownRequest(request_id))?;
        if req.kind != ReqKind::TrackStatusAsked || req.answered {
            return Err(SessionError::UnknownRequest(request_id));
        }
        let peer_ended = self.streams.get(&id).is_some_and(|st| st.read_over);
        self.reply(
            ep,
            request_id,
            Message::RequestOk(RequestOk {
                params,
                track_properties,
            }),
            true,
        )?;
        if peer_ended {
            self.forget_request(ep, request_id);
        }
        Ok(())
    }

    /// Answers a PUBLISH_NAMESPACE, SUBSCRIBE_NAMESPACE, SUBSCRIBE_TRACKS or TRACK_STATUS with
    /// REQUEST_OK.
    pub fn accept_request(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        params: Kvps,
    ) -> Result<(), SessionError> {
        let id = self.request_stream(request_id)?;
        let fin = self
            .req(id)
            .is_some_and(|r| r.kind == ReqKind::TrackStatusAsked);
        self.reply(
            ep,
            request_id,
            Message::RequestOk(RequestOk {
                params,
                track_properties: Kvps::new(),
            }),
            fin,
        )
    }

    /// Refuses any request from the peer with REQUEST_ERROR.
    pub fn reject_request(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        code: u64,
        reason: &str,
    ) -> Result<(), SessionError> {
        let msg = Message::RequestError(RequestError {
            error_code: code,
            retry_interval: 0,
            reason: Reason::new(reason),
        });
        self.reply(ep, request_id, msg, true)?;
        self.forget_request(ep, request_id);
        Ok(())
    }

    /// Ends a subscription we serve with PUBLISH_DONE.
    pub fn publish_done(
        &mut self,
        ep: &mut Endpoint,
        request_id: u64,
        status_code: u64,
        stream_count: u64,
        reason: &str,
    ) -> Result<(), SessionError> {
        let msg = Message::PublishDone(PublishDone {
            status_code,
            stream_count,
            reason: Reason::new(reason),
        });
        self.reply(ep, request_id, msg, true)?;
        self.forget_request(ep, request_id);
        Ok(())
    }

    /// Forgets a request whose final answer is queued. Its stream stays
    /// until both ends are over.
    fn forget_request(&mut self, ep: &mut Endpoint, rid: u64) {
        if let Some(id) = self.by_request.get(&rid).copied() {
            self.remove_request(id);
        }
        // A FETCH refused partway: its response stream ends without a FIN.
        if let Some(stream) = self.fetches_out.remove(&rid) {
            let _ = self.reset_stream(ep, stream, reset_code::CANCELLED);
        }
    }

    /// The encoder of a subgroup stream of ours.
    fn subgroup_mut(&mut self, id: StreamId) -> Result<&mut SubgroupEncoder, SessionError> {
        match self.streams.get_mut(&id).map(|st| &mut st.kind) {
            Some(StreamKind::SubgroupOut(enc)) => Ok(enc),
            _ => Err(SessionError::UnknownStream),
        }
    }

    /// Ends the subgroup role of a stream; it goes once its output is out.
    fn take_subgroup(&mut self, id: StreamId) -> Result<(), SessionError> {
        self.subgroup_mut(id)?;
        self.set_kind(id, StreamKind::Done);
        Ok(())
    }

    /// Whether `size` more bytes fit the stream's and the session's
    /// backlog budgets.
    fn fits(&self, stream: StreamId, size: usize) -> bool {
        size <= MAX_STREAM_BACKLOG.saturating_sub(self.buffered(stream))
            && size <= MAX_SESSION_BACKLOG.saturating_sub(self.out_bytes)
    }

    /// Opens a subgroup stream. Returns its stream id, used with
    /// [`Session::write_object`] and [`Session::close_subgroup`].
    pub fn open_subgroup(
        &mut self,
        ep: &mut Endpoint,
        header: &SubgroupHeader,
    ) -> Result<StreamId, SessionError> {
        self.ready()?;
        let mut buf = Vec::new();
        let enc = SubgroupEncoder::new(header, &mut buf)?;
        let id = self.open(ep, Dir::Uni, StreamKind::SubgroupOut(enc))?;
        self.send(ep, id, buf, false);
        Ok(id)
    }

    /// Writes one object to a subgroup stream. Object ids must increase.
    pub fn write_object(
        &mut self,
        ep: &mut Endpoint,
        stream: StreamId,
        object_id: u64,
        properties: &Kvps,
        payload: &[u8],
    ) -> Result<(), SessionError> {
        self.write_object_bytes(
            ep,
            stream,
            object_id,
            properties,
            Bytes::copy_from_slice(payload),
        )
    }

    /// Writes an object without copying its shared payload into each subscriber's queue.
    /// Returns Backpressure before modifying the encoder when a backlog budget is full.
    pub fn write_object_bytes(
        &mut self,
        ep: &mut Endpoint,
        stream: StreamId,
        object_id: u64,
        properties: &Kvps,
        payload: Bytes,
    ) -> Result<(), SessionError> {
        let mut enc = self.subgroup_mut(stream)?.clone();
        let mut buf = Vec::new();
        enc.object(object_id, properties, payload.len() as u64, &mut buf)?;
        if !self.fits(stream, payload.len().saturating_add(buf.len())) {
            return Err(SessionError::Backpressure);
        }
        *self.subgroup_mut(stream)? = enc;
        // Queue header and payload together, then flush, preserving their order.
        self.queue_output(stream, Bytes::from(buf), false);
        self.queue_output(stream, payload, false);
        self.flush(ep, stream);
        Ok(())
    }

    /// Resets an outgoing subgroup to signal that some objects were omitted.
    pub fn reset_subgroup(
        &mut self,
        ep: &mut Endpoint,
        stream: StreamId,
        code: u64,
    ) -> Result<(), SessionError> {
        self.take_subgroup(stream)?;
        Ok(self.reset_stream(ep, stream, code)?)
    }

    /// Writes an object that carries a status (such as end of group).
    pub fn write_status(
        &mut self,
        ep: &mut Endpoint,
        stream: StreamId,
        object_id: u64,
        status: ObjectStatus,
    ) -> Result<(), SessionError> {
        let mut enc = self.subgroup_mut(stream)?.clone();
        let mut buf = Vec::new();
        enc.status(object_id, &Kvps::new(), status, &mut buf)?;
        if !self.fits(stream, buf.len()) {
            return Err(SessionError::Backpressure);
        }
        *self.subgroup_mut(stream)? = enc;
        self.send(ep, stream, buf, false);
        Ok(())
    }

    /// Ends a subgroup stream once its objects are sent.
    pub fn close_subgroup(
        &mut self,
        ep: &mut Endpoint,
        stream: StreamId,
    ) -> Result<(), SessionError> {
        self.take_subgroup(stream)?;
        self.finish(ep, stream);
        Ok(())
    }

    /// Sends an object as a datagram.
    pub fn send_datagram(
        &mut self,
        ep: &mut Endpoint,
        datagram: &Datagram,
    ) -> Result<(), SessionError> {
        self.ready()?;
        let bytes = datagram.to_vec()?;
        self.transport.send_datagram(ep, Bytes::from(bytes))?;
        Ok(())
    }

    /// Asks the peer to move to `uri`.
    pub fn go_away(&mut self, ep: &mut Endpoint, uri: &[u8]) -> Result<(), SessionError> {
        self.ready()?;
        let id = self.control_out.ok_or(SessionError::NotReady)?;
        let bytes = Message::GoAway(GoAway { uri: uri.to_vec() }).to_vec()?;
        self.send(ep, id, bytes, false);
        Ok(())
    }

    /// Ends the session and closes the connection.
    pub fn close(&mut self, ep: &mut Endpoint, now: Instant, code: u64, reason: &str) {
        if self.state == State::Closed {
            return;
        }
        self.transport.close(ep, now, code, reason);
        self.closed(format!("closed locally: {reason}"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::quic::{Backend, ClientConfig, ConnectionHandle};

    #[test]
    fn fetch_waits_for_data_only_after_an_answer_and_clean_fin() {
        for backend in Backend::all() {
            let mut ep = Endpoint::client(
                backend,
                "127.0.0.1:0".parse().unwrap(),
                ClientConfig::new(vec![ALPN.to_vec()]),
            )
            .unwrap();
            for (answered, reset) in [(false, false), (false, true), (true, true), (true, false)] {
                let mut session = Session::client(
                    Transport::quic(ConnectionHandle(999)),
                    SessionConfig::default(),
                );
                let id = StreamId(0);
                let mut req = ReqStream::new(Some(0), ReqKind::Fetch);
                req.answered = answered;
                let mut st = Stream::new(id, StreamKind::Request(Box::new(req)), true);
                st.read_over = true;
                session.streams.insert(id, st);
                session.by_request.insert(0, id);
                session.fetches_in.insert(0, GroupOrder::Ascending);
                session.request_gone(&mut ep, id, reset);
                let waiting = answered && !reset;
                assert_eq!(session.fetches_in.contains_key(&0), waiting);
                assert_eq!(session.by_request.contains_key(&0), waiting);
                assert_eq!(
                    matches!(
                        session.poll_event(),
                        Some(SessionEvent::RequestClosed { request_id: 0 })
                    ),
                    !waiting
                );
            }
        }
    }

    #[test]
    fn queued_totals_cover_shared_payloads_empty_fin_discard_and_write_errors() {
        for backend in Backend::all() {
            let mut ep = Endpoint::client(
                backend,
                "127.0.0.1:0".parse().unwrap(),
                ClientConfig::new(vec![ALPN.to_vec()]),
            )
            .unwrap();
            let mut session = Session::server(Transport::quic(ConnectionHandle(999)));
            let first = StreamId(3);
            let other = StreamId(7);
            for id in [first, other] {
                session
                    .streams
                    .insert(id, Stream::new(id, StreamKind::Done, true));
            }
            session.queue_output(first, Bytes::from_static(b"header"), false);
            session.queue_output(first, Bytes::from_static(b"payload"), false);
            session.queue_output(other, Bytes::from_static(b"other"), false);
            session.queue_output(first, Bytes::new(), true);
            assert_eq!(session.buffered_total(), 18);
            assert_eq!(session.buffered(first), 13);
            // The endpoint has no such connection: a write error must release
            // exactly this stream's queued bytes, retaining the other stream.
            session.flush(&mut ep, first);
            assert_eq!(session.buffered_total(), 5);
            assert_eq!(session.buffered(first), 0);
            session.discard_output(first); // a duplicate stop/reset is harmless
            assert_eq!(session.buffered_total(), 5);
            session.discard_output(other);
            assert_eq!(session.buffered_total(), 0);
        }
    }
}
