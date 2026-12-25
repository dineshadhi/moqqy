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

mod transport;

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

/// One QUIC stream of the session: what it carries, what is queued on it,
/// and whether each direction is over.
///
/// Every stream lives in [`Session::streams`] from when it opens until
/// both directions are over, and is forgotten in one place
/// ([`Session::retire`]). When the application is done with a stream whose
/// peer has not ended its side, the stream becomes [`StreamKind::Done`]
/// and what still arrives is read and dropped: QUIC frees a stream, and
/// gives the peer its stream credit back, only once both ends are read.
#[derive(Debug)]
struct Stream {
    kind: StreamKind,
    out: OutBuf,
    /// Nothing more will be read: the peer's end was read or reset, we
    /// stopped it, or the stream is one we only send on.
    read_over: bool,
    /// Nothing more will be written: our FIN went out, we reset it, the
    /// peer stopped it, or the stream is one the peer only sends on.
    write_over: bool,
}

impl Stream {
    fn new(id: StreamId, kind: StreamKind, local: bool) -> Stream {
        Stream {
            kind,
            out: OutBuf::default(),
            read_over: id.is_uni() && local,
            write_over: id.is_uni() && !local,
        }
    }
}

#[derive(Debug)]
enum StreamKind {
    /// A peer unidirectional stream whose type has not arrived: the bytes
    /// so far.
    Unclassified(Vec<u8>),
    /// The peer's control stream, with bytes not parsed yet.
    ControlIn(Vec<u8>),
    /// Our control stream.
    ControlOut,
    /// A request stream, ours or the peer's.
    Request(Box<ReqStream>),
    /// An incoming subgroup or FETCH response stream.
    DataIn(Box<InData>),
    /// A subgroup stream of ours.
    SubgroupOut(SubgroupEncoder),
    /// The response stream of a FETCH from the peer.
    FetchOut(FetchRecordEncoder),
    /// The session is done with it; it waits for both ends to be over.
    Done,
}

/// Bytes queued on one stream, kept as the chunks they were sent in so a
/// partial write never moves the rest of the queue.
#[derive(Debug, Default)]
struct OutBuf {
    chunks: VecDeque<Bytes>,
    len: usize,
    fin: bool,
}

#[derive(Debug)]
struct InData {
    dec: DataStreamDecoder,
    header: Option<SubgroupHeader>,
    subgroup_id: Option<u64>,
    /// The object whose payload is arriving, and its chunks so far.
    current: Option<(ObjectHeader, Vec<Bytes>)>,
    /// A FETCH response stream: the FETCH of ours it answers.
    fetch: Option<u64>,
    /// On a FETCH response stream, the object whose payload is arriving.
    fetch_current: Option<(FetchObject, Vec<Bytes>)>,
}

impl InData {
    fn subgroup_object(&self, oh: ObjectHeader, payload: Bytes) -> ReceivedObject {
        let h = self.header.as_ref().expect("header before objects");
        ReceivedObject {
            track_alias: h.track_alias,
            request_id: None,
            group_id: h.group_id,
            subgroup_id: self.subgroup_id,
            object_id: oh.object_id,
            publisher_priority: h.publisher_priority,
            properties: oh.properties,
            payload,
            status: oh.status,
            datagram: false,
            end_of_group: false,
        }
    }
}

/// The incoming data stream `id`, if it is one. A free function so that
/// it borrows only the stream table.
fn data_in(streams: &mut HashMap<StreamId, Stream>, id: StreamId) -> Option<&mut InData> {
    match &mut streams.get_mut(&id)?.kind {
        StreamKind::DataIn(d) => Some(d),
        _ => None,
    }
}

/// The request on stream `id`, if it carries one; see [`data_in`].
fn request_mut(streams: &mut HashMap<StreamId, Stream>, id: StreamId) -> Option<&mut ReqStream> {
    match &mut streams.get_mut(&id)?.kind {
        StreamKind::Request(r) => Some(r),
        _ => None,
    }
}

/// Joins payload chunks, without copying when there is only one.
fn join_payload(mut chunks: Vec<Bytes>) -> Bytes {
    match chunks.len() {
        0 => Bytes::new(),
        1 => chunks.pop().expect("one chunk"),
        _ => {
            let total = chunks.iter().map(Bytes::len).sum();
            let mut joined = Vec::with_capacity(total);
            for c in &chunks {
                joined.extend_from_slice(c);
            }
            Bytes::from(joined)
        }
    }
}

fn fetched_object(request_id: u64, o: FetchObject, payload: Bytes) -> SessionEvent {
    SessionEvent::FetchObject(FetchedObject {
        request_id,
        group_id: o.group_id,
        subgroup_id: o.subgroup_id,
        object_id: o.object_id,
        publisher_priority: o.publisher_priority,
        properties: o.properties,
        payload,
    })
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
    // Input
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

    fn on_readable(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), String> {
        match self.streams.get(&id).map(|st| &st.kind) {
            Some(StreamKind::Unclassified(_)) => self.classify_uni(ep, id),
            Some(StreamKind::ControlIn(_)) => self.read_control(ep, id),
            Some(StreamKind::DataIn(_)) => self.read_data(ep, id),
            Some(StreamKind::Request(_)) => self.read_request(ep, id),
            _ => {
                self.drain(ep, id);
                Ok(())
            }
        }
    }

    /// Reads and drops what arrives on a stream the session is done with.
    /// QUIC frees a stream, and gives the peer its stream credit back, only
    /// once both directions are over, so the peer's end must still be read.
    fn drain(&mut self, ep: &mut Endpoint, id: StreamId) {
        loop {
            match self.transport.read(ep, id, &mut self.scratch) {
                Ok(Read::Data(_)) => {}
                Ok(Read::Blocked) => return,
                Ok(Read::Fin) | Err(_) => break,
            }
        }
        self.read_ended(id);
        if !self.streams.contains_key(&id) {
            self.transport.forget(id);
        }
    }

    /// The peer's end of a stream has been read, or reset.
    fn read_ended(&mut self, id: StreamId) {
        if let Some(st) = self.streams.get_mut(&id) {
            st.read_over = true;
        }
        self.retire(id);
    }

    /// Reads everything available into `buf`; returns true at FIN, and an
    /// error if the stream was reset.
    fn read_all(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        buf: &mut Vec<u8>,
        limit: usize,
    ) -> Result<bool, TransportError> {
        loop {
            if buf.len() > limit {
                return Err(TransportError::Other("too much buffered".into()));
            }
            match self.transport.read(ep, id, &mut self.scratch)? {
                Read::Data(n) => buf.extend_from_slice(&self.scratch[..n]),
                Read::Fin => return Ok(true),
                Read::Blocked => return Ok(false),
            }
        }
    }

    fn classify_uni(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), String> {
        let Some(StreamKind::Unclassified(buf)) = self.streams.get_mut(&id).map(|st| &mut st.kind)
        else {
            return Ok(());
        };
        let mut buf = std::mem::take(buf);
        // Read only a little: the first varint decides what the stream is.
        let mut chunk = [0u8; 16];
        let ty = loop {
            match u64::decode(&mut &buf[..]) {
                Ok(t) => break t,
                Err(DecodeError::Short) => {}
                Err(e) => return Err(e.to_string()),
            }
            match self.transport.read(ep, id, &mut chunk) {
                Ok(Read::Data(n)) => buf.extend_from_slice(&chunk[..n]),
                Ok(Read::Blocked) => {
                    self.set_kind(id, StreamKind::Unclassified(buf));
                    return Ok(());
                }
                Ok(Read::Fin) | Err(_) => {
                    self.set_kind(id, StreamKind::Done);
                    self.read_ended(id);
                    return Ok(());
                }
            }
        };
        if ty == message::SETUP_TYPE {
            if self.control_in.is_some() {
                return Err("second control stream".into());
            }
            self.control_in = Some(id);
            self.set_kind(id, StreamKind::ControlIn(buf));
            return self.read_control(ep, id);
        }
        let mut dec = DataStreamDecoder::new();
        dec.push(&buf);
        self.set_kind(
            id,
            StreamKind::DataIn(Box::new(InData {
                dec,
                header: None,
                subgroup_id: None,
                current: None,
                fetch: None,
                fetch_current: None,
            })),
        );
        self.read_data(ep, id)
    }

    fn set_kind(&mut self, id: StreamId, kind: StreamKind) {
        if let Some(st) = self.streams.get_mut(&id) {
            st.kind = kind;
        }
    }

    fn read_control(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), String> {
        let Some(StreamKind::ControlIn(buf)) = self.streams.get_mut(&id).map(|st| &mut st.kind)
        else {
            return Ok(());
        };
        let mut buf = std::mem::take(buf);
        let fin = self
            .read_all(ep, id, &mut buf, MAX_CONTROL)
            .map_err(|e| format!("control stream: {e}"))?;
        loop {
            if self.state != State::Ready {
                match Setup::parse(&buf).map_err(|e| format!("SETUP: {e}"))? {
                    Some((setup, used)) => {
                        buf.drain(..used);
                        if self.role == Role::Server {
                            self.send_setup(ep).map_err(|e| e.to_string())?;
                        }
                        self.state = State::Ready;
                        self.peer_options = Some(setup.options.clone());
                        self.events.push_back(SessionEvent::Ready {
                            peer_options: setup.options,
                        });
                        continue;
                    }
                    None => break,
                }
            }
            match Message::parse(&buf).map_err(|e| format!("control stream: {e}"))? {
                Some((Message::GoAway(GoAway { uri }), used)) => {
                    buf.drain(..used);
                    self.events.push_back(SessionEvent::GoAway { uri });
                }
                Some((m, _)) => return Err(format!("{} on the control stream", m.name())),
                None => break,
            }
        }
        self.set_kind(id, StreamKind::ControlIn(buf));
        if fin {
            return Err("peer closed its control stream".into());
        }
        Ok(())
    }

    fn read_data(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), String> {
        // Straight from the transport into the stream's decoder, as the
        // chunks QUIC received: payloads are slices of them, not copies.
        // Flow control bounds how much can be waiting.
        let fin = loop {
            let read = self.transport.read_chunk(ep, id, READ_CHUNK);
            let Some(d) = data_in(&mut self.streams, id) else {
                return Ok(());
            };
            match read {
                Ok(Chunk::Data(b)) => d.dec.push_bytes(b),
                Ok(Chunk::Fin) => break true,
                Ok(Chunk::Blocked) => break false,
                Err(_) => {
                    // A reset data stream just ends; objects already seen stand.
                    self.data_stream_ended(id);
                    return Ok(());
                }
            }
        };
        let Some(d) = data_in(&mut self.streams, id) else {
            return Ok(());
        };
        if fin {
            d.dec.finish();
        }
        let mut got = Vec::new();
        let mut fetched = Vec::new();
        let mut failed = None;
        let mut unwanted = false;
        loop {
            let ev = match d.dec.poll() {
                Ok(Some(ev)) => ev,
                Ok(None) => break,
                Err(e) => {
                    failed = Some(format!("data stream: {e}"));
                    break;
                }
            };
            match ev {
                DataEvent::Subgroup(h) => {
                    let n = self.alias_streams.entry(h.track_alias).or_default();
                    n.seen += 1;
                    n.open += 1;
                    d.subgroup_id = match h.subgroup_id {
                        SubgroupId::Zero => Some(0),
                        SubgroupId::Explicit(s) => Some(s),
                        SubgroupId::FirstObject => None,
                    };
                    d.header = Some(h);
                }
                DataEvent::Object(oh) => {
                    d.subgroup_id.get_or_insert(oh.object_id);
                    if oh.payload_len > MAX_OBJECT as u64 {
                        failed = Some("object too large".into());
                        break;
                    }
                    if oh.status.is_some() || oh.payload_len == 0 {
                        got.push(d.subgroup_object(oh, Bytes::new()));
                    } else {
                        // Chunks are kept as they come: the declared length
                        // is the peer's word, so nothing is reserved for it.
                        d.current = Some((oh, Vec::new()));
                    }
                }
                DataEvent::Payload(p) => {
                    if let Some((_, chunks)) = &mut d.current {
                        chunks.push(p);
                    } else if let Some((_, chunks)) = &mut d.fetch_current {
                        chunks.push(p);
                    }
                }
                DataEvent::ObjectEnd if d.fetch.is_some() => {
                    if let (Some((o, chunks)), Some(rid)) = (d.fetch_current.take(), d.fetch) {
                        fetched.push(fetched_object(rid, o, join_payload(chunks)));
                    }
                }
                DataEvent::ObjectEnd => {
                    if let Some((oh, chunks)) = d.current.take() {
                        got.push(d.subgroup_object(oh, join_payload(chunks)));
                    }
                }
                DataEvent::Fetch { request_id } => {
                    let Some(order) = self.fetches_in.get(&request_id) else {
                        // A response to a FETCH we no longer wait for: ask
                        // the peer to stop rather than download it.
                        unwanted = true;
                        break;
                    };
                    d.dec.set_fetch_order(*order);
                    d.fetch = Some(request_id);
                }
                DataEvent::FetchRecord(rec) => {
                    let Some(rid) = d.fetch else { continue };
                    match rec {
                        FetchRecord::Object(o) => {
                            if o.payload_len > MAX_OBJECT as u64 {
                                failed = Some("object too large".into());
                                break;
                            }
                            if o.payload_len == 0 {
                                fetched.push(fetched_object(rid, o, Bytes::new()));
                            } else {
                                d.fetch_current = Some((o, Vec::new()));
                            }
                        }
                        FetchRecord::NotExist { end } => fetched.push(SessionEvent::FetchSkipped {
                            request_id: rid,
                            end,
                            unknown: false,
                        }),
                        FetchRecord::Unknown { end } => fetched.push(SessionEvent::FetchSkipped {
                            request_id: rid,
                            end,
                            unknown: true,
                        }),
                    }
                }
            }
        }
        for o in got {
            self.emit_object(o);
        }
        self.events.extend(fetched);
        if let Some(reason) = failed {
            let _ = self.transport.stop(ep, id, 0);
            self.data_stream_ended(id);
            return Err(reason);
        }
        if unwanted {
            // A response to a FETCH we no longer wait for: ask the peer to
            // stop rather than download it.
            let _ = self.transport.stop(ep, id, reset_code::CANCELLED);
            self.set_kind(id, StreamKind::Done);
            self.read_ended(id);
            return Ok(());
        }
        if fin || data_in(&mut self.streams, id).is_some_and(|d| d.dec.is_done()) {
            self.data_stream_ended(id);
        }
        Ok(())
    }

    /// Drops a finished data stream and releases any PUBLISH_DONE that was
    /// waiting for it.
    fn data_stream_ended(&mut self, id: StreamId) {
        let Some(st) = self.streams.get_mut(&id) else {
            return;
        };
        let StreamKind::DataIn(d) = std::mem::replace(&mut st.kind, StreamKind::Done) else {
            return;
        };
        self.read_ended(id);
        if let Some(rid) = d.fetch {
            self.fetch_ended(rid, d.dec.is_done());
            return;
        }
        let Some(h) = d.header else { return };
        if let Some(n) = self.alias_streams.get_mut(&h.track_alias) {
            n.open = n.open.saturating_sub(1);
            // Keep the count while a SUBSCRIBE_OK may still name this alias.
            if n.open == 0
                && !self.aliases.contains_key(&h.track_alias)
                && self.unanswered_subscribes == 0
            {
                self.alias_streams.remove(&h.track_alias);
            }
        }
        self.release_done();
    }

    /// The response stream of a FETCH of ours ended.
    // The request and its response use different QUIC streams. A reset
    // or refusal can race with a partially decoded object. Remove the
    // request first so a late response header cannot attach to it. Drop
    // existing decoders directly since normal EOF would emit FetchDone.
    fn discard_incoming_fetch(&mut self, ep: &mut Endpoint, rid: u64) {
        if self.fetches_in.remove(&rid).is_none() {
            return;
        }
        let responses: Vec<StreamId> = self
            .streams
            .iter()
            .filter(|(_, st)| matches!(&st.kind, StreamKind::DataIn(d) if d.fetch == Some(rid)))
            .map(|(id, _)| *id)
            .collect();
        for id in responses {
            let _ = self.transport.stop(ep, id, reset_code::CANCELLED);
            self.set_kind(id, StreamKind::Done);
            self.read_ended(id);
        }
    }

    fn fetch_ended(&mut self, rid: u64, complete: bool) {
        if self.fetches_in.remove(&rid).is_none() {
            return;
        }
        self.events.push_back(SessionEvent::FetchDone {
            request_id: rid,
            complete,
        });
        // The request needs nothing more from either side once it is
        // answered; until then FETCH_OK or REQUEST_ERROR may still come.
        if let Some(id) = self.by_request.get(&rid).copied() {
            if let Some(r) = self.req_mut(id) {
                r.done = true;
                if r.answered {
                    self.to_finish.push(id);
                }
            }
        }
    }

    /// True while a data stream counted by a PUBLISH_DONE may still bring
    /// objects for `alias`.
    fn streams_pending(&self, alias: u64, stream_count: u64) -> bool {
        let n = self.alias_streams.get(&alias).copied().unwrap_or_default();
        n.open > 0 || n.seen < stream_count
    }

    /// Reports the PUBLISH_DONEs whose data streams have all ended, and
    /// forgets their aliases.
    fn release_done(&mut self) {
        if self.pending_done.is_empty() {
            return;
        }
        let pending = std::mem::take(&mut self.pending_done);
        for p in pending {
            let overdue = matches!((p.deadline, self.now), (Some(d), Some(now)) if now >= d);
            if !overdue && self.streams_pending(p.track_alias, p.stream_count) {
                self.pending_done.push(p);
                continue;
            }
            self.events.push_back(p.event);
            if !self.by_request.contains_key(&p.request_id) {
                self.forget_alias(p.request_id);
            }
        }
    }

    /// Forgets the aliases of a request, unless a held PUBLISH_DONE still
    /// needs them.
    fn forget_alias(&mut self, rid: u64) {
        if self.pending_done.iter().any(|p| p.request_id == rid) {
            return;
        }
        let gone: Vec<u64> = self
            .aliases
            .iter()
            .filter(|(_, v)| **v == rid)
            .map(|(a, _)| *a)
            .collect();
        for a in gone {
            self.aliases.remove(&a);
            if self.alias_streams.get(&a).is_some_and(|n| n.open == 0) {
                self.alias_streams.remove(&a);
            }
        }
    }

    /// Queues an object, or holds it while its alias may still be unknown.
    fn emit_object(&mut self, mut o: ReceivedObject) {
        o.request_id = self.aliases.get(&o.track_alias).copied();
        // On the wire an empty object is a zero length with status Normal;
        // to the application it is an object like any other.
        if o.status == Some(ObjectStatus::Normal) {
            o.status = None;
        }
        if o.request_id.is_none()
            && self.awaiting_subscribe_ok()
            && self.held_bytes + o.payload.len() <= MAX_OBJECT
            && self.held.len() < 1024
        {
            self.held_bytes += o.payload.len();
            self.held.push(o);
            return;
        }
        self.events.push_back(SessionEvent::Object(o));
    }

    fn awaiting_subscribe_ok(&self) -> bool {
        self.unanswered_subscribes > 0
    }

    /// Releases held objects that now have a known alias, and all of them
    /// once no SUBSCRIBE waits for an answer.
    fn release_held(&mut self) {
        let waiting = self.awaiting_subscribe_ok();
        if !waiting {
            // Counts for aliases that no answer named are no longer needed.
            let aliases = &self.aliases;
            self.alias_streams
                .retain(|a, n| n.open > 0 || aliases.contains_key(a));
        }
        if self.held.is_empty() {
            return;
        }
        let held = std::mem::take(&mut self.held);
        self.held_bytes = 0;
        for mut o in held {
            o.request_id = self.aliases.get(&o.track_alias).copied();
            if o.request_id.is_none() && waiting {
                self.held_bytes += o.payload.len();
                self.held.push(o);
            } else {
                self.events.push_back(SessionEvent::Object(o));
            }
        }
    }

    fn read_request(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), String> {
        let Some(r) = self.req_mut(id) else {
            return Ok(());
        };
        let mut buf = std::mem::take(&mut r.inbuf);
        let r = self.read_all(ep, id, &mut buf, MAX_CONTROL);
        let fin = match r {
            Ok(f) => f,
            Err(TransportError::Reset(_)) | Err(TransportError::Closed) => {
                self.set_read_over(id);
                self.request_gone(ep, id, true);
                return Ok(());
            }
            Err(e) => return Err(e.to_string()),
        };
        loop {
            let parsed = Message::parse(&buf).map_err(|e| format!("request stream: {e}"))?;
            let Some((msg, used)) = parsed else { break };
            buf.drain(..used);
            self.on_request_message(ep, id, msg)?;
            if self.is_closed() || self.req(id).is_none() {
                if fin {
                    self.read_ended(id);
                }
                return Ok(());
            }
        }
        if let Some(r) = self.req_mut(id) {
            r.inbuf = buf;
        }
        if fin {
            self.set_read_over(id);
            self.request_gone(ep, id, false);
        }
        Ok(())
    }

    /// Records that the peer's end of a stream is over, keeping the stream.
    fn set_read_over(&mut self, id: StreamId) {
        if let Some(st) = self.streams.get_mut(&id) {
            st.read_over = true;
        }
    }

    /// The peer ended its side of a request stream.
    fn request_gone(&mut self, ep: &mut Endpoint, id: StreamId, reset: bool) {
        let Some(r) = self.req(id) else {
            return;
        };
        let rid = r.request_id;
        // The subscriber can end its side of a FETCH once it is sent; only
        // a reset cancels it. The publisher can end its side after
        // FETCH_OK while the objects are still coming.
        let keep = !reset
            && (r.kind == ReqKind::TrackStatusAsked && !r.answered
                || r.kind == ReqKind::Fetched
                || (r.kind == ReqKind::Fetch
                    && r.answered
                    && rid.is_some_and(|r| self.fetches_in.contains_key(&r))));
        if keep {
            if let Some(r) = self.req_mut(id) {
                r.done |= r.kind == ReqKind::Fetch;
            }
            return;
        }
        let r = self.remove_request(id).expect("request");
        // Our side ends too: a cancel is answered with a reset, a FIN with
        // what is queued and then a FIN.
        if reset {
            let _ = self.reset_stream(ep, id, reset_code::CANCELLED);
        } else {
            self.finish(ep, id);
        }
        let Some(rid) = rid else { return };
        if r.kind == ReqKind::Fetch {
            self.discard_incoming_fetch(ep, rid);
        }
        if r.kind == ReqKind::Fetched {
            if let Some(stream) = self.fetches_out.remove(&rid) {
                let _ = self.reset_stream(ep, stream, reset_code::CANCELLED);
            }
        }
        let ev = match r.kind {
            ReqKind::Subscribed | ReqKind::Publish => {
                SessionEvent::Unsubscribed { request_id: rid }
            }
            ReqKind::NamespacePublished => SessionEvent::NamespaceDone { request_id: rid },
            _ => SessionEvent::RequestClosed { request_id: rid },
        };
        // A FETCH data FIN can arrive before the publisher answers. In
        // that order, FetchDone ended the data, but the application still
        // needs to know that FETCH_OK will never arrive.
        if !r.done || (r.kind == ReqKind::Fetch && !r.answered) {
            self.events.push_back(ev);
        }
        self.forget_alias(rid);
        self.release_held();
    }

    fn on_request_message(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        msg: Message,
    ) -> Result<(), String> {
        let opening = self.req(id).expect("request").kind == ReqKind::Unknown;
        if opening && !msg.is_request() {
            return Err(format!("{} opened a request stream", msg.name()));
        }
        if let Some(rid) = msg.request_id() {
            if rid % 2 == self.next_request_id % 2 || !self.peer_request_ids.insert(rid) {
                self.fail(
                    ep,
                    self.now.expect("handling transport event"),
                    close_code::INVALID_REQUEST_ID,
                    "invalid peer request id parity or duplicate id",
                );
                return Ok(());
            }
        }
        let req = request_mut(&mut self.streams, id).expect("request");
        if opening {
            let rid = msg.request_id().expect("request message");
            req.request_id = Some(rid);
            self.by_request.insert(rid, id);
            let (kind, ev) = match msg {
                Message::Subscribe(Subscribe {
                    request_id,
                    namespace,
                    name,
                    params,
                }) => (
                    ReqKind::Subscribed,
                    SessionEvent::SubscribeRequested {
                        request_id,
                        namespace,
                        name,
                        params,
                    },
                ),
                Message::PublishNamespace(PublishNamespace {
                    request_id,
                    namespace,
                    params,
                }) => (
                    ReqKind::NamespacePublished,
                    SessionEvent::NamespacePublished {
                        request_id,
                        namespace,
                        params,
                    },
                ),
                Message::Publish(Publish {
                    request_id,
                    namespace,
                    name,
                    track_alias,
                    params,
                    track_properties,
                }) => {
                    self.aliases.insert(track_alias, request_id);
                    (
                        ReqKind::PublishReceived,
                        SessionEvent::PublishRequested {
                            request_id,
                            namespace,
                            name,
                            track_alias,
                            params,
                            track_properties,
                        },
                    )
                }
                Message::SubscribeNamespace(SubscribeNamespace {
                    request_id,
                    prefix,
                    params,
                }) => (
                    ReqKind::NamespaceSubscribed,
                    SessionEvent::NamespaceSubscribeRequested {
                        request_id,
                        prefix,
                        params,
                    },
                ),
                Message::SubscribeTracks(SubscribeTracks {
                    request_id,
                    prefix,
                    params,
                }) => (
                    ReqKind::TracksSubscribed,
                    SessionEvent::TracksSubscribeRequested {
                        request_id,
                        prefix,
                        params,
                    },
                ),
                Message::TrackStatus(TrackStatus {
                    request_id,
                    namespace,
                    name,
                    params,
                }) => (
                    ReqKind::TrackStatusAsked,
                    SessionEvent::TrackStatusRequested {
                        request_id,
                        namespace,
                        name,
                        params,
                    },
                ),
                Message::Fetch(Fetch {
                    request_id,
                    kind,
                    params,
                }) => (
                    ReqKind::Fetched,
                    SessionEvent::FetchRequested {
                        request_id,
                        kind,
                        params,
                    },
                ),
                _ => {
                    // Anything else that opens a request is not served
                    // here: refused, and the stream drained to its end.
                    self.answer_error(
                        ep,
                        id,
                        request_error::NOT_SUPPORTED,
                        "not supported by moqqy",
                    );
                    self.remove_request(id);
                    return Ok(());
                }
            };
            let req = request_mut(&mut self.streams, id).expect("request");
            req.kind = kind;
            self.events.push_back(ev);
            return Ok(());
        }

        let rid = req.request_id.expect("known request");
        let kind = req.kind;
        let answered = req.answered;
        if let Message::RequestUpdate(update) = &msg {
            if !answered
                || req.done
                || !matches!(
                    kind,
                    ReqKind::Subscribed
                        | ReqKind::Publish
                        | ReqKind::PublishReceived
                        | ReqKind::Fetched
                        | ReqKind::NamespacePublished
                        | ReqKind::NamespaceSubscribed
                        | ReqKind::TracksSubscribed
                )
            {
                return Err("REQUEST_UPDATE on an ineligible request stream".into());
            }
            if update
                .params
                .get_int(param::FORWARD)
                .is_some_and(|value| value > 1)
            {
                return Err("invalid update forwarding state".into());
            }
            req.incoming_updates.push_back(update.request_id);
            self.events.push_back(SessionEvent::RequestUpdate {
                request_id: rid,
                update_id: update.request_id,
                params: update.params.clone(),
            });
            return Ok(());
        }
        if answered && !req.done && !req.outgoing_updates.is_empty() {
            let update_id = req.outgoing_updates[0];
            let event = match &msg {
                Message::RequestOk(ok) if ok.track_properties.is_empty() => {
                    Some(SessionEvent::UpdateOk {
                        request_id: rid,
                        update_id,
                        params: ok.params.clone(),
                    })
                }
                Message::RequestOk(_) => return Err("track properties in update response".into()),
                Message::RequestError(error) => Some(SessionEvent::UpdateError {
                    request_id: rid,
                    update_id,
                    code: error.error_code,
                    reason: error.reason.0.clone(),
                }),
                _ => None,
            };
            if let Some(event) = event {
                req.outgoing_updates.pop_front();
                if matches!(event, SessionEvent::UpdateError { .. }) {
                    req.outgoing_updates.clear();
                }
                self.events.push_back(event);
                return Ok(());
            }
        }
        let ev = match (kind, msg) {
            (
                ReqKind::Subscribe,
                Message::SubscribeOk(SubscribeOk {
                    track_alias,
                    params,
                    track_properties,
                }),
            ) if !answered => {
                self.aliases.insert(track_alias, rid);
                SessionEvent::SubscribeOk {
                    request_id: rid,
                    track_alias,
                    params,
                    track_properties,
                }
            }
            // Draft-18 makes PUBLISH_OK an alias of REQUEST_OK: take either.
            (ReqKind::Publish, Message::PublishOk(PublishOk { params }))
            | (ReqKind::Publish, Message::RequestOk(RequestOk { params, .. }))
                if !answered =>
            {
                SessionEvent::PublishOk {
                    request_id: rid,
                    params,
                }
            }
            (
                ReqKind::Fetch,
                Message::FetchOk(FetchOk {
                    end_of_track,
                    end_location,
                    params,
                    track_properties,
                }),
            ) if !answered => SessionEvent::FetchOk {
                request_id: rid,
                end_of_track,
                end_location,
                params,
                track_properties,
            },
            (
                ReqKind::PublishNamespace
                | ReqKind::SubscribeNamespace
                | ReqKind::SubscribeTracks
                | ReqKind::TrackStatus,
                Message::RequestOk(RequestOk {
                    params,
                    track_properties,
                }),
            ) if !answered => SessionEvent::RequestOk {
                request_id: rid,
                params,
                track_properties,
            },
            (
                ReqKind::Subscribe
                | ReqKind::Publish
                | ReqKind::PublishNamespace
                | ReqKind::SubscribeNamespace
                | ReqKind::SubscribeTracks
                | ReqKind::TrackStatus
                | ReqKind::Fetch,
                Message::RequestError(RequestError {
                    error_code,
                    retry_interval,
                    reason,
                }),
            ) if !answered => SessionEvent::RequestError {
                request_id: rid,
                code: error_code,
                retry_interval,
                reason: reason.0,
            },
            // A subscription ends with PUBLISH_DONE whether it began with
            // our SUBSCRIBE or the peer's PUBLISH.
            (
                ReqKind::Subscribe | ReqKind::PublishReceived,
                Message::PublishDone(PublishDone {
                    status_code,
                    stream_count,
                    reason,
                }),
            ) => SessionEvent::PublishDone {
                request_id: rid,
                status_code,
                stream_count,
                reason: reason.0,
            },
            // The subscriber can cancel a PUBLISH it accepted, as it can a
            // SUBSCRIBE.
            (ReqKind::Subscribed | ReqKind::Publish, Message::Unsubscribe) => {
                SessionEvent::Unsubscribed { request_id: rid }
            }
            (ReqKind::NamespacePublished, Message::PublishNamespaceDone) => {
                SessionEvent::NamespaceDone { request_id: rid }
            }
            (ReqKind::SubscribeNamespace, Message::Namespace(n)) => {
                self.events.push_back(SessionEvent::NamespaceAdded {
                    request_id: rid,
                    suffix: n.suffix,
                });
                return Ok(());
            }
            (ReqKind::SubscribeNamespace, Message::NamespaceDone(n)) => {
                self.events.push_back(SessionEvent::NamespaceRemoved {
                    request_id: rid,
                    suffix: n.suffix,
                });
                return Ok(());
            }
            (ReqKind::SubscribeTracks, Message::PublishBlocked(b)) => {
                self.events.push_back(SessionEvent::PublishBlocked {
                    request_id: rid,
                    suffix: b.suffix,
                    name: b.name,
                });
                return Ok(());
            }
            (_, m) => return Err(format!("unexpected {} on a request stream", m.name())),
        };
        let ends = matches!(
            ev,
            SessionEvent::RequestError { .. }
                | SessionEvent::PublishDone { .. }
                | SessionEvent::Unsubscribed { .. }
                | SessionEvent::NamespaceDone { .. }
        ) || kind == ReqKind::TrackStatus;
        let mut fetch_over = false;
        self.mark_answered(id);
        if let Some(r) = self.req_mut(id) {
            r.done |= ends;
            // FETCH_OK after the objects have all come: nothing more to say.
            fetch_over = kind == ReqKind::Fetch && r.done && !ends;
        }
        if ends && kind == ReqKind::Fetch {
            // Objects already on their way are dropped with the request.
            self.discard_incoming_fetch(ep, rid);
        }
        if fetch_over {
            self.finish(ep, id);
        }
        // PUBLISH_DONE can overtake the data it counts: hold it until the
        // subscription's streams have arrived and ended.
        let held = match &ev {
            SessionEvent::PublishDone { stream_count, .. } => self
                .aliases
                .iter()
                .find(|(_, v)| **v == rid)
                .map(|(a, _)| *a)
                .filter(|a| self.streams_pending(*a, *stream_count))
                .map(|a| (a, *stream_count)),
            _ => None,
        };
        match held {
            Some((track_alias, stream_count)) => self.pending_done.push(PendingDone {
                request_id: rid,
                track_alias,
                stream_count,
                event: ev,
                deadline: self.now.map(|t| t + DONE_GRACE),
            }),
            None => self.events.push_back(ev),
        }
        // Objects that overtook SUBSCRIBE_OK follow it.
        self.release_held();
        if ends {
            // Close our side too; the request is over.
            self.finish(ep, id);
        }
        Ok(())
    }

    // ---------------------------------------------------------------
    // Output plumbing
    // ---------------------------------------------------------------

    // Each queued slice counts against both its stream and the session,
    // even when Bytes shares the underlying allocation with other clients.
    // A short write releases only its accepted prefix. A reset releases
    // the remaining length exactly once through discard_output. FIN has
    // no byte cost but must survive a blocked write, including empty FIN.
    fn queue_output(&mut self, id: StreamId, data: Bytes, fin: bool) {
        let Some(st) = self.streams.get_mut(&id) else {
            return;
        };
        if st.write_over {
            return;
        }
        let o = &mut st.out;
        if !data.is_empty() {
            self.out_bytes += data.len();
            o.len += data.len();
            o.chunks.push_back(data);
        }
        o.fin |= fin;
    }

    /// Drops what is queued on a stream; nothing more will be written.
    fn discard_output(&mut self, id: StreamId) {
        if let Some(st) = self.streams.get_mut(&id) {
            let o = std::mem::take(&mut st.out);
            self.out_bytes -= o.len;
            st.write_over = true;
        }
    }

    fn send(&mut self, ep: &mut Endpoint, id: StreamId, data: impl Into<Bytes>, fin: bool) {
        self.queue_output(id, data.into(), fin);
        self.flush(ep, id);
    }

    fn finish(&mut self, ep: &mut Endpoint, id: StreamId) {
        self.send(ep, id, Bytes::new(), true);
    }

    fn flush(&mut self, ep: &mut Endpoint, id: StreamId) {
        let Some(st) = self.streams.get_mut(&id) else {
            return;
        };
        let o = &mut st.out;
        loop {
            // FIN rides on the write that carries the last byte.
            let fin = o.fin && o.chunks.len() == 1;
            let Some(chunk) = o.chunks.front_mut() else {
                break;
            };
            match self.transport.write(ep, id, chunk, fin) {
                Ok(0) => return,
                Ok(n) => {
                    self.out_bytes -= n;
                    o.len -= n;
                    if n < chunk.len() {
                        chunk.advance(n);
                        return;
                    }
                    o.chunks.pop_front();
                    if fin {
                        self.discard_output(id);
                        self.retire(id);
                        return;
                    }
                }
                Err(_) => {
                    self.discard_output(id);
                    self.retire(id);
                    return;
                }
            }
        }
        if o.fin {
            let _ = self.transport.finish(ep, id);
            self.discard_output(id);
            self.retire(id);
        }
    }

    /// Opens a stream of ours and records it.
    fn open(
        &mut self,
        ep: &mut Endpoint,
        dir: Dir,
        kind: StreamKind,
    ) -> Result<StreamId, SessionError> {
        let id = self
            .transport
            .open_stream(ep, dir)?
            .ok_or(SessionError::StreamLimit)?;
        self.streams.insert(id, Stream::new(id, kind, true));
        Ok(id)
    }

    /// Forgets a stream once both of its directions are over. The one place
    /// a stream leaves the session.
    fn retire(&mut self, id: StreamId) {
        if self
            .streams
            .get(&id)
            .is_some_and(|st| st.read_over && st.write_over)
        {
            self.streams.remove(&id);
            self.transport.forget(id);
        }
    }

    /// Our side of a stream is abandoned (RESET_STREAM).
    fn reset_stream(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        code: u64,
    ) -> Result<(), TransportError> {
        self.discard_output(id);
        let r = self.transport.reset(ep, id, code);
        self.retire(id);
        r
    }

    /// The peer's side of a stream is no longer wanted (STOP_SENDING).
    /// Whatever already came is still read and dropped.
    fn stop_stream(&mut self, ep: &mut Endpoint, id: StreamId, code: u64) {
        let _ = self.transport.stop(ep, id, code);
        self.read_ended(id);
    }

    /// The request on stream `id`.
    fn req(&self, id: StreamId) -> Option<&ReqStream> {
        match &self.streams.get(&id)?.kind {
            StreamKind::Request(r) => Some(r),
            _ => None,
        }
    }

    fn req_mut(&mut self, id: StreamId) -> Option<&mut ReqStream> {
        match &mut self.streams.get_mut(&id)?.kind {
            StreamKind::Request(r) => Some(r),
            _ => None,
        }
    }

    /// Records that a request was answered, either way.
    fn mark_answered(&mut self, id: StreamId) {
        let Some(r) = self.req_mut(id) else { return };
        let was = r.answered;
        r.answered = true;
        if !was && r.kind == ReqKind::Subscribe {
            self.unanswered_subscribes -= 1;
        }
    }

    /// Forgets the request on stream `id`. The stream itself stays until
    /// both of its ends are over.
    fn remove_request(&mut self, id: StreamId) -> Option<ReqStream> {
        let st = self.streams.get_mut(&id)?;
        if !matches!(st.kind, StreamKind::Request(_)) {
            return None;
        }
        let StreamKind::Request(r) = std::mem::replace(&mut st.kind, StreamKind::Done) else {
            unreachable!()
        };
        if r.kind == ReqKind::Subscribe && !r.answered {
            self.unanswered_subscribes -= 1;
        }
        if let Some(rid) = r.request_id {
            if self.by_request.get(&rid) == Some(&id) {
                self.by_request.remove(&rid);
            }
        }
        self.retire(id);
        Some(*r)
    }

    /// How many streams the session keeps state for, its control streams
    /// included. For tests that check nothing is left behind.
    #[doc(hidden)]
    pub fn tracked_streams(&self) -> usize {
        self.streams.len()
    }

    /// Bytes queued on a stream and not yet accepted by the transport.
    pub fn buffered(&self, id: StreamId) -> usize {
        self.streams.get(&id).map_or(0, |st| st.out.len)
    }

    /// Total bytes queued across all streams and not yet accepted by the transport.
    pub fn buffered_total(&self) -> usize {
        self.out_bytes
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
