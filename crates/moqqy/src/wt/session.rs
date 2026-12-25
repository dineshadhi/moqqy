//! A sans-io WebTransport-over-HTTP/3 session on one QUIC connection.
//!
//! [`WtConnection`] does no I/O of its own. Feed it the QUIC events for its
//! connection with [`WtConnection::handle`], then read
//! [`WtConnection::poll_event`]. Its stream and datagram calls go through
//! the same [`Endpoint`], adding and stripping the WebTransport headers.
//! One session per connection is supported, which is what MoQ uses.

use super::h3::{
    self, error, frame, stream_type, Capsule, ConnectRequest, ConnectResponse, H3Error, Settings,
};
use super::varint;
use crate::quic::{self, Chunk, ConnectionHandle, Dir, Endpoint, Event, Read, Side, StreamId};
use bytes::{Buf, Bytes};
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Instant;

/// What happened on a WebTransport connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WtEvent {
    /// Server only: a client asked for a session. Answer with
    /// [`WtConnection::accept`] or [`WtConnection::reject`].
    SessionRequested(ConnectRequest),
    /// The session is up; `protocol` is the negotiated subprotocol.
    SessionReady { protocol: Option<String> },
    /// Client only: the server answered the CONNECT with this status.
    SessionRejected { status: u16 },
    /// The peer opened a WebTransport stream. It is also readable.
    StreamOpened(StreamId),
    /// A stream has data, a FIN or a reset to read.
    Readable(StreamId),
    /// A stream that refused a write can take more.
    Writable(StreamId),
    /// The peer asked us to stop writing; `code` is the WebTransport code.
    StreamStopped { id: StreamId, code: Option<u32> },
    /// More streams of this direction may be opened.
    StreamsAvailable(Dir),
    /// A datagram for the session is waiting in [`WtConnection::recv_datagram`].
    DatagramReceived,
    /// The session ended, by a CLOSE capsule or the CONNECT stream ending.
    SessionClosed { code: u32, reason: String },
    /// The QUIC connection closed.
    ConnectionClosed(quic::CloseReason),
}

/// An error from a WebTransport call.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WtError {
    #[error("the session is not ready")]
    NotReady,
    #[error("the session is closed")]
    SessionClosed,
    #[error("not a WebTransport stream")]
    UnknownStream,
    #[error("stream reset by the peer (code {0:?})")]
    Reset(Option<u32>),
    #[error("peer stopped reading this stream (code {0:?})")]
    Stopped(Option<u32>),
    #[error("HTTP/3: {0}")]
    H3(#[from] H3Error),
    #[error("QUIC: {0}")]
    Quic(quic::Error),
}

impl From<quic::Error> for WtError {
    fn from(e: quic::Error) -> Self {
        match e {
            quic::Error::Reset(c) => WtError::Reset(h3::h3_to_wt_code(c)),
            quic::Error::Stopped(c) => WtError::Stopped(h3::h3_to_wt_code(c)),
            quic::Error::UnknownStream => WtError::UnknownStream,
            e => WtError::Quic(e),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// Waiting for the QUIC handshake.
    Connecting,
    /// Client: waiting for the server's SETTINGS before sending CONNECT.
    AwaitSettings,
    /// Client: CONNECT sent. Server: waiting for, or holding, a CONNECT.
    Requesting,
    Ready,
    Closed,
}

/// How far a peer-opened stream has been classified.
#[derive(Debug)]
enum Incoming {
    /// Reading the stream type (uni) or first frame type (bidi).
    Header(Vec<u8>),
    /// The peer's control stream; buffered frame bytes.
    Control(Vec<u8>),
    /// A QPACK or unknown stream; read and dropped.
    Discard,
}

/// A WebTransport session over one QUIC connection.
#[derive(Debug)]
pub struct WtConnection {
    conn: ConnectionHandle,
    side: Side,
    state: State,
    /// Client: the request to send once the server's SETTINGS arrive.
    request: Option<ConnectRequest>,
    /// The CONNECT stream; its id is the session id.
    session: Option<StreamId>,
    /// Bytes read from the CONNECT stream and not parsed yet.
    connect_buf: Vec<u8>,
    peer_settings: Option<Settings>,
    peer_control: Option<StreamId>,
    /// Bytes waiting to go out before a stream's own data: control stream
    /// SETTINGS, WebTransport stream headers, CONNECT responses, capsules.
    prefix: HashMap<StreamId, (Vec<u8>, bool)>,
    incoming: HashMap<StreamId, Incoming>,
    /// Payload bytes read while finding a stream's header.
    leftover: HashMap<StreamId, (Bytes, bool)>,
    /// Ready WebTransport streams.
    streams: HashSet<StreamId>,
    /// Peer streams that named the session before it was ready.
    held: Vec<(StreamId, u64)>,
    events: VecDeque<WtEvent>,
    /// Send a reserved frame ahead of the request or response headers.
    grease: bool,
    /// Client: the header fields of the server's final CONNECT response.
    response_headers: Vec<(String, String)>,
}

const CHUNK: usize = 1024;

impl WtConnection {
    /// A client session that will send a CONNECT for `request` once the QUIC
    /// handshake is done and the server's SETTINGS have arrived.
    pub fn client(conn: ConnectionHandle, request: ConnectRequest) -> WtConnection {
        let mut c = WtConnection::new(conn, Side::Client);
        c.request = Some(request);
        c
    }

    /// A server session on an accepted connection.
    pub fn server(conn: ConnectionHandle) -> WtConnection {
        WtConnection::new(conn, Side::Server)
    }

    /// Sends a frame of a reserved type (RFC 9114, section 7.2.8) ahead of
    /// the CONNECT request or its response, as browsers and some servers
    /// do. Off by default; tests use it to check that peers' reserved
    /// frames are ignored.
    #[doc(hidden)]
    pub fn send_reserved_frames(&mut self, on: bool) {
        self.grease = on;
    }

    fn greased(&self, headers: Vec<u8>) -> Vec<u8> {
        if !self.grease {
            return headers;
        }
        let mut out = Vec::with_capacity(headers.len() + 16);
        h3::write_frame(&mut out, 0x1f * 7 + 0x21, b"reserved");
        out.extend_from_slice(&headers);
        out
    }

    fn new(conn: ConnectionHandle, side: Side) -> WtConnection {
        WtConnection {
            conn,
            side,
            state: State::Connecting,
            request: None,
            session: None,
            connect_buf: Vec::new(),
            peer_settings: None,
            peer_control: None,
            prefix: HashMap::new(),
            incoming: HashMap::new(),
            leftover: HashMap::new(),
            streams: HashSet::new(),
            held: Vec::new(),
            events: VecDeque::new(),
            grease: false,
            response_headers: Vec::new(),
        }
    }

    /// The QUIC connection this session runs on.
    pub fn connection(&self) -> ConnectionHandle {
        self.conn
    }

    /// The session id: the CONNECT stream's id, once known.
    pub fn session_id(&self) -> Option<StreamId> {
        self.session
    }

    pub fn is_ready(&self) -> bool {
        self.state == State::Ready
    }

    /// Client: the header fields of the server's answer to the CONNECT, once
    /// the session is ready, `:status` included, in the order they came.
    /// A CDN in front of the server may add its own, such as Cloudflare's
    /// `cf-ray`, whose suffix names the data center that answered.
    pub fn response_headers(&self) -> &[(String, String)] {
        &self.response_headers
    }

    /// The peer's HTTP/3 SETTINGS, once received.
    pub fn peer_settings(&self) -> Option<&Settings> {
        self.peer_settings.as_ref()
    }

    pub fn poll_event(&mut self) -> Option<WtEvent> {
        self.events.pop_front()
    }

    /// Handles one QUIC event for this connection. Events for other
    /// connections are ignored.
    /// `now` is used only if a protocol error closes the connection.
    pub fn handle(
        &mut self,
        ep: &mut Endpoint,
        now: Instant,
        conn: ConnectionHandle,
        event: &Event,
    ) {
        if conn != self.conn {
            return;
        }
        if let Err(e) = self.handle_inner(ep, event) {
            self.fail(ep, now, e.code(), &e.to_string());
        }
    }

    fn handle_inner(&mut self, ep: &mut Endpoint, event: &Event) -> Result<(), H3Error> {
        match event {
            Event::Connected => self.on_connected(ep),
            Event::StreamOpened(id) => {
                if !self.incoming.contains_key(id) && !self.streams.contains(id) {
                    self.incoming.insert(*id, Incoming::Header(Vec::new()));
                }
                self.on_readable(ep, *id)
            }
            Event::Readable(id) => self.on_readable(ep, *id),
            Event::Writable(id) => {
                self.flush_prefix(ep, *id);
                if self.streams.contains(id) && !self.prefix.contains_key(id) {
                    self.events.push_back(WtEvent::Writable(*id));
                }
                Ok(())
            }
            Event::StreamStopped { id, code } => {
                if self.streams.contains(id) {
                    self.events.push_back(WtEvent::StreamStopped {
                        id: *id,
                        code: h3::h3_to_wt_code(*code),
                    });
                }
                Ok(())
            }
            Event::StreamsAvailable(d) => {
                self.events.push_back(WtEvent::StreamsAvailable(*d));
                Ok(())
            }
            Event::DatagramReceived => {
                if self.state == State::Ready {
                    self.events.push_back(WtEvent::DatagramReceived);
                }
                Ok(())
            }
            Event::Closed(r) => {
                if self.state != State::Closed && self.state == State::Ready {
                    self.events.push_back(WtEvent::SessionClosed {
                        code: 0,
                        reason: String::new(),
                    });
                }
                self.state = State::Closed;
                self.events.push_back(WtEvent::ConnectionClosed(r.clone()));
                Ok(())
            }
            Event::Accepted { .. } => Ok(()),
        }
    }

    fn on_connected(&mut self, ep: &mut Endpoint) -> Result<(), H3Error> {
        if self.state != State::Connecting {
            return Ok(());
        }
        let id = self.open_raw(ep, Dir::Uni)?;
        let mut out = Vec::new();
        varint::encode(stream_type::CONTROL, &mut out);
        h3::write_frame(
            &mut out,
            frame::SETTINGS,
            &Settings::webtransport().encode(),
        );
        self.queue(ep, id, out, false);
        self.state = match self.side {
            Side::Client => State::AwaitSettings,
            Side::Server => State::Requesting,
        };
        self.maybe_send_connect(ep)
    }

    fn open_raw(&self, ep: &mut Endpoint, dir: Dir) -> Result<StreamId, H3Error> {
        match ep.open_stream(self.conn, dir) {
            Ok(Some(id)) => Ok(id),
            _ => Err(H3Error::Message("cannot open an HTTP/3 stream".into())),
        }
    }

    /// Writes `bytes` to `id` ahead of anything else, keeping what does not
    /// fit for the next `Writable`.
    fn queue(&mut self, ep: &mut Endpoint, id: StreamId, bytes: Vec<u8>, fin: bool) {
        self.prefix
            .entry(id)
            .and_modify(|(pending, finish)| {
                pending.extend_from_slice(&bytes);
                *finish |= fin;
            })
            .or_insert((bytes, fin));
        self.flush_prefix(ep, id);
    }

    /// Returns true once nothing is queued for `id`.
    fn flush_prefix(&mut self, ep: &mut Endpoint, id: StreamId) -> bool {
        let Some((buf, fin)) = self.prefix.get_mut(&id) else {
            return true;
        };
        match ep.write(self.conn, id, buf, *fin) {
            Ok(n) => {
                buf.drain(..n);
                if buf.is_empty() {
                    if *fin && n == 0 {
                        let _ = ep.finish(self.conn, id);
                    }
                    self.prefix.remove(&id);
                    return true;
                }
                false
            }
            Err(_) => {
                self.prefix.remove(&id);
                true
            }
        }
    }

    fn maybe_send_connect(&mut self, ep: &mut Endpoint) -> Result<(), H3Error> {
        if self.side != Side::Client || self.state != State::AwaitSettings {
            return Ok(());
        }
        let Some(s) = &self.peer_settings else {
            return Ok(());
        };
        if s.get(h3::setting::ENABLE_CONNECT_PROTOCOL) != Some(1) || !s.supports_webtransport() {
            return Err(H3Error::Settings("server does not support WebTransport"));
        }
        let Some(req) = &self.request else {
            return Ok(());
        };
        let id = self.open_raw(ep, Dir::Bi)?;
        self.session = Some(id);
        let bytes = self.greased(req.encode()?);
        self.queue(ep, id, bytes, false);
        self.state = State::Requesting;
        Ok(())
    }

    fn on_readable(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), H3Error> {
        if self.streams.contains(&id) {
            self.events.push_back(WtEvent::Readable(id));
            return Ok(());
        }
        if Some(id) == self.session {
            return self.read_connect_stream(ep, id);
        }
        match self.incoming.get(&id) {
            Some(Incoming::Header(_)) => self.classify(ep, id),
            Some(Incoming::Control(_)) => self.read_control(ep, id),
            // QPACK streams, and streams the application has forgotten: QUIC
            // frees a stream only once its peer's end has been read too.
            Some(Incoming::Discard) | None => {
                let mut buf = [0u8; CHUNK];
                while let Ok(Read::Data(_)) = ep.read(self.conn, id, &mut buf) {}
                Ok(())
            }
        }
    }

    /// Reads until the stream's header can be parsed.
    // A single read may contain only part of the session ID, or it may
    // include the first MoQ object bytes. Keep the original prefix until
    // both varints decode. Pass any suffix to wt_stream so read() returns
    // it before asking QUIC for more bytes.
    fn classify(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), H3Error> {
        let mut chunk = [0u8; 64];
        loop {
            let Some(Incoming::Header(buf)) = self.incoming.get_mut(&id) else {
                return Ok(());
            };
            // Try to parse what we have.
            if let Some((ty, a)) = varint::decode(buf) {
                match (id.is_uni(), ty) {
                    (true, stream_type::WEBTRANSPORT) | (false, frame::WEBTRANSPORT_STREAM) => {
                        if let Some((sid, b)) = varint::decode(&buf[a..]) {
                            let data = buf.split_off(a + b);
                            self.incoming.remove(&id);
                            return self.wt_stream(ep, id, sid, data, false);
                        }
                    }
                    (true, _) => {
                        let rest = buf.split_off(a);
                        return self.classify_uni(ep, id, ty, rest);
                    }
                    (false, frame::HEADERS) if self.side == Side::Server => {
                        if let Some((_, payload, used)) = h3::split_frame(buf)? {
                            let req = ConnectRequest::decode(payload);
                            let rest = buf.split_off(used);
                            self.incoming.remove(&id);
                            return self.on_request(ep, id, req, rest);
                        }
                    }
                    (false, frame::DATA | frame::HEADERS) => {
                        self.incoming.remove(&id);
                        let _ = ep.stop(self.conn, id, error::REQUEST_CANCELLED);
                        let _ = ep.reset(self.conn, id, error::REQUEST_CANCELLED);
                        return Ok(());
                    }
                    // Ignore unknown frames before the request (RFC 9114, section 9).
                    (false, _) => {
                        if let Some(used) = h3::split_frame(buf)?.map(|f| f.2) {
                            buf.drain(..used);
                            continue;
                        }
                    }
                }
            }
            match ep.read(self.conn, id, &mut chunk) {
                Ok(Read::Data(n)) => buf.extend_from_slice(&chunk[..n]),
                Ok(Read::Fin) | Err(_) => {
                    self.incoming.remove(&id);
                    return Ok(());
                }
                Ok(Read::Blocked) => return Ok(()),
            }
        }
    }

    fn classify_uni(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        ty: u64,
        rest: Vec<u8>,
    ) -> Result<(), H3Error> {
        match ty {
            stream_type::CONTROL => {
                if self.peer_control.is_some() {
                    return Err(H3Error::Message("second control stream".into()));
                }
                self.peer_control = Some(id);
                self.incoming.insert(id, Incoming::Control(rest));
                self.read_control(ep, id)
            }
            stream_type::QPACK_ENCODER | stream_type::QPACK_DECODER => {
                self.incoming.insert(id, Incoming::Discard);
                self.on_readable(ep, id)
            }
            _ => {
                // Push and unknown streams: refuse them (RFC 9114, 6.2).
                self.incoming.remove(&id);
                let _ = ep.stop(self.conn, id, error::STREAM_CREATION_ERROR);
                Ok(())
            }
        }
    }

    fn read_control(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), H3Error> {
        let mut chunk = [0u8; CHUNK];
        loop {
            let Some(Incoming::Control(buf)) = self.incoming.get_mut(&id) else {
                return Ok(());
            };
            let mut buf = std::mem::take(buf);
            let mut consumed = 0;
            while let Some((ty, payload, used)) = h3::split_frame(&buf[consumed..])? {
                consumed += used;
                match (ty, self.peer_settings.is_some()) {
                    (frame::SETTINGS, false) => {
                        self.peer_settings = Some(Settings::decode(payload)?);
                        self.maybe_send_connect(ep)?;
                    }
                    (frame::SETTINGS, true) => return Err(H3Error::UnexpectedFrame(ty)),
                    (_, false) => {
                        return Err(H3Error::Message(
                            "control stream must start with SETTINGS".into(),
                        ))
                    }
                    (frame::DATA | frame::HEADERS, true) => {
                        return Err(H3Error::UnexpectedFrame(ty))
                    }
                    // GOAWAY and anything else: nothing to do for one session.
                    _ => {}
                }
            }
            buf.drain(..consumed);
            let r = ep.read(self.conn, id, &mut chunk);
            if let Ok(Read::Data(n)) = r {
                buf.extend_from_slice(&chunk[..n]);
            }
            self.incoming.insert(id, Incoming::Control(buf));
            match r {
                Ok(Read::Data(_)) => {}
                Ok(Read::Blocked) => return Ok(()),
                Ok(Read::Fin) | Err(_) => {
                    return Err(H3Error::Message("peer closed its control stream".into()));
                }
            }
        }
    }

    /// A peer stream that names session `sid`.
    fn wt_stream(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        sid: u64,
        data: Vec<u8>,
        fin: bool,
    ) -> Result<(), H3Error> {
        if !data.is_empty() || fin {
            self.leftover.insert(id, (Bytes::from(data), fin));
        }
        if self.state != State::Ready {
            self.held.push((id, sid));
            return Ok(());
        }
        self.admit(ep, id, sid);
        Ok(())
    }

    fn admit(&mut self, ep: &mut Endpoint, id: StreamId, sid: u64) {
        if Some(sid) != self.session.map(|s| s.0) {
            self.leftover.remove(&id);
            let _ = ep.stop(self.conn, id, error::WT_BUFFERED_STREAM_REJECTED);
            if id.is_bidi() {
                let _ = ep.reset(self.conn, id, error::WT_BUFFERED_STREAM_REJECTED);
            }
            return;
        }
        self.streams.insert(id);
        self.events.push_back(WtEvent::StreamOpened(id));
        self.events.push_back(WtEvent::Readable(id));
    }

    fn on_request(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        req: Result<ConnectRequest, H3Error>,
        rest: Vec<u8>,
    ) -> Result<(), H3Error> {
        let reject = |ep: &mut Endpoint, this: &mut Self, status: u16| {
            let r = ConnectResponse {
                status,
                protocol: None,
            };
            if let Ok(bytes) = r.encode() {
                this.queue(ep, id, bytes, true);
            }
            let _ = ep.stop(this.conn, id, error::REQUEST_CANCELLED);
        };
        let req = match req {
            Ok(r) => r,
            Err(_) => {
                reject(ep, self, 400);
                return Ok(());
            }
        };
        if self.session.is_some() || self.state != State::Requesting {
            // One session per connection.
            reject(ep, self, 429);
            return Ok(());
        }
        self.session = Some(id);
        self.connect_buf = rest;
        self.events.push_back(WtEvent::SessionRequested(req));
        Ok(())
    }

    /// Server: accepts the requested session, choosing `protocol` (which
    /// should be one the client offered).
    pub fn accept(&mut self, ep: &mut Endpoint, protocol: Option<String>) -> Result<(), WtError> {
        let id = match (self.side, self.state, self.session) {
            (Side::Server, State::Requesting, Some(id)) => id,
            _ => return Err(WtError::NotReady),
        };
        let bytes = ConnectResponse {
            status: 200,
            protocol: protocol.clone(),
        }
        .encode()?;
        let bytes = self.greased(bytes);
        self.queue(ep, id, bytes, false);
        self.ready(ep, protocol);
        // Capsules may have arrived with the request.
        self.parse_capsules(ep);
        Ok(())
    }

    /// Server: refuses the requested session with an HTTP status.
    pub fn reject(&mut self, ep: &mut Endpoint, status: u16) -> Result<(), WtError> {
        let id = match (self.side, self.state, self.session) {
            (Side::Server, State::Requesting, Some(id)) => id,
            _ => return Err(WtError::NotReady),
        };
        let bytes = ConnectResponse {
            status,
            protocol: None,
        }
        .encode()?;
        let bytes = self.greased(bytes);
        self.queue(ep, id, bytes, true);
        let _ = ep.stop(self.conn, id, error::REQUEST_CANCELLED);
        self.session = None;
        Ok(())
    }

    fn ready(&mut self, ep: &mut Endpoint, protocol: Option<String>) {
        self.state = State::Ready;
        self.events.push_back(WtEvent::SessionReady { protocol });
        for (id, sid) in std::mem::take(&mut self.held) {
            self.admit(ep, id, sid);
        }
    }

    fn read_connect_stream(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), H3Error> {
        let mut chunk = [0u8; CHUNK];
        let mut fin = false;
        loop {
            match ep.read(self.conn, id, &mut chunk) {
                Ok(Read::Data(n)) => self.connect_buf.extend_from_slice(&chunk[..n]),
                Ok(Read::Blocked) => break,
                Ok(Read::Fin) | Err(_) => {
                    fin = true;
                    break;
                }
            }
            if self.connect_buf.len() > 2 * h3::MAX_FRAME as usize {
                return Err(H3Error::FrameTooLarge);
            }
        }
        if self.side == Side::Client && self.state == State::Requesting {
            // Wait for the final response; skip interim (1xx) ones.
            while let Some((ty, payload, used)) = h3::split_frame(&self.connect_buf)? {
                match ty {
                    frame::HEADERS => {}
                    frame::DATA => return Err(H3Error::UnexpectedFrame(ty)),
                    // Frames of unknown type, reserved ones included, are
                    // ignored (RFC 9114, section 9).
                    _ => {
                        self.connect_buf.drain(..used);
                        continue;
                    }
                }
                let resp = ConnectResponse::decode(payload)?;
                let fields = h3::response_fields(payload);
                self.connect_buf.drain(..used);
                if resp.status < 200 {
                    continue;
                }
                if (200..300).contains(&resp.status) {
                    self.response_headers = fields;
                    self.ready(ep, resp.protocol);
                } else {
                    self.state = State::Closed;
                    self.events.push_back(WtEvent::SessionRejected {
                        status: resp.status,
                    });
                    return Ok(());
                }
                break;
            }
        }
        if self.state == State::Ready {
            self.parse_capsules(ep);
        }
        if fin && self.state == State::Ready {
            self.end_session(ep, 0, String::new());
        } else if fin && self.state == State::Requesting && self.side == Side::Client {
            return Err(H3Error::Message(
                "CONNECT stream ended without a response".into(),
            ));
        }
        Ok(())
    }

    fn parse_capsules(&mut self, ep: &mut Endpoint) {
        loop {
            match Capsule::decode(&self.connect_buf) {
                Ok(Some((c, used))) => {
                    self.connect_buf.drain(..used);
                    if let Capsule::Close { code, reason } = c {
                        self.end_session(ep, code, reason);
                        return;
                    }
                }
                Ok(None) => return,
                Err(_) => {
                    self.end_session(ep, 0, "bad capsule".into());
                    return;
                }
            }
        }
    }

    fn end_session(&mut self, ep: &mut Endpoint, code: u32, reason: String) {
        if self.state == State::Closed {
            return;
        }
        self.state = State::Closed;
        if let Some(id) = self.session {
            let _ = ep.finish(self.conn, id);
        }
        for id in self.streams.drain() {
            let _ = ep.reset(self.conn, id, error::WT_SESSION_GONE);
            let _ = ep.stop(self.conn, id, error::WT_SESSION_GONE);
        }
        self.events
            .push_back(WtEvent::SessionClosed { code, reason });
    }

    fn fail(&mut self, ep: &mut Endpoint, now: Instant, code: u64, reason: &str) {
        tracing::debug!(code, reason, "closing HTTP/3 connection");
        ep.close(now, self.conn, code, reason.as_bytes());
        self.state = State::Closed;
    }

    // ---- The application's side ----

    /// Opens a WebTransport stream. `Ok(None)` means the peer's stream limit
    /// is reached; wait for [`WtEvent::StreamsAvailable`].
    pub fn open_stream(
        &mut self,
        ep: &mut Endpoint,
        dir: Dir,
    ) -> Result<Option<StreamId>, WtError> {
        let sid = self.ready_session()?;
        let Some(id) = ep.open_stream(self.conn, dir)? else {
            return Ok(None);
        };
        let mut header = Vec::new();
        match dir {
            Dir::Uni => varint::encode(stream_type::WEBTRANSPORT, &mut header),
            Dir::Bi => varint::encode(frame::WEBTRANSPORT_STREAM, &mut header),
        }
        varint::encode(sid.0, &mut header);
        self.streams.insert(id);
        self.queue(ep, id, header, false);
        Ok(Some(id))
    }

    fn ready_session(&self) -> Result<StreamId, WtError> {
        match (self.state, self.session) {
            (State::Ready, Some(id)) => Ok(id),
            (State::Closed, _) => Err(WtError::SessionClosed),
            _ => Err(WtError::NotReady),
        }
    }

    fn check_stream(&self, id: StreamId) -> Result<(), WtError> {
        if self.state == State::Closed {
            return Err(WtError::SessionClosed);
        }
        if !self.streams.contains(&id) {
            return Err(WtError::UnknownStream);
        }
        Ok(())
    }

    /// Writes to a stream; returns how many bytes were taken. Fewer than
    /// given means wait for [`WtEvent::Writable`].
    pub fn write(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        data: &[u8],
        fin: bool,
    ) -> Result<usize, WtError> {
        self.check_stream(id)?;
        if !self.flush_prefix(ep, id) {
            return Ok(0);
        }
        Ok(ep.write(self.conn, id, data, fin)?)
    }

    /// Ends a stream after what has been written.
    pub fn finish(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), WtError> {
        self.check_stream(id)?;
        if let Some(p) = self.prefix.get_mut(&id) {
            p.1 = true;
            self.flush_prefix(ep, id);
            return Ok(());
        }
        Ok(ep.finish(self.conn, id)?)
    }

    /// Reads from a stream. After [`WtEvent::Readable`], read until
    /// `Blocked`, `Fin` or an error.
    pub fn read(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        buf: &mut [u8],
    ) -> Result<Read, WtError> {
        self.check_stream(id)?;
        if let Some((data, fin)) = self.leftover.get_mut(&id) {
            if !data.is_empty() {
                let n = data.len().min(buf.len());
                buf[..n].copy_from_slice(&data[..n]);
                data.advance(n);
                return Ok(Read::Data(n));
            }
            let fin = *fin;
            self.leftover.remove(&id);
            if fin {
                return Ok(Read::Fin);
            }
        }
        Ok(ep.read(self.conn, id, buf)?)
    }

    /// Reads from a stream as shared bytes, at most `max` of them; see
    /// [`Endpoint::read_chunk`].
    pub fn read_chunk(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        max: usize,
    ) -> Result<Chunk, WtError> {
        self.check_stream(id)?;
        if let Some((data, fin)) = self.leftover.get_mut(&id) {
            if !data.is_empty() {
                let n = data.len().min(max);
                return Ok(Chunk::Data(data.split_to(n)));
            }
            let fin = *fin;
            self.leftover.remove(&id);
            if fin {
                return Ok(Chunk::Fin);
            }
        }
        Ok(ep.read_chunk(self.conn, id, max)?)
    }

    /// Abandons sending on a stream with a WebTransport error code.
    pub fn reset(&mut self, ep: &mut Endpoint, id: StreamId, code: u32) -> Result<(), WtError> {
        self.check_stream(id)?;
        self.prefix.remove(&id);
        Ok(ep.reset(self.conn, id, h3::wt_to_h3_code(code))?)
    }

    /// Asks the peer to stop sending on a stream.
    pub fn stop(&mut self, ep: &mut Endpoint, id: StreamId, code: u32) -> Result<(), WtError> {
        self.check_stream(id)?;
        self.leftover.remove(&id);
        Ok(ep.stop(self.conn, id, h3::wt_to_h3_code(code))?)
    }

    /// How many WebTransport streams the session still keeps state for.
    #[doc(hidden)]
    pub fn tracked_streams(&self) -> usize {
        self.streams.len()
    }

    /// Forgets a stream the application is done with.
    pub fn forget(&mut self, id: StreamId) {
        self.streams.remove(&id);
        self.leftover.remove(&id);
        self.prefix.remove(&id);
    }

    /// The largest datagram payload that fits right now.
    pub fn max_datagram_size(&mut self, ep: &mut Endpoint) -> Option<usize> {
        let sid = self.ready_session().ok()?;
        let max = ep.max_datagram_size(self.conn)?;
        max.checked_sub(varint::size(sid.0 / 4))
    }

    /// Sends an unreliable datagram on the session.
    pub fn send_datagram(&mut self, ep: &mut Endpoint, payload: &[u8]) -> Result<(), WtError> {
        let sid = self.ready_session()?;
        let mut d = Vec::with_capacity(payload.len() + 8);
        varint::encode(sid.0 / 4, &mut d);
        d.extend_from_slice(payload);
        Ok(ep.send_datagram(self.conn, Bytes::from(d))?)
    }

    /// The next datagram for this session, if any.
    pub fn recv_datagram(&mut self, ep: &mut Endpoint) -> Option<Bytes> {
        let sid = self.session?;
        while let Some(d) = ep.recv_datagram(self.conn) {
            if let Some((q, n)) = varint::decode(&d) {
                if q == sid.0 / 4 {
                    return Some(d.slice(n..));
                }
            }
        }
        None
    }

    /// Closes the session with a WebTransport code and reason. The QUIC
    /// connection stays open; close it with the endpoint if you are done.
    pub fn close(&mut self, ep: &mut Endpoint, code: u32, reason: &str) -> Result<(), WtError> {
        let id = self.ready_session()?;
        let mut reason = reason.to_string();
        if reason.len() > h3::MAX_CLOSE_REASON {
            let mut end = h3::MAX_CLOSE_REASON;
            while !reason.is_char_boundary(end) {
                end -= 1;
            }
            reason.truncate(end);
        }
        let mut out = Vec::new();
        Capsule::Close {
            code,
            reason: reason.clone(),
        }
        .encode(&mut out);
        self.queue(ep, id, out, true);
        for s in self.streams.drain() {
            let _ = ep.reset(self.conn, s, error::WT_SESSION_GONE);
            let _ = ep.stop(self.conn, s, error::WT_SESSION_GONE);
        }
        self.state = State::Closed;
        self.events
            .push_back(WtEvent::SessionClosed { code, reason });
        Ok(())
    }
}
