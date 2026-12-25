//! The quiche backend: quiche with its built-in BoringSSL.
//!
//! quiche is already sans-io at the connection level. This file adds what an
//! endpoint needs on top: routing datagrams to connections by connection ID,
//! accepting new connections, handing out stream IDs, and turning quiche's
//! readable/writable lists into events.

use super::*;
use boring::pkey::PKey;
use boring::ssl::{SslContextBuilder, SslMethod};
use boring::x509::X509;
use std::collections::{HashMap, HashSet, VecDeque};

const CID_LEN: usize = 16;
const MAX_UDP: usize = 1452;
/// The largest QUIC datagram payload quiche can hand over.
const MAX_DATAGRAM: usize = 65536;

struct Conn {
    conn: quiche::Connection,
    remote: SocketAddr,
    cids: Vec<Vec<u8>>,
    established: bool,
    closed: bool,
    /// Peer streams we have sent `StreamOpened` for and that can still
    /// bring data. Dropped once the peer's end has been read.
    known: HashSet<u64>,
    blocked: HashSet<u64>,
    stopped: HashSet<u64>,
    fin_pending: HashSet<u64>,
    /// Streams we have sent `Readable` for and that have not been read to
    /// `Blocked` since.
    notified: HashSet<u64>,
    next_bidi: u64,
    next_uni: u64,
    want_bidi: bool,
    want_uni: bool,
    dgram_notified: bool,
}

pub(crate) struct QuicheEndpoint {
    local: SocketAddr,
    config: quiche::Config,
    is_server: bool,
    conns: HashMap<u64, Conn>,
    by_cid: HashMap<Vec<u8>, u64>,
    next_handle: u64,
    responses: VecDeque<(SocketAddr, Vec<u8>)>,
    events: VecDeque<(ConnectionHandle, Event)>,
    recv_buf: Vec<u8>,
    /// Reused for each received datagram, which is then copied out at its
    /// own size.
    dgram_buf: Vec<u8>,
    /// Reused by `read_chunk`.
    read_buf: Vec<u8>,
}

fn cfg_err(e: impl fmt::Display) -> Error {
    Error::Config(e.to_string())
}

fn other(e: quiche::Error) -> Error {
    Error::Other(e.to_string())
}

fn base_config(
    ctx: SslContextBuilder,
    alpn: &[Vec<u8>],
    t: &TransportConfig,
) -> Result<quiche::Config, Error> {
    let mut c = quiche::Config::with_boring_ssl_ctx_builder(quiche::PROTOCOL_VERSION, ctx)
        .map_err(cfg_err)?;
    let protos: Vec<&[u8]> = alpn.iter().map(|p| p.as_slice()).collect();
    c.set_application_protos(&protos).map_err(cfg_err)?;
    c.set_max_idle_timeout(t.idle_timeout.as_millis() as u64);
    c.set_max_recv_udp_payload_size(MAX_UDP);
    c.set_max_send_udp_payload_size(MAX_UDP);
    c.set_initial_max_data(t.max_data);
    c.set_initial_max_stream_data_bidi_local(t.max_stream_data);
    c.set_initial_max_stream_data_bidi_remote(t.max_stream_data);
    c.set_initial_max_stream_data_uni(t.max_stream_data);
    c.set_initial_max_streams_bidi(t.max_bidi_streams);
    c.set_initial_max_streams_uni(t.max_uni_streams);
    c.set_disable_active_migration(true);
    if t.datagrams {
        c.enable_dgram(true, 1024, 1024);
    }
    Ok(c)
}

fn random_cid() -> Vec<u8> {
    let mut cid = vec![0u8; CID_LEN];
    rand::fill(&mut cid[..]);
    cid
}

impl QuicheEndpoint {
    fn new(local: SocketAddr, config: quiche::Config, is_server: bool) -> Self {
        Self {
            local,
            config,
            is_server,
            conns: HashMap::new(),
            by_cid: HashMap::new(),
            next_handle: 0,
            responses: VecDeque::new(),
            events: VecDeque::new(),
            recv_buf: Vec::new(),
            dgram_buf: vec![0; MAX_DATAGRAM],
            read_buf: Vec::new(),
        }
    }

    pub(crate) fn client(local: SocketAddr, config: ClientConfig) -> Result<Self, Error> {
        let mut ctx = SslContextBuilder::new(SslMethod::tls()).map_err(cfg_err)?;
        {
            let store = ctx.cert_store_mut();
            if config.web_pki_roots {
                for der in webpki_root_certs::TLS_SERVER_ROOT_CERTS {
                    // A few roots may not parse in BoringSSL; skip those.
                    if let Ok(x) = X509::from_der(der.as_ref()) {
                        let _ = store.add_cert(x);
                    }
                }
            }
            for der in &config.extra_roots {
                let x = X509::from_der(der.as_ref()).map_err(cfg_err)?;
                store.add_cert(x).map_err(cfg_err)?;
            }
        }
        let mut c = base_config(ctx, &config.alpn, &config.transport)?;
        c.verify_peer(!config.skip_verify);
        Ok(Self::new(local, c, false))
    }

    pub(crate) fn server(local: SocketAddr, config: ServerConfig) -> Result<Self, Error> {
        let mut ctx = SslContextBuilder::new(SslMethod::tls()).map_err(cfg_err)?;
        let mut chain = config.cert_chain.iter();
        let leaf = chain
            .next()
            .ok_or_else(|| Error::Config("empty certificate chain".into()))?;
        let leaf = X509::from_der(leaf.as_ref()).map_err(cfg_err)?;
        ctx.set_certificate(&leaf).map_err(cfg_err)?;
        for c in chain {
            ctx.add_extra_chain_cert(X509::from_der(c.as_ref()).map_err(cfg_err)?)
                .map_err(cfg_err)?;
        }
        let key = PKey::private_key_from_der(config.key.secret_der()).map_err(cfg_err)?;
        ctx.set_private_key(&key).map_err(cfg_err)?;
        ctx.check_private_key().map_err(cfg_err)?;
        let mut c = base_config(ctx, &config.alpn, &config.transport)?;
        c.verify_peer(false);
        Ok(Self::new(local, c, true))
    }

    fn insert(&mut self, conn: quiche::Connection, remote: SocketAddr, cids: Vec<Vec<u8>>) -> u64 {
        let h = self.next_handle;
        self.next_handle += 1;
        for cid in &cids {
            self.by_cid.insert(cid.clone(), h);
        }
        let (bidi, uni) = if self.is_server { (1, 3) } else { (0, 2) };
        self.conns.insert(
            h,
            Conn {
                conn,
                remote,
                cids,
                established: false,
                closed: false,
                known: HashSet::new(),
                blocked: HashSet::new(),
                stopped: HashSet::new(),
                fin_pending: HashSet::new(),
                notified: HashSet::new(),
                next_bidi: bidi,
                next_uni: uni,
                want_bidi: false,
                want_uni: false,
                dgram_notified: false,
            },
        );
        h
    }

    fn remove(&mut self, h: u64) {
        if let Some(c) = self.conns.remove(&h) {
            for cid in c.cids {
                self.by_cid.remove(&cid);
            }
        }
    }

    /// Turns the connection's state into events.
    ///
    /// quiche exposes sets of streams that can make progress. A caller
    /// may poll the endpoint repeatedly before consuming any stream data.
    /// `known` records whether we have announced a peer stream, while
    /// `notified` records the current readable interval. Draining a stream
    /// to Blocked re-arms the latter. Keeping these separate lets a later
    /// packet trigger Readable without creating a second StreamOpened.
    fn process(&mut self, h: u64) {
        let is_server = self.is_server;
        let Some(c) = self.conns.get_mut(&h) else {
            return;
        };
        let handle = ConnectionHandle(h);
        let ev = &mut self.events;

        if !c.established && c.conn.is_established() {
            c.established = true;
            ev.push_back((handle, Event::Connected));
        }

        if c.established && !c.closed {
            let local_side = if is_server {
                Side::Server
            } else {
                Side::Client
            };
            for id in c.conn.readable() {
                let sid = StreamId(id);
                if !sid.is_local(local_side) && c.known.insert(id) {
                    ev.push_back((handle, Event::StreamOpened(sid)));
                }
                // quiche lists a stream as readable until it is drained, so
                // tell the user once and wait for a read to hit Blocked.
                if c.notified.insert(id) {
                    ev.push_back((handle, Event::Readable(sid)));
                }
            }
            while let Some(id) = c.conn.stream_writable_next() {
                if let Err(quiche::Error::StreamStopped(code)) = c.conn.stream_capacity(id) {
                    if c.stopped.insert(id) {
                        c.blocked.remove(&id);
                        ev.push_back((
                            handle,
                            Event::StreamStopped {
                                id: StreamId(id),
                                code,
                            },
                        ));
                    }
                } else if c.blocked.remove(&id) {
                    ev.push_back((handle, Event::Writable(StreamId(id))));
                }
            }
            if c.want_bidi && c.conn.peer_streams_left_bidi() > 0 {
                c.want_bidi = false;
                ev.push_back((handle, Event::StreamsAvailable(Dir::Bi)));
            }
            if c.want_uni && c.conn.peer_streams_left_uni() > 0 {
                c.want_uni = false;
                ev.push_back((handle, Event::StreamsAvailable(Dir::Uni)));
            }
            if !c.dgram_notified && c.conn.dgram_recv_queue_len() > 0 {
                c.dgram_notified = true;
                ev.push_back((handle, Event::DatagramReceived));
            }
        }

        if c.conn.is_closed() {
            if !c.closed {
                let reason = if let Some(e) = c.conn.peer_error() {
                    close_reason(true, e)
                } else if c.conn.is_timed_out() {
                    CloseReason::TimedOut
                } else if let Some(e) = c.conn.local_error() {
                    close_reason(false, e)
                } else {
                    CloseReason::Other("connection closed".into())
                };
                ev.push_back((handle, Event::Closed(reason)));
            }
            self.remove(h);
        }
    }

    fn conn(&mut self, h: ConnectionHandle) -> Result<&mut Conn, Error> {
        match self.conns.get_mut(&h.0) {
            Some(c) if !c.closed => Ok(c),
            Some(_) => Err(Error::ConnectionClosed),
            None => Err(Error::UnknownConnection),
        }
    }
}

impl Conn {
    /// The peer's end of a stream has been read (FIN or reset). Once quiche
    /// agrees nothing more can arrive, its bookkeeping goes, so a long-lived
    /// connection does not grow with every stream it has carried.
    fn read_ended(&mut self, id: u64) {
        self.notified.remove(&id);
        if self.conn.stream_finished(id) {
            self.known.remove(&id);
            self.fin_pending.remove(&id);
        }
    }
}

fn close_reason(remote: bool, e: &quiche::ConnectionError) -> CloseReason {
    let reason = Bytes::copy_from_slice(&e.reason);
    if e.is_app {
        CloseReason::Application {
            remote,
            code: e.error_code,
            reason,
        }
    } else {
        CloseReason::Transport {
            remote,
            code: e.error_code,
            reason,
        }
    }
}

impl EndpointImpl for QuicheEndpoint {
    fn connect(
        &mut self,
        _now: Instant,
        remote: SocketAddr,
        server_name: &str,
    ) -> Result<ConnectionHandle, Error> {
        if self.is_server {
            return Err(Error::Config("server endpoints do not connect".into()));
        }
        let scid = random_cid();
        let conn = quiche::connect(
            Some(server_name),
            &quiche::ConnectionId::from_ref(&scid),
            self.local,
            remote,
            &mut self.config,
        )
        .map_err(other)?;
        let h = self.insert(conn, remote, vec![scid]);
        Ok(ConnectionHandle(h))
    }

    fn handle_datagram(&mut self, _now: Instant, from: SocketAddr, data: &[u8]) {
        let mut buf = std::mem::take(&mut self.recv_buf);
        buf.clear();
        buf.extend_from_slice(data);
        let hdr = match quiche::Header::from_slice(&mut buf, CID_LEN) {
            Ok(h) => h,
            Err(e) => {
                tracing::trace!(error = %e, "dropping unparsable QUIC packet");
                self.recv_buf = buf;
                return;
            }
        };
        let dcid = hdr.dcid.to_vec();
        let h = match self.by_cid.get(&dcid) {
            Some(h) => *h,
            None if self.is_server && hdr.ty == quiche::Type::Initial => {
                if !quiche::version_is_supported(hdr.version) {
                    let mut out = vec![0u8; MAX_UDP];
                    if let Ok(n) = quiche::negotiate_version(&hdr.scid, &hdr.dcid, &mut out) {
                        out.truncate(n);
                        self.responses.push_back((from, out));
                    }
                    self.recv_buf = buf;
                    return;
                }
                let scid = random_cid();
                let conn = match quiche::accept(
                    &quiche::ConnectionId::from_ref(&scid),
                    None,
                    self.local,
                    from,
                    &mut self.config,
                ) {
                    Ok(c) => c,
                    Err(e) => {
                        tracing::debug!(error = %e, "refused a QUIC connection");
                        self.recv_buf = buf;
                        return;
                    }
                };
                let h = self.insert(conn, from, vec![scid, dcid]);
                self.events
                    .push_back((ConnectionHandle(h), Event::Accepted { remote: from }));
                h
            }
            None => {
                self.recv_buf = buf;
                return;
            }
        };
        let local = self.local;
        if let Some(c) = self.conns.get_mut(&h) {
            let info = quiche::RecvInfo { from, to: local };
            if let Err(e) = c.conn.recv(&mut buf, info) {
                tracing::trace!(error = %e, "quiche recv failed");
            }
        }
        self.recv_buf = buf;
        self.process(h);
    }

    fn poll_transmit(&mut self, _now: Instant, buf: &mut Vec<u8>) -> Option<Transmit> {
        if let Some((to, data)) = self.responses.pop_front() {
            buf.clear();
            buf.extend_from_slice(&data);
            return Some(Transmit {
                destination: to,
                len: data.len(),
            });
        }
        let hs: Vec<u64> = self.conns.keys().copied().collect();
        // Sized once: quiche writes the packet over whatever is there.
        buf.resize(MAX_UDP, 0);
        for h in hs {
            let r = self.conns.get_mut(&h)?.conn.send(buf);
            match r {
                Ok((n, info)) => {
                    buf.truncate(n);
                    self.process(h);
                    return Some(Transmit {
                        destination: info.to,
                        len: n,
                    });
                }
                Err(quiche::Error::Done) => self.process(h),
                Err(e) => {
                    tracing::debug!(error = %e, "quiche send failed");
                    self.process(h);
                }
            }
        }
        buf.clear();
        None
    }

    fn poll_timeout(&mut self) -> Option<Instant> {
        self.conns
            .values()
            .filter_map(|c| c.conn.timeout_instant())
            .min()
    }

    fn handle_timeout(&mut self, now: Instant) {
        let hs: Vec<u64> = self.conns.keys().copied().collect();
        for h in hs {
            if let Some(c) = self.conns.get_mut(&h) {
                if c.conn.timeout_instant().is_some_and(|t| t <= now) {
                    c.conn.on_timeout();
                }
            }
            self.process(h);
        }
    }

    fn poll_event(&mut self) -> Option<(ConnectionHandle, Event)> {
        if self.events.is_empty() {
            let hs: Vec<u64> = self.conns.keys().copied().collect();
            for h in hs {
                self.process(h);
            }
        }
        self.events.pop_front()
    }

    fn alpn(&self, h: ConnectionHandle) -> Option<Vec<u8>> {
        let p = self.conns.get(&h.0)?.conn.application_proto();
        (!p.is_empty()).then(|| p.to_vec())
    }

    fn remote_address(&self, h: ConnectionHandle) -> Option<SocketAddr> {
        Some(self.conns.get(&h.0)?.remote)
    }

    fn open_stream(&mut self, h: ConnectionHandle, d: Dir) -> Result<Option<StreamId>, Error> {
        let c = self.conn(h)?;
        if !c.established {
            return Ok(None);
        }
        let (left, next, want) = match d {
            Dir::Bi => (
                c.conn.peer_streams_left_bidi(),
                &mut c.next_bidi,
                &mut c.want_bidi,
            ),
            Dir::Uni => (
                c.conn.peer_streams_left_uni(),
                &mut c.next_uni,
                &mut c.want_uni,
            ),
        };
        if left == 0 {
            *want = true;
            return Ok(None);
        }
        let id = *next;
        *next += 4;
        // quiche creates a stream when it is first written to. Create it now
        // so the stream limit counts it at once.
        let _ = c.conn.stream_priority(id, 127, true);
        Ok(Some(StreamId(id)))
    }

    fn write(
        &mut self,
        h: ConnectionHandle,
        id: StreamId,
        data: &[u8],
        fin: bool,
    ) -> Result<usize, Error> {
        let c = self.conn(h)?;
        match c.conn.stream_send(id.0, data, fin) {
            Ok(n) => {
                if n < data.len() {
                    c.blocked.insert(id.0);
                }
                Ok(n)
            }
            Err(quiche::Error::Done) => {
                c.blocked.insert(id.0);
                Ok(0)
            }
            Err(quiche::Error::StreamStopped(code)) => Err(Error::Stopped(code)),
            Err(quiche::Error::InvalidStreamState(_)) | Err(quiche::Error::FinalSize) => {
                Err(Error::UnknownStream)
            }
            Err(e) => Err(other(e)),
        }
    }

    fn finish(&mut self, h: ConnectionHandle, id: StreamId) -> Result<(), Error> {
        let c = self.conn(h)?;
        match c.conn.stream_send(id.0, b"", true) {
            Ok(_) => Ok(()),
            Err(quiche::Error::Done) => {
                c.blocked.insert(id.0);
                Ok(())
            }
            Err(quiche::Error::StreamStopped(code)) => Err(Error::Stopped(code)),
            Err(_) => Err(Error::UnknownStream),
        }
    }

    fn read(&mut self, h: ConnectionHandle, id: StreamId, buf: &mut [u8]) -> Result<Read, Error> {
        let side = if self.is_server {
            Side::Server
        } else {
            Side::Client
        };
        let c = self.conn(h)?;
        if c.fin_pending.remove(&id.0) {
            c.read_ended(id.0);
            return Ok(Read::Fin);
        }
        let r = match c.conn.stream_recv(id.0, buf) {
            Ok((0, true)) => Ok(Read::Fin),
            Ok((n, fin)) => {
                if fin {
                    c.fin_pending.insert(id.0);
                }
                return Ok(Read::Data(n));
            }
            Err(quiche::Error::Done) => Ok(Read::Blocked),
            Err(quiche::Error::StreamReset(code)) => Err(Error::Reset(code)),
            // A peer stream that has not arrived yet: nothing to read, as with quinn.
            Err(quiche::Error::InvalidStreamState(_))
                if !id.is_local(side) && !c.known.contains(&id.0) =>
            {
                Ok(Read::Blocked)
            }
            Err(_) => Err(Error::UnknownStream),
        };
        match r {
            Ok(Read::Fin) | Err(Error::Reset(_)) => c.read_ended(id.0),
            _ => {
                c.notified.remove(&id.0);
            }
        }
        r
    }

    fn read_chunk(
        &mut self,
        h: ConnectionHandle,
        id: StreamId,
        max: usize,
    ) -> Result<Chunk, Error> {
        // quiche copies out of its own buffers, so read into one of ours
        // and copy that at its own size.
        let mut buf = std::mem::take(&mut self.read_buf);
        buf.resize(max.min(MAX_DATAGRAM), 0);
        let r = self.read(h, id, &mut buf).map(|r| match r {
            Read::Data(n) => Chunk::Data(Bytes::copy_from_slice(&buf[..n])),
            Read::Fin => Chunk::Fin,
            Read::Blocked => Chunk::Blocked,
        });
        self.read_buf = buf;
        r
    }

    fn reset(&mut self, h: ConnectionHandle, id: StreamId, code: u64) -> Result<(), Error> {
        let c = self.conn(h)?;
        c.blocked.remove(&id.0);
        c.stopped.remove(&id.0);
        match c.conn.stream_shutdown(id.0, quiche::Shutdown::Write, code) {
            Ok(()) | Err(quiche::Error::Done) => Ok(()),
            Err(_) => Err(Error::UnknownStream),
        }
    }

    fn stop(&mut self, h: ConnectionHandle, id: StreamId, code: u64) -> Result<(), Error> {
        let c = self.conn(h)?;
        match c.conn.stream_shutdown(id.0, quiche::Shutdown::Read, code) {
            Ok(()) | Err(quiche::Error::Done) => Ok(()),
            Err(_) => Err(Error::UnknownStream),
        }
    }

    fn send_datagram(&mut self, h: ConnectionHandle, data: Bytes) -> Result<(), Error> {
        let c = self.conn(h)?;
        match c.conn.dgram_send(&data) {
            Ok(()) | Err(quiche::Error::Done) => Ok(()),
            Err(quiche::Error::InvalidState) => Err(Error::DatagramsUnsupported),
            Err(quiche::Error::BufferTooShort) => Err(Error::DatagramTooLarge),
            Err(e) => Err(other(e)),
        }
    }

    fn recv_datagram(&mut self, h: ConnectionHandle) -> Option<Bytes> {
        let buf = &mut self.dgram_buf;
        let c = match self.conns.get_mut(&h.0) {
            Some(c) if !c.closed => c,
            _ => return None,
        };
        match c.conn.dgram_recv(buf) {
            // Copied at its own size: a Bytes made from the whole buffer
            // would keep 64 KiB alive for every datagram.
            Ok(n) => Some(Bytes::copy_from_slice(&buf[..n])),
            Err(_) => {
                c.dgram_notified = false;
                None
            }
        }
    }

    fn max_datagram_size(&mut self, h: ConnectionHandle) -> Option<usize> {
        self.conns.get(&h.0)?.conn.dgram_max_writable_len()
    }

    fn stats(&self, h: ConnectionHandle) -> Option<ConnectionStats> {
        let c = self.conns.get(&h.0)?;
        let s = c.conn.stats();
        let path = c.conn.path_stats().find(|p| p.active);
        Some(ConnectionStats {
            rtt: path.as_ref().map(|p| p.rtt).unwrap_or_default(),
            min_rtt: path.as_ref().and_then(|p| p.min_rtt),
            cwnd: path.as_ref().map_or(0, |p| p.cwnd as u64),
            sent_packets: s.sent as u64,
            recv_packets: s.recv as u64,
            lost_packets: s.lost as u64,
            sent_bytes: s.sent_bytes,
            recv_bytes: s.recv_bytes,
            lost_bytes: s.lost_bytes,
            retransmitted_bytes: Some(s.stream_retrans_bytes),
            estimated_send_rate: path.as_ref().map(|p| p.delivery_rate).filter(|&r| r > 0),
        })
    }

    fn close(&mut self, _now: Instant, h: ConnectionHandle, code: u64, reason: &[u8]) {
        if let Some(c) = self.conns.get_mut(&h.0) {
            if c.closed {
                return;
            }
            let _ = c.conn.close(true, code, reason);
            c.closed = true;
            self.events.push_back((
                h,
                Event::Closed(CloseReason::Application {
                    remote: false,
                    code,
                    reason: Bytes::copy_from_slice(reason),
                }),
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcgen::{CertificateParams, KeyPair};
    use rustls_pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

    /// The per-stream sets shrink back once each stream's data is read,
    /// rather than growing with every stream a connection carries.
    #[test]
    fn finished_streams_leave_no_bookkeeping() {
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec!["localhost".to_string()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let alpn = vec![b"test".to_vec()];
        let mut cc = ClientConfig::with_roots(alpn.clone(), Vec::new());
        cc.skip_verify = true;
        let sc = ServerConfig::new(
            alpn,
            vec![cert.der().clone()],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
        );
        let ca: SocketAddr = "127.0.0.1:40000".parse().unwrap();
        let sa: SocketAddr = "127.0.0.1:4433".parse().unwrap();
        let mut a = QuicheEndpoint::client(ca, cc).unwrap();
        let mut b = QuicheEndpoint::server(sa, sc).unwrap();
        let now = Instant::now();
        let client = a.connect(now, sa, "localhost").unwrap();
        let (mut out, mut buf) = (Vec::new(), [0u8; 64]);
        let (mut server, mut opened, mut ended) = (None, 0, 0);
        for _ in 0..1000 {
            let mut moved = false;
            while let Some(t) = a.poll_transmit(now, &mut out) {
                b.handle_datagram(now, ca, &out[..t.len]);
                moved = true;
            }
            while let Some(t) = b.poll_transmit(now, &mut out) {
                a.handle_datagram(now, sa, &out[..t.len]);
                moved = true;
            }
            while let Some((h, e)) = a.poll_event() {
                if e == Event::Connected && h == client {
                    for _ in 0..50 {
                        let id = a.open_stream(client, Dir::Uni).unwrap().unwrap();
                        assert_eq!(a.write(client, id, b"hello", true).unwrap(), 5);
                        opened += 1;
                    }
                }
            }
            while let Some((h, e)) = b.poll_event() {
                server = Some(h);
                if let Event::Readable(id) = e {
                    loop {
                        match b.read(h, id, &mut buf).unwrap() {
                            Read::Data(_) => {}
                            Read::Fin => {
                                ended += 1;
                                break;
                            }
                            Read::Blocked => break,
                        }
                    }
                }
            }
            if ended == 50 || !moved {
                break;
            }
        }
        assert_eq!((opened, ended), (50, 50));
        let c = &b.conns[&server.unwrap().0];
        assert!(c.known.is_empty(), "known: {}", c.known.len());
        assert!(c.notified.is_empty(), "notified: {}", c.notified.len());
        assert!(c.fin_pending.is_empty());
        assert!(a.conns[&client.0].known.is_empty());
    }
}
