//! The quinn backend: quinn-proto, with rustls and the aws-lc-rs provider.

use super::*;
use bytes::BytesMut;
use quinn_proto as qp;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

struct Conn {
    qh: qp::ConnectionHandle,
    conn: qp::Connection,
    closed: bool,
}

pub(crate) struct QuinnEndpoint {
    endpoint: qp::Endpoint,
    client: Option<qp::ClientConfig>,
    conns: HashMap<u64, Conn>,
    by_quinn: HashMap<qp::ConnectionHandle, u64>,
    next_handle: u64,
    responses: VecDeque<(SocketAddr, Vec<u8>)>,
    events: VecDeque<(ConnectionHandle, Event)>,
    scratch: Vec<u8>,
}

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

fn cfg_err(e: impl fmt::Display) -> Error {
    Error::Config(e.to_string())
}

fn varint(v: u64) -> Result<qp::VarInt, Error> {
    qp::VarInt::from_u64(v).map_err(|_| Error::Other(format!("{v} does not fit a QUIC varint")))
}

fn transport(t: &TransportConfig) -> Result<qp::TransportConfig, Error> {
    let mut tc = qp::TransportConfig::default();
    tc.max_idle_timeout(Some(
        qp::IdleTimeout::try_from(t.idle_timeout).map_err(cfg_err)?,
    ))
    .keep_alive_interval(t.keep_alive)
    .max_concurrent_bidi_streams(varint(t.max_bidi_streams)?)
    .max_concurrent_uni_streams(varint(t.max_uni_streams)?)
    .receive_window(varint(t.max_data)?)
    .stream_receive_window(varint(t.max_stream_data)?)
    .datagram_receive_buffer_size(t.datagrams.then_some(1024 * 1024));
    Ok(tc)
}

/// What a congestion window carries per round trip, in bytes per second.
fn rate(cwnd: u64, rtt: Duration) -> Option<u64> {
    let micros = rtt.as_micros() as u64;
    (micros > 0 && cwnd > 0).then(|| cwnd.saturating_mul(1_000_000) / micros)
}

fn close_reason(e: qp::ConnectionError) -> CloseReason {
    use qp::ConnectionError as E;
    match e {
        E::ApplicationClosed(c) => CloseReason::Application {
            remote: true,
            code: c.error_code.into_inner(),
            reason: c.reason,
        },
        E::ConnectionClosed(c) => CloseReason::Transport {
            remote: true,
            code: u64::from(c.error_code),
            reason: c.reason,
        },
        E::TimedOut => CloseReason::TimedOut,
        E::LocallyClosed => CloseReason::Application {
            remote: false,
            code: 0,
            reason: Bytes::new(),
        },
        other => CloseReason::Other(other.to_string()),
    }
}

fn sid(id: StreamId) -> qp::StreamId {
    qp::StreamId::from(qp::VarInt::from_u64(id.0).unwrap_or(qp::VarInt::MAX))
}

fn our_sid(id: qp::StreamId) -> StreamId {
    StreamId(qp::VarInt::from(id).into_inner())
}

fn dir(d: Dir) -> qp::Dir {
    match d {
        Dir::Bi => qp::Dir::Bi,
        Dir::Uni => qp::Dir::Uni,
    }
}

impl QuinnEndpoint {
    fn new(server: Option<Arc<qp::ServerConfig>>, client: Option<qp::ClientConfig>) -> Self {
        Self {
            endpoint: qp::Endpoint::new(
                Arc::new(qp::EndpointConfig::default()),
                server,
                true,
                None,
            ),
            client,
            conns: HashMap::new(),
            by_quinn: HashMap::new(),
            next_handle: 0,
            responses: VecDeque::new(),
            events: VecDeque::new(),
            scratch: Vec::new(),
        }
    }

    pub(crate) fn client(config: ClientConfig) -> Result<Self, Error> {
        let mut roots = rustls::RootCertStore::empty();
        if config.web_pki_roots {
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        }
        for c in &config.extra_roots {
            roots.add(c.clone()).map_err(cfg_err)?;
        }
        let mut tls = rustls::ClientConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(cfg_err)?
            .with_root_certificates(roots)
            .with_no_client_auth();
        if config.skip_verify {
            tls.dangerous()
                .set_certificate_verifier(Arc::new(SkipVerify(provider())));
        }
        tls.alpn_protocols = config.alpn.clone();
        let quic = qp::crypto::rustls::QuicClientConfig::try_from(tls).map_err(cfg_err)?;
        let mut cc = qp::ClientConfig::new(Arc::new(quic));
        cc.transport_config(Arc::new(transport(&config.transport)?));
        Ok(Self::new(None, Some(cc)))
    }

    pub(crate) fn server(config: ServerConfig) -> Result<Self, Error> {
        let mut tls = rustls::ServerConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(cfg_err)?
            .with_no_client_auth()
            .with_single_cert(config.cert_chain.clone(), config.key.clone_key())
            .map_err(cfg_err)?;
        tls.alpn_protocols = config.alpn.clone();
        tls.max_early_data_size = 0;
        let quic = qp::crypto::rustls::QuicServerConfig::try_from(tls).map_err(cfg_err)?;
        let mut sc = qp::ServerConfig::with_crypto(Arc::new(quic));
        sc.transport_config(Arc::new(transport(&config.transport)?));
        Ok(Self::new(Some(Arc::new(sc)), None))
    }

    fn insert(&mut self, qh: qp::ConnectionHandle, conn: qp::Connection) -> ConnectionHandle {
        let h = self.next_handle;
        self.next_handle += 1;
        self.by_quinn.insert(qh, h);
        self.conns.insert(
            h,
            Conn {
                qh,
                conn,
                closed: false,
            },
        );
        ConnectionHandle(h)
    }

    /// Moves endpoint events between the connection and the endpoint, then
    /// turns connection events into ours.
    ///
    /// Quinn has two event queues. The endpoint consumes connection-ID
    /// and lifecycle updates and can immediately send work back to the
    /// connection. Service that exchange before exposing application
    /// events. A connection can report loss while QUIC still needs it
    /// for draining, so reporting Closed and removing the handle are
    /// separate operations.
    fn drive(&mut self, h: u64) {
        let Some(c) = self.conns.get_mut(&h) else {
            return;
        };
        let handle = ConnectionHandle(h);
        while let Some(ev) = c.conn.poll_endpoint_events() {
            if let Some(cev) = self.endpoint.handle_event(c.qh, ev) {
                c.conn.handle_event(cev);
            }
        }
        while let Some(ev) = c.conn.poll() {
            use qp::StreamEvent as S;
            match ev {
                qp::Event::Connected => self.events.push_back((handle, Event::Connected)),
                qp::Event::ConnectionLost { reason } => {
                    if !c.closed {
                        c.closed = true;
                        self.events
                            .push_back((handle, Event::Closed(close_reason(reason))));
                    }
                }
                qp::Event::Stream(S::Opened { dir }) => {
                    while let Some(id) = c.conn.streams().accept(dir) {
                        self.events
                            .push_back((handle, Event::StreamOpened(our_sid(id))));
                    }
                }
                qp::Event::Stream(S::Readable { id }) => self
                    .events
                    .push_back((handle, Event::Readable(our_sid(id)))),
                qp::Event::Stream(S::Writable { id }) => self
                    .events
                    .push_back((handle, Event::Writable(our_sid(id)))),
                qp::Event::Stream(S::Stopped { id, error_code }) => self.events.push_back((
                    handle,
                    Event::StreamStopped {
                        id: our_sid(id),
                        code: error_code.into_inner(),
                    },
                )),
                qp::Event::Stream(S::Available { dir }) => self.events.push_back((
                    handle,
                    Event::StreamsAvailable(match dir {
                        qp::Dir::Bi => Dir::Bi,
                        qp::Dir::Uni => Dir::Uni,
                    }),
                )),
                qp::Event::DatagramReceived => {
                    self.events.push_back((handle, Event::DatagramReceived))
                }
                qp::Event::Stream(S::Finished { .. })
                | qp::Event::HandshakeDataReady
                | qp::Event::DatagramsUnblocked => {}
            }
        }
        if c.conn.is_drained() {
            if !c.closed {
                self.events.push_back((
                    handle,
                    Event::Closed(CloseReason::Application {
                        remote: false,
                        code: 0,
                        reason: Bytes::new(),
                    }),
                ));
            }
            let qh = c.qh;
            self.conns.remove(&h);
            self.by_quinn.remove(&qh);
        }
    }

    fn drive_all(&mut self) {
        let hs: Vec<u64> = self.conns.keys().copied().collect();
        for h in hs {
            self.drive(h);
        }
    }

    /// The connection, if `id` can be used in that direction: quinn panics
    /// on reading a stream it may only send on, and the other way round.
    fn conn_for(
        &mut self,
        h: ConnectionHandle,
        id: StreamId,
        sending: bool,
    ) -> Result<&mut qp::Connection, Error> {
        let conn = self.conn(h)?;
        if id.is_uni() {
            let ours = id.is_client_initiated() == (conn.side() == qp::Side::Client);
            if ours != sending {
                return Err(Error::UnknownStream);
            }
        }
        Ok(conn)
    }

    fn conn(&mut self, h: ConnectionHandle) -> Result<&mut qp::Connection, Error> {
        match self.conns.get_mut(&h.0) {
            Some(c) if !c.closed => Ok(&mut c.conn),
            Some(_) => Err(Error::ConnectionClosed),
            None => Err(Error::UnknownConnection),
        }
    }
}

impl EndpointImpl for QuinnEndpoint {
    fn connect(
        &mut self,
        now: Instant,
        remote: SocketAddr,
        server_name: &str,
    ) -> Result<ConnectionHandle, Error> {
        let cc = self
            .client
            .clone()
            .ok_or_else(|| Error::Config("no client config".into()))?;
        let (qh, conn) = self
            .endpoint
            .connect(now, cc, remote, server_name)
            .map_err(|e| Error::Other(e.to_string()))?;
        let h = self.insert(qh, conn);
        self.drive(h.0);
        Ok(h)
    }

    fn handle_datagram(&mut self, now: Instant, from: SocketAddr, data: &[u8]) {
        let mut buf = std::mem::take(&mut self.scratch);
        buf.clear();
        let ev = self
            .endpoint
            .handle(now, from, None, None, BytesMut::from(data), &mut buf);
        match ev {
            Some(qp::DatagramEvent::ConnectionEvent(qh, cev)) => {
                if let Some(&h) = self.by_quinn.get(&qh) {
                    if let Some(c) = self.conns.get_mut(&h) {
                        c.conn.handle_event(cev);
                    }
                    self.drive(h);
                }
            }
            Some(qp::DatagramEvent::NewConnection(incoming)) => {
                buf.clear();
                let remote = incoming.remote_address();
                match self.endpoint.accept(incoming, now, &mut buf, None) {
                    Ok((qh, conn)) => {
                        let h = self.insert(qh, conn);
                        self.events.push_back((h, Event::Accepted { remote }));
                        self.drive(h.0);
                    }
                    Err(e) => {
                        tracing::debug!(error = %e.cause, "refused a QUIC connection");
                        if let Some(t) = e.response {
                            self.responses
                                .push_back((t.destination, buf[..t.size].to_vec()));
                        }
                    }
                }
            }
            Some(qp::DatagramEvent::Response(t)) => {
                self.responses
                    .push_back((t.destination, buf[..t.size].to_vec()));
            }
            None => {}
        }
        self.scratch = buf;
    }

    fn poll_transmit(&mut self, now: Instant, buf: &mut Vec<u8>) -> Option<Transmit> {
        if let Some((to, data)) = self.responses.pop_front() {
            buf.clear();
            buf.extend_from_slice(&data);
            return Some(Transmit {
                destination: to,
                len: data.len(),
            });
        }
        let hs: Vec<u64> = self.conns.keys().copied().collect();
        for h in hs {
            buf.clear();
            let t = self.conns.get_mut(&h)?.conn.poll_transmit(now, 1, buf);
            self.drive(h);
            if let Some(t) = t {
                return Some(Transmit {
                    destination: t.destination,
                    len: t.size,
                });
            }
        }
        None
    }

    fn poll_timeout(&mut self) -> Option<Instant> {
        self.conns
            .values_mut()
            .filter_map(|c| c.conn.poll_timeout())
            .min()
    }

    fn handle_timeout(&mut self, now: Instant) {
        let hs: Vec<u64> = self.conns.keys().copied().collect();
        for h in hs {
            if let Some(c) = self.conns.get_mut(&h) {
                if c.conn.poll_timeout().is_some_and(|t| t <= now) {
                    c.conn.handle_timeout(now);
                }
            }
            self.drive(h);
        }
    }

    fn poll_event(&mut self) -> Option<(ConnectionHandle, Event)> {
        if self.events.is_empty() {
            self.drive_all();
        }
        self.events.pop_front()
    }

    fn alpn(&self, h: ConnectionHandle) -> Option<Vec<u8>> {
        let c = self.conns.get(&h.0)?;
        let data = c.conn.crypto_session().handshake_data()?;
        data.downcast::<qp::crypto::rustls::HandshakeData>()
            .ok()?
            .protocol
    }

    fn remote_address(&self, h: ConnectionHandle) -> Option<SocketAddr> {
        Some(self.conns.get(&h.0)?.conn.remote_address())
    }

    fn open_stream(&mut self, h: ConnectionHandle, d: Dir) -> Result<Option<StreamId>, Error> {
        Ok(self.conn(h)?.streams().open(dir(d)).map(our_sid))
    }

    fn write(
        &mut self,
        h: ConnectionHandle,
        id: StreamId,
        data: &[u8],
        fin: bool,
    ) -> Result<usize, Error> {
        let conn = self.conn_for(h, id, true)?;
        let mut s = conn.send_stream(sid(id));
        let n = if data.is_empty() {
            0
        } else {
            match s.write(data) {
                Ok(n) => n,
                Err(qp::WriteError::Blocked) => 0,
                Err(qp::WriteError::Stopped(c)) => return Err(Error::Stopped(c.into_inner())),
                Err(qp::WriteError::ClosedStream) => return Err(Error::UnknownStream),
            }
        };
        if fin && n == data.len() {
            finish(&mut s)?;
        }
        Ok(n)
    }

    fn finish(&mut self, h: ConnectionHandle, id: StreamId) -> Result<(), Error> {
        let conn = self.conn_for(h, id, true)?;
        finish(&mut conn.send_stream(sid(id)))
    }

    fn read(&mut self, h: ConnectionHandle, id: StreamId, buf: &mut [u8]) -> Result<Read, Error> {
        Ok(match self.read_chunk(h, id, buf.len())? {
            Chunk::Data(bytes) => {
                buf[..bytes.len()].copy_from_slice(&bytes);
                Read::Data(bytes.len())
            }
            Chunk::Fin => Read::Fin,
            Chunk::Blocked => Read::Blocked,
        })
    }

    fn read_chunk(
        &mut self,
        h: ConnectionHandle,
        id: StreamId,
        max: usize,
    ) -> Result<Chunk, Error> {
        let conn = self.conn_for(h, id, false)?;
        let mut rs = conn.recv_stream(sid(id));
        let mut chunks = rs.read(true).map_err(|_| Error::UnknownStream)?;
        let r = match chunks.next(max) {
            // The bytes of the STREAM frame as received: no copy.
            Ok(Some(chunk)) => Ok(Chunk::Data(chunk.bytes)),
            Ok(None) => Ok(Chunk::Fin),
            Err(qp::ReadError::Blocked) => Ok(Chunk::Blocked),
            Err(qp::ReadError::Reset(c)) => Err(Error::Reset(c.into_inner())),
        };
        let _ = chunks.finalize();
        r
    }

    fn reset(&mut self, h: ConnectionHandle, id: StreamId, code: u64) -> Result<(), Error> {
        let code = varint(code)?;
        self.conn_for(h, id, true)?
            .send_stream(sid(id))
            .reset(code)
            .map_err(|_| Error::UnknownStream)
    }

    fn stop(&mut self, h: ConnectionHandle, id: StreamId, code: u64) -> Result<(), Error> {
        let code = varint(code)?;
        self.conn_for(h, id, false)?
            .recv_stream(sid(id))
            .stop(code)
            .map_err(|_| Error::UnknownStream)
    }

    fn send_datagram(&mut self, h: ConnectionHandle, data: Bytes) -> Result<(), Error> {
        use qp::SendDatagramError as E;
        self.conn(h)?
            .datagrams()
            .send(data, true)
            .map_err(|e| match e {
                E::UnsupportedByPeer | E::Disabled => Error::DatagramsUnsupported,
                E::TooLarge => Error::DatagramTooLarge,
                E::Blocked(_) => Error::Other("datagram send blocked".into()),
            })
    }

    fn recv_datagram(&mut self, h: ConnectionHandle) -> Option<Bytes> {
        self.conn(h).ok()?.datagrams().recv()
    }

    fn max_datagram_size(&mut self, h: ConnectionHandle) -> Option<usize> {
        self.conn(h).ok()?.datagrams().max_size()
    }

    fn stats(&self, h: ConnectionHandle) -> Option<ConnectionStats> {
        let c = self.conns.get(&h.0)?;
        let s = c.conn.stats();
        Some(ConnectionStats {
            rtt: c.conn.rtt(),
            min_rtt: Some(s.path.min_rtt).filter(|d| !d.is_zero()),
            cwnd: s.path.cwnd,
            sent_packets: s.path.sent_packets,
            recv_packets: s.udp_rx.datagrams,
            lost_packets: s.path.lost_packets,
            sent_bytes: s.udp_tx.bytes,
            recv_bytes: s.udp_rx.bytes,
            lost_bytes: s.path.lost_bytes,
            retransmitted_bytes: None,
            estimated_send_rate: rate(s.path.cwnd, c.conn.rtt()),
        })
    }

    fn close(&mut self, now: Instant, h: ConnectionHandle, code: u64, reason: &[u8]) {
        if let Some(c) = self.conns.get_mut(&h.0) {
            let code = qp::VarInt::from_u64(code).unwrap_or(qp::VarInt::MAX);
            c.conn.close(now, code, Bytes::copy_from_slice(reason));
            c.closed = true;
            self.events.push_back((
                h,
                Event::Closed(CloseReason::Application {
                    remote: false,
                    code: code.into_inner(),
                    reason: Bytes::copy_from_slice(reason),
                }),
            ));
        }
    }
}

fn finish(s: &mut qp::SendStream<'_>) -> Result<(), Error> {
    match s.finish() {
        Ok(()) => Ok(()),
        Err(qp::FinishError::Stopped(c)) => Err(Error::Stopped(c.into_inner())),
        Err(qp::FinishError::ClosedStream) => Err(Error::UnknownStream),
    }
}

/// Accepts any certificate, but still checks the handshake signatures so the
/// handshake itself completes as TLS 1.3 requires. For
/// [`ClientConfig::skip_verify`].
#[derive(Debug)]
struct SkipVerify(Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for SkipVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls_pki_types::CertificateDer<'_>,
        _intermediates: &[rustls_pki_types::CertificateDer<'_>],
        _server_name: &rustls_pki_types::ServerName<'_>,
        _ocsp: &[u8],
        _now: rustls_pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls_pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls_pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}
