//! WebTransport sessions over every backend pair, in memory.

mod common;

use common::{backend_pairs, pair};
use moqqy::quic::loopback::Loopback;
use moqqy::quic::{Backend, Dir, Event, Read, StreamId};
use moqqy::wt::h3::ConnectRequest;
use moqqy::wt::{WtConnection, WtError, WtEvent};

const H3: &[u8] = b"h3";

struct Wt {
    lo: Loopback,
    c: WtConnection,
    s: Option<WtConnection>,
    cev: Vec<WtEvent>,
    sev: Vec<WtEvent>,
}

impl Wt {
    fn new(cb: Backend, sb: Backend, path: &str, protocols: &[&str]) -> Wt {
        eprintln!("pair {cb:?}->{sb:?}");
        let (lo, ch) = pair(cb, sb, &[H3], &[H3]);
        let url = url::Url::parse(&format!("https://localhost{path}")).unwrap();
        let req =
            ConnectRequest::new(&url, protocols.iter().map(|s| s.to_string()).collect()).unwrap();
        Wt {
            lo,
            c: WtConnection::client(ch, req),
            s: None,
            cev: Vec::new(),
            sev: Vec::new(),
        }
    }

    /// Passes QUIC events to both sessions and collects their events.
    fn pump(&mut self) {
        while let Some((h, e)) = self.lo.a.poll_event() {
            self.c.handle(&mut self.lo.a, self.lo.now, h, &e);
        }
        while let Some((h, e)) = self.lo.b.poll_event() {
            if matches!(e, Event::Accepted { .. }) {
                self.s = Some(WtConnection::server(h));
            }
            if let Some(s) = &mut self.s {
                s.handle(&mut self.lo.b, self.lo.now, h, &e);
            }
        }
        while let Some(e) = self.c.poll_event() {
            self.cev.push(e);
        }
        if let Some(s) = &mut self.s {
            while let Some(e) = s.poll_event() {
                self.sev.push(e);
            }
        }
    }

    fn run(&mut self, mut done: impl FnMut(&mut Wt) -> bool) {
        let started = std::time::Instant::now();
        loop {
            self.pump();
            if done(self) {
                return;
            }
            assert!(
                started.elapsed() < std::time::Duration::from_secs(8),
                "ran too long: client {:?} server {:?}",
                self.cev,
                self.sev
            );
            if !self.lo.step() {
                self.pump();
                assert!(
                    done(self),
                    "went idle: client {:?} server {:?}",
                    self.cev,
                    self.sev
                );
                return;
            }
        }
    }

    fn s(&mut self) -> &mut WtConnection {
        self.s.as_mut().unwrap()
    }

    /// Sets up a session that the server accepts with `moqt-18`.
    fn ready(cb: Backend, sb: Backend) -> Wt {
        let mut w = Wt::new(cb, sb, "/moq", &["moqt-18"]);
        w.run(|w| {
            w.sev
                .iter()
                .any(|e| matches!(e, WtEvent::SessionRequested(_)))
        });
        let Wt { lo, s, .. } = &mut w;
        s.as_mut()
            .unwrap()
            .accept(&mut lo.b, Some("moqt-18".into()))
            .unwrap();
        w.run(|w| has(&w.cev, |e| matches!(e, WtEvent::SessionReady { .. })));
        w
    }

    /// Reads all that is available on a stream; true at FIN.
    fn drain(&mut self, server: bool, id: StreamId, out: &mut Vec<u8>) -> Result<bool, WtError> {
        let mut buf = [0u8; 4096];
        loop {
            let r = if server {
                let Wt { lo, s, .. } = self;
                s.as_mut().unwrap().read(&mut lo.b, id, &mut buf)?
            } else {
                self.c.read(&mut self.lo.a, id, &mut buf)?
            };
            match r {
                Read::Data(n) => out.extend_from_slice(&buf[..n]),
                Read::Fin => return Ok(true),
                Read::Blocked => return Ok(false),
            }
        }
    }

    /// Splits the borrows: (client endpoint, client session, server endpoint, server session).
    fn parts(
        &mut self,
    ) -> (
        &mut moqqy::quic::Endpoint,
        &mut WtConnection,
        &mut moqqy::quic::Endpoint,
        &mut WtConnection,
    ) {
        let Wt { lo, c, s, .. } = self;
        (&mut lo.a, c, &mut lo.b, s.as_mut().unwrap())
    }
}

fn has(events: &[WtEvent], f: impl Fn(&WtEvent) -> bool) -> bool {
    events.iter().any(f)
}

fn opened(events: &[WtEvent]) -> Vec<StreamId> {
    events
        .iter()
        .filter_map(|e| match e {
            WtEvent::StreamOpened(id) => Some(*id),
            _ => None,
        })
        .collect()
}

#[test]
fn session_negotiates_a_subprotocol() {
    for (cb, sb) in backend_pairs() {
        let mut w = Wt::new(cb, sb, "/moq/abc?token=1", &["moqt-18", "moqt-16"]);
        w.run(|w| !w.sev.is_empty());
        let WtEvent::SessionRequested(req) = &w.sev[0] else {
            panic!("expected a request, got {:?}", w.sev);
        };
        assert_eq!(req.path, "/moq/abc?token=1");
        assert_eq!(req.authority, "localhost");
        assert_eq!(req.protocols, ["moqt-18", "moqt-16"]);
        assert!(w.s().peer_settings().unwrap().supports_webtransport());

        let (_, _, sep, s) = w.parts();
        s.accept(sep, Some("moqt-18".into())).unwrap();
        w.run(|w| has(&w.cev, |e| matches!(e, WtEvent::SessionReady { .. })));
        assert!(has(&w.cev, |e| *e
            == WtEvent::SessionReady {
                protocol: Some("moqt-18".into())
            }));
        assert!(has(&w.sev, |e| *e
            == WtEvent::SessionReady {
                protocol: Some("moqt-18".into())
            }));
        assert!(w.c.is_ready() && w.s().is_ready());
        assert_eq!(w.c.session_id(), Some(StreamId(0)));
        assert_eq!(w.s().session_id(), Some(StreamId(0)));
    }
}

#[test]
fn rejected_session() {
    for (cb, sb) in backend_pairs() {
        let mut w = Wt::new(cb, sb, "/nope", &[]);
        w.run(|w| !w.sev.is_empty());
        let (_, _, sep, s) = w.parts();
        s.reject(sep, 404).unwrap();
        w.run(|w| !w.cev.is_empty());
        assert_eq!(
            w.cev,
            [WtEvent::SessionRejected { status: 404 }],
            "{cb:?}->{sb:?}"
        );
        assert_eq!(
            w.c.open_stream(&mut w.lo.a, Dir::Bi),
            Err(WtError::SessionClosed)
        );
    }
}

#[test]
fn bidi_streams_from_both_sides() {
    let payload: Vec<u8> = (0..1024 * 1024u32).map(|i| (i % 253) as u8).collect();
    for (cb, sb) in backend_pairs() {
        let mut w = Wt::ready(cb, sb);
        let (cep, c, sep, s) = w.parts();
        let up = c.open_stream(cep, Dir::Bi).unwrap().unwrap();
        let down = s.open_stream(sep, Dir::Bi).unwrap().unwrap();
        assert!(!down.is_client_initiated());

        // Client sends 1 MiB up; the server sends a short message down.
        let (mut sent, mut down_sent) = (0, false);
        let (mut got_up, mut got_down) = (Vec::new(), Vec::new());
        let (mut up_fin, mut down_fin) = (false, false);
        w.run(|w| {
            let (cep, c, sep, s) = w.parts();
            if sent < payload.len() {
                sent += c.write(cep, up, &payload[sent..], true).unwrap();
            }
            if !down_sent {
                down_sent = s.write(sep, down, b"hello from the server", true).unwrap() > 0;
            }
            if !up_fin && opened(&w.sev).contains(&up) {
                up_fin = w.drain(true, up, &mut got_up).unwrap();
            }
            if !down_fin && opened(&w.cev).contains(&down) {
                down_fin = w.drain(false, down, &mut got_down).unwrap();
            }
            up_fin && down_fin
        });
        assert!(got_up == payload, "{cb:?}->{sb:?}");
        assert_eq!(got_down, b"hello from the server");

        // Echo on the same bidi stream: the server answers on `up`.
        let mut echo = Vec::new();
        let mut written = false;
        w.run(|w| {
            let (_, _, sep, s) = w.parts();
            if !written {
                written = s.write(sep, up, b"echo", true).unwrap() == 4;
            }
            w.drain(false, up, &mut echo).unwrap()
        });
        assert_eq!(echo, b"echo");
    }
}

#[test]
fn uni_streams_from_both_sides() {
    for (cb, sb) in backend_pairs() {
        let mut w = Wt::ready(cb, sb);
        let (cep, c, sep, s) = w.parts();
        let up = c.open_stream(cep, Dir::Uni).unwrap().unwrap();
        c.write(cep, up, b"up", true).unwrap();
        let down = s.open_stream(sep, Dir::Uni).unwrap().unwrap();
        s.write(sep, down, b"down", true).unwrap();
        let (mut a, mut b) = (Vec::new(), Vec::new());
        let (mut af, mut bf) = (false, false);
        w.run(|w| {
            if !bf && opened(&w.sev).contains(&up) {
                bf = w.drain(true, up, &mut b).unwrap();
            }
            if !af && opened(&w.cev).contains(&down) {
                af = w.drain(false, down, &mut a).unwrap();
            }
            af && bf
        });
        assert_eq!(
            (a.as_slice(), b.as_slice()),
            (&b"down"[..], &b"up"[..]),
            "{cb:?}->{sb:?}"
        );
        // The HTTP/3 control streams are not reported as WebTransport streams.
        assert_eq!(opened(&w.sev), [up]);
        assert_eq!(opened(&w.cev), [down]);
    }
}

#[test]
fn an_empty_stream_with_only_fin_arrives() {
    for (cb, sb) in backend_pairs() {
        let mut w = Wt::ready(cb, sb);
        let (cep, c, _, _) = w.parts();
        let id = c.open_stream(cep, Dir::Uni).unwrap().unwrap();
        c.finish(cep, id).unwrap();
        let mut got = Vec::new();
        w.run(|w| opened(&w.sev).contains(&id) && w.drain(true, id, &mut got).unwrap());
        assert!(got.is_empty(), "{cb:?}->{sb:?}");
    }
}

#[test]
fn datagrams_both_ways() {
    for (cb, sb) in backend_pairs() {
        let mut w = Wt::ready(cb, sb);
        let (cep, c, sep, s) = w.parts();
        assert!(c.max_datagram_size(cep).unwrap() > 1000);
        c.send_datagram(cep, b"ping").unwrap();
        s.send_datagram(sep, b"pong").unwrap();
        let (mut at_s, mut at_c) = (None, None);
        w.run(|w| {
            let (cep, c, sep, s) = w.parts();
            if at_s.is_none() {
                at_s = s.recv_datagram(sep);
            }
            if at_c.is_none() {
                at_c = c.recv_datagram(cep);
            }
            at_s.is_some() && at_c.is_some()
        });
        assert_eq!(at_s.as_deref(), Some(&b"ping"[..]), "{cb:?}->{sb:?}");
        assert_eq!(at_c.as_deref(), Some(&b"pong"[..]));
        assert!(has(&w.sev, |e| *e == WtEvent::DatagramReceived));
    }
}

#[test]
fn reset_and_stop_carry_webtransport_codes() {
    for (cb, sb) in backend_pairs() {
        let mut w = Wt::ready(cb, sb);
        let (cep, c, _, _) = w.parts();
        let a = c.open_stream(cep, Dir::Uni).unwrap().unwrap();
        c.write(cep, a, b"x", false).unwrap();
        let b = c.open_stream(cep, Dir::Bi).unwrap().unwrap();
        c.write(cep, b, b"y", false).unwrap();
        w.run(|w| opened(&w.sev).len() == 2);

        let (cep, c, sep, s) = w.parts();
        c.reset(cep, a, 42).unwrap();
        s.stop(sep, b, 7).unwrap();
        let mut reset = None;
        w.run(|w| {
            if reset.is_none() {
                let mut sink = Vec::new();
                if let Err(e) = w.drain(true, a, &mut sink) {
                    reset = Some(e);
                }
            }
            reset.is_some() && has(&w.cev, |e| matches!(e, WtEvent::StreamStopped { .. }))
        });
        assert_eq!(reset, Some(WtError::Reset(Some(42))), "{cb:?}->{sb:?}");
        assert!(has(&w.cev, |e| *e
            == WtEvent::StreamStopped {
                id: b,
                code: Some(7)
            }));
    }
}

#[test]
fn close_capsule_ends_the_session() {
    for (cb, sb) in backend_pairs() {
        let mut w = Wt::ready(cb, sb);
        let (cep, c, _, _) = w.parts();
        c.close(cep, 9, "done").unwrap();
        w.run(|w| has(&w.sev, |e| matches!(e, WtEvent::SessionClosed { .. })));
        assert!(
            has(&w.sev, |e| *e
                == WtEvent::SessionClosed {
                    code: 9,
                    reason: "done".into()
                }),
            "{cb:?}->{sb:?}: {:?}",
            w.sev
        );
        let (_, _, sep, s) = w.parts();
        assert_eq!(s.open_stream(sep, Dir::Bi), Err(WtError::SessionClosed));
    }
}

#[test]
fn server_without_webtransport_settings_is_refused() {
    // A plain HTTP/3 peer: here, a client whose CONNECT never comes because
    // the server is not a WebTransport session at all. The client sees the
    // connection close with SETTINGS_ERROR when the peer's SETTINGS lack
    // WebTransport; simulate by never creating the server session and
    // writing bare SETTINGS from the server.
    use moqqy::wt::{h3, varint};
    for (cb, sb) in backend_pairs() {
        let (mut lo, ch) = pair(cb, sb, &[H3], &[H3]);
        let url = url::Url::parse("https://localhost/").unwrap();
        let mut c = WtConnection::client(ch, ConnectRequest::new(&url, vec![]).unwrap());
        let mut cev = Vec::new();
        let mut sh = None;
        let mut wrote = false;
        let started = std::time::Instant::now();
        while started.elapsed() < std::time::Duration::from_secs(8) {
            while let Some((h, e)) = lo.a.poll_event() {
                c.handle(&mut lo.a, lo.now, h, &e);
            }
            while let Some(e) = c.poll_event() {
                cev.push(e);
            }
            while let Some((h, e)) = lo.b.poll_event() {
                if e == Event::Connected {
                    sh = Some(h);
                }
            }
            if let (Some(h), false) = (sh, wrote) {
                let id = lo.b.open_stream(h, Dir::Uni).unwrap().unwrap();
                let mut out = Vec::new();
                varint::encode(h3::stream_type::CONTROL, &mut out);
                h3::write_frame(&mut out, h3::frame::SETTINGS, &[]);
                lo.b.write(h, id, &out, false).unwrap();
                wrote = true;
            }
            if has(&cev, |e| matches!(e, WtEvent::ConnectionClosed(_))) || !lo.step() {
                break;
            }
        }
        assert!(
            has(&cev, |e| matches!(e, WtEvent::ConnectionClosed(_))),
            "{cb:?}->{sb:?}: {cev:?}"
        );
        assert!(!c.is_ready());
    }
}

#[test]
fn reserved_frames_ahead_of_the_headers_are_ignored() {
    // Browsers and some servers send a frame of a reserved type before the
    // CONNECT request or its response (RFC 9114, section 7.2.8). Both
    // sides must skip it, not end the session.
    for (cb, sb) in backend_pairs() {
        let mut w = Wt::new(cb, sb, "/moq", &["moqt-18"]);
        w.c.send_reserved_frames(true);
        w.run(|w| {
            w.sev
                .iter()
                .any(|e| matches!(e, WtEvent::SessionRequested(_)))
        });
        let Wt { lo, s, .. } = &mut w;
        let s = s.as_mut().unwrap();
        s.send_reserved_frames(true);
        s.accept(&mut lo.b, Some("moqt-18".into())).unwrap();
        w.run(|w| has(&w.cev, |e| matches!(e, WtEvent::SessionReady { .. })));
        assert!(w.c.is_ready(), "{cb:?}->{sb:?}: {:?}", w.cev);
        assert!(
            !has(&w.cev, |e| matches!(e, WtEvent::ConnectionClosed(_))),
            "{cb:?}->{sb:?}: {:?}",
            w.cev
        );
    }
}
