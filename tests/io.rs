//! The blocking client over real UDP sockets on localhost, against a small
//! publisher server run on another thread.

mod common;

use common::{backend_pairs, pki};
use moqqy::coding::{Kvps, TrackNamespace};
use moqqy::data::SubgroupHeader;
use moqqy::io::{Client, ClientOptions};
use moqqy::message::{ParamsExt, SubscriptionFilter};
use moqqy::quic::{Backend, Endpoint, Event, ServerConfig};
use moqqy::session::{Session, SessionEvent, Transport, ALPN, H3_ALPN};
use std::net::UdpSocket;
use std::time::{Duration, Instant};

/// Serves one session: answers a SUBSCRIBE to `clock/now` with three objects.
fn serve(backend: Backend, webtransport: bool, sock: UdpSocket, config: ServerConfig) {
    let local = sock.local_addr().unwrap();
    let mut ep = Endpoint::server(backend, local, config).unwrap();
    let mut session: Option<Session> = None;
    let mut buf = vec![0u8; 65536];
    let mut out = Vec::new();
    let started = Instant::now();
    let mut sent = false;
    while started.elapsed() < Duration::from_secs(10) {
        let now = Instant::now();
        while let Some(t) = ep.poll_transmit(now, &mut out) {
            sock.send_to(&out[..t.len], t.destination).unwrap();
        }
        let wait = ep
            .poll_timeout()
            .map(|t| t.saturating_duration_since(now))
            .unwrap_or(Duration::from_millis(50))
            .clamp(Duration::from_millis(1), Duration::from_millis(50));
        sock.set_read_timeout(Some(wait)).unwrap();
        if let Ok((n, from)) = sock.recv_from(&mut buf) {
            ep.handle_datagram(Instant::now(), from, &buf[..n]);
        }
        let now = Instant::now();
        if ep.poll_timeout().is_some_and(|t| t <= now) {
            ep.handle_timeout(now);
        }
        while let Some((h, e)) = ep.poll_event() {
            if matches!(e, Event::Accepted { .. }) {
                let t = if webtransport {
                    Transport::webtransport_server(h)
                } else {
                    Transport::quic(h)
                };
                session = Some(Session::server(t));
            }
            if let Some(s) = &mut session {
                s.handle(&mut ep, now, h, &e);
            }
        }
        let Some(s) = &mut session else { continue };
        while let Some(e) = s.poll_event() {
            match e {
                SessionEvent::Requested { .. } => s.accept(&mut ep).unwrap(),
                SessionEvent::SubscribeRequested {
                    request_id, name, ..
                } => {
                    assert_eq!(name, b"now");
                    s.accept_subscribe(&mut ep, request_id, 1, None, Kvps::new())
                        .unwrap();
                    let st = s
                        .open_subgroup(&mut ep, &SubgroupHeader::new(1, 0, 0, 0))
                        .unwrap();
                    for i in 0..3u64 {
                        s.write_object(
                            &mut ep,
                            st,
                            i,
                            &Kvps::new(),
                            format!("tick {i}").as_bytes(),
                        )
                        .unwrap();
                    }
                    s.close_subgroup(&mut ep, st).unwrap();
                    sent = true;
                }
                SessionEvent::Closed { .. } => {
                    // Let the last packets out, then stop.
                    let now = Instant::now();
                    while let Some(t) = ep.poll_transmit(now, &mut out) {
                        let _ = sock.send_to(&out[..t.len], t.destination);
                    }
                    assert!(sent);
                    return;
                }
                _ => {}
            }
        }
    }
    panic!("server ran too long");
}

#[test]
fn client_subscribes_over_udp() {
    for (cb, sb) in backend_pairs() {
        for webtransport in [false, true] {
            eprintln!("pair {cb:?}->{sb:?} webtransport={webtransport}");
            let pki = pki();
            let alpn = if webtransport { H3_ALPN } else { ALPN };
            let config = ServerConfig::new(vec![alpn.to_vec()], pki.chain, pki.key);
            let sock = UdpSocket::bind("127.0.0.1:0").unwrap();
            let port = sock.local_addr().unwrap().port();
            let server = std::thread::spawn(move || serve(sb, webtransport, sock, config));

            let scheme = if webtransport { "https" } else { "moqt" };
            let url = format!("{scheme}://localhost:{port}/clock?token=x");
            let options = ClientOptions {
                backend: Some(cb),
                extra_roots: vec![pki.ca],
                implementation: None,
                remote: None,
            };
            let mut c = Client::connect(&url, options, Duration::from_secs(5)).unwrap();
            let (s, ep) = c.session();
            let mut params = Kvps::new();
            params.set_subscription_filter(SubscriptionFilter::LargestObject);
            let rid = s
                .subscribe(ep, TrackNamespace::from_path("clock"), "now", params)
                .unwrap();

            let mut got = Vec::new();
            let deadline = Instant::now() + Duration::from_secs(5);
            while got.len() < 3 {
                assert!(Instant::now() < deadline, "objects so far: {got:?}");
                if let Some(SessionEvent::Object(o)) = c.poll(Duration::from_millis(100)).unwrap() {
                    assert_eq!(o.request_id, Some(rid));
                    got.push(String::from_utf8(o.payload.to_vec()).unwrap());
                }
            }
            assert_eq!(got, ["tick 0", "tick 1", "tick 2"]);
            c.close(0, "done").unwrap();
            server.join().unwrap();
        }
    }
}
