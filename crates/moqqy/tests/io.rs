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
                skip_verify: false,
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

/// Runs an `io::Server` until two sessions have come and gone. Each
/// subscriber to `clock/now` gets three objects naming its transport.
/// WebTransport requests for `/private` are refused with 403.
fn run_server(mut server: moqqy::io::Server) -> Vec<String> {
    let mut log = Vec::new();
    let mut closed = 0;
    let started = Instant::now();
    while closed < 3 {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "server log: {log:?}"
        );
        let Some((id, event)) = server.poll(Duration::from_millis(100)).unwrap() else {
            continue;
        };
        let wt = server.is_webtransport(id);
        match event {
            SessionEvent::Requested { path, .. } => {
                let (s, ep) = server.session(id).unwrap();
                if path.starts_with("/private") {
                    s.reject(ep, 403).unwrap();
                    log.push("rejected".into());
                } else {
                    s.accept(ep).unwrap();
                }
            }
            SessionEvent::Ready { .. } => {
                assert!(server.remote_address(id).is_some());
                log.push(format!("ready webtransport={}", wt.unwrap()));
            }
            SessionEvent::SubscribeRequested {
                request_id, name, ..
            } => {
                assert_eq!(name, b"now");
                let label = if wt.unwrap() { "wt" } else { "quic" };
                let (s, ep) = server.session(id).unwrap();
                s.accept_subscribe(ep, request_id, 7, None, Kvps::new())
                    .unwrap();
                let st = s
                    .open_subgroup(ep, &SubgroupHeader::new(7, 0, 0, 0))
                    .unwrap();
                for i in 0..3u64 {
                    s.write_object(ep, st, i, &Kvps::new(), format!("{label} {i}").as_bytes())
                        .unwrap();
                }
                s.close_subgroup(ep, st).unwrap();
            }
            SessionEvent::Closed { .. } => {
                closed += 1;
                assert!(
                    server.session(id).is_none(),
                    "a closed session stays listed"
                );
            }
            _ => {}
        }
    }
    assert_eq!(server.sessions().count(), 0);
    server.shutdown(0, "bye").unwrap();
    log
}

fn read_three(c: &mut Client, rid: u64) -> Vec<String> {
    let mut got = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while got.len() < 3 {
        assert!(Instant::now() < deadline, "objects so far: {got:?}");
        if let Some(SessionEvent::Object(o)) = c.poll(Duration::from_millis(100)).unwrap() {
            assert_eq!(o.request_id, Some(rid));
            got.push(String::from_utf8(o.payload.to_vec()).unwrap());
        }
    }
    got
}

#[test]
fn server_takes_raw_quic_and_webtransport_on_one_port() {
    use moqqy::io::{IoError, Server, ServerOptions};
    for (cb, sb) in backend_pairs() {
        eprintln!("pair {cb:?}->{sb:?}");
        let pki = pki();
        let mut options = ServerOptions::new(pki.chain, pki.key);
        options.backend = Some(sb);
        let server = Server::bind("127.0.0.1:0".parse().unwrap(), options).unwrap();
        let port = server.local_addr().unwrap().port();
        let handle = std::thread::spawn(move || run_server(server));

        let client_options = || ClientOptions {
            backend: Some(cb),
            extra_roots: vec![pki.ca.clone()],
            skip_verify: false,
            implementation: None,
            remote: None,
        };
        let mut quic = Client::connect(
            &format!("moqt://localhost:{port}/clock"),
            client_options(),
            Duration::from_secs(5),
        )
        .unwrap();
        let mut wt = Client::connect(
            &format!("https://localhost:{port}/clock"),
            client_options(),
            Duration::from_secs(5),
        )
        .unwrap();
        // Both sessions are open at once on the same socket.
        let mut rids = Vec::new();
        for c in [&mut quic, &mut wt] {
            let (s, ep) = c.session();
            let mut params = Kvps::new();
            params.set_subscription_filter(SubscriptionFilter::LargestObject);
            rids.push(
                s.subscribe(ep, TrackNamespace::from_path("clock"), "now", params)
                    .unwrap(),
            );
        }
        assert_eq!(
            read_three(&mut quic, rids[0]),
            ["quic 0", "quic 1", "quic 2"]
        );
        assert_eq!(read_three(&mut wt, rids[1]), ["wt 0", "wt 1", "wt 2"]);

        // What a stats view reads: the transport, the server's software,
        // the CONNECT response and the connection's counters.
        assert!(!quic.is_webtransport() && wt.is_webtransport());
        let server_software = format!("moqqy/{}", env!("CARGO_PKG_VERSION"));
        assert_eq!(quic.peer_implementation(), Some(server_software.clone()));
        assert_eq!(wt.peer_implementation(), Some(server_software));
        assert!(quic.response_headers().is_empty());
        let headers = wt.response_headers();
        assert!(
            headers.iter().any(|(n, v)| n == ":status" && v == "200"),
            "{headers:?}"
        );
        assert!(
            headers
                .iter()
                .any(|(n, v)| n == "wt-protocol" && v.contains("moqt-18")),
            "{headers:?}"
        );
        for c in [&quic, &wt] {
            assert_eq!(c.remote_address().map(|a| a.port()), Some(port));
            let stats = c.stats().expect("stats");
            assert!(stats.recv_packets > 0 && stats.recv_bytes > 0, "{stats:?}");
            assert!(stats.sent_packets > 0 && !stats.rtt.is_zero(), "{stats:?}");
        }
        assert_eq!(wt.queued_bytes(), 0);

        match Client::connect(
            &format!("https://localhost:{port}/private"),
            client_options(),
            Duration::from_secs(5),
        ) {
            Err(IoError::Closed(reason)) => assert!(reason.contains("403"), "{reason}"),
            Err(e) => panic!("expected a refusal, got {e}"),
            Ok(_) => panic!("the private path was accepted"),
        }

        quic.close(0, "done").unwrap();
        wt.close(0, "done").unwrap();
        let log = handle.join().unwrap();
        assert!(
            log.contains(&"ready webtransport=false".to_string()),
            "{log:?}"
        );
        assert!(
            log.contains(&"ready webtransport=true".to_string()),
            "{log:?}"
        );
        assert!(log.contains(&"rejected".to_string()), "{log:?}");
    }
}
