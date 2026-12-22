//! End to end through a live MoQT draft-18 relay, such as Cloudflare's.
//!
//! Cloudflare's relay takes a connection token in the URL path:
//! `https://draft-18.cloudflare.mediaoverquic.com/<token>`. Each relay has a
//! publish-and-subscribe token and a subscribe-only token. Set
//! `MOQQY_RELAY_PUB_SUB_TOKEN` and `MOQQY_RELAY_SUB_TOKEN` (and optionally
//! `MOQQY_RELAY_BASE` for another relay) and these tests build both URLs.
//! `MOQQY_RELAY_URL` still works for a relay with one URL for both roles.
//! With none of them set the tests print a note and pass, so `cargo test`
//! works offline. CI sets the tokens from repository secrets.
//!
//! The tests never print a URL past its host, so tokens stay out of logs.
//!
//! Each pub/sub test connects a publisher (pub/sub token) and a subscriber
//! (subscribe-only token) through the relay, on every backend pair, and
//! checks that objects published on one arrive on the other. The refusal
//! tests check that the relay turns down a publish made with the
//! subscribe-only token.

use moqqy::coding::{Kvps, TrackNamespace};
use moqqy::data::SubgroupHeader;
use moqqy::io::{Client, ClientOptions, IoError};
use moqqy::message::{ParamsExt, SubscriptionFilter};
use moqqy::quic::{Backend, StreamId};
use moqqy::session::SessionEvent;
use std::time::{Duration, Instant};

const DEFAULT_BASE: &str = "https://draft-18.cloudflare.mediaoverquic.com";

/// The URLs the tests use: one for publishing, one for subscribing.
struct Relay {
    publish: String,
    subscribe: String,
    /// True when the subscribe URL carries a subscribe-only token.
    subscribe_only: bool,
}

fn env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn relay(raw_quic: bool) -> Option<Relay> {
    let base = env("MOQQY_RELAY_BASE").unwrap_or_else(|| DEFAULT_BASE.to_string());
    let base = base.trim_end_matches('/');
    let relay = match (
        env("MOQQY_RELAY_PUB_SUB_TOKEN"),
        env("MOQQY_RELAY_SUB_TOKEN"),
    ) {
        (Some(ps), sub) => Some(Relay {
            publish: format!("{base}/{ps}"),
            subscribe_only: sub.is_some(),
            subscribe: format!("{base}/{}", sub.unwrap_or(ps)),
        }),
        (None, _) => env("MOQQY_RELAY_URL").map(|u| Relay {
            publish: u.clone(),
            subscribe: u,
            subscribe_only: false,
        }),
    };
    let Some(mut relay) = relay else {
        eprintln!(
            "MOQQY_RELAY_PUB_SUB_TOKEN (or MOQQY_RELAY_URL) is not set; skipping the live relay test"
        );
        return None;
    };
    if raw_quic {
        relay.publish = relay.publish.replacen("https://", "moqt://", 1);
        relay.subscribe = relay.subscribe.replacen("https://", "moqt://", 1);
    }
    Some(relay)
}

/// The scheme and host of a URL, without the token in its path.
fn host_of(url: &str) -> String {
    url.split('/').take(3).collect::<Vec<_>>().join("/")
}

fn connect(url: &str, backend: Backend, role: &str) -> Client {
    let options = ClientOptions {
        backend: Some(backend),
        implementation: Some(format!("moqqy-e2e-{role}")),
        ..Default::default()
    };
    Client::connect(url, options, Duration::from_secs(15))
        .unwrap_or_else(|e| panic!("{role} on {} could not connect: {e}", backend.name()))
}

/// Publishes through the relay with `pb` and subscribes with `sb`.
fn pub_sub(relay: &Relay, pb: Backend, sb: Backend) {
    eprintln!(
        "publisher {} subscriber {} via {}",
        pb.name(),
        sb.name(),
        host_of(&relay.publish)
    );
    let ns = TrackNamespace::from_path(&format!("moqqy-e2e/{:016x}", rand::random::<u64>()));
    let mut p = connect(&relay.publish, pb, "pub");
    let (s, ep) = p.session();
    s.publish_namespace(ep, ns.clone(), Kvps::new()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(
            Instant::now() < deadline,
            "the relay did not answer PUBLISH_NAMESPACE"
        );
        match p.poll(Duration::from_millis(100)).unwrap() {
            Some(SessionEvent::RequestOk { .. }) => break,
            Some(SessionEvent::RequestError { code, reason, .. }) => {
                panic!("PUBLISH_NAMESPACE refused: {code:#x} {reason}")
            }
            _ => {}
        }
    }

    let mut c = connect(&relay.subscribe, sb, "sub");
    let (s, ep) = c.session();
    let mut params = Kvps::new();
    params.set_subscription_filter(SubscriptionFilter::NextGroupStart);
    let rid = s.subscribe(ep, ns, "track", params).unwrap();

    let mut stream: Option<(u64, StreamId)> = None;
    let mut alias = None;
    let mut next_object = 0u64;
    let mut last_send = Instant::now();
    let mut got: Vec<String> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while got.len() < 5 {
        assert!(
            Instant::now() < deadline,
            "only {} objects arrived: {got:?}",
            got.len()
        );
        // Publisher side.
        if let Some(e) = p.poll(Duration::from_millis(5)).unwrap() {
            let (s, ep) = p.session();
            match e {
                SessionEvent::SubscribeRequested {
                    request_id, name, ..
                } => {
                    assert_eq!(name, b"track");
                    s.accept_subscribe(ep, request_id, 1, None, Kvps::new())
                        .unwrap();
                    alias = Some(1);
                }
                SessionEvent::Closed { reason } => panic!("publisher closed: {reason}"),
                _ => {}
            }
        }
        if let Some(a) = alias {
            if last_send.elapsed() >= Duration::from_millis(100) {
                last_send = Instant::now();
                let (s, ep) = p.session();
                // A new group every 4 objects, each group on its own stream.
                let group = next_object / 4;
                if stream.is_some_and(|(g, _)| g != group) {
                    s.close_subgroup(ep, stream.take().unwrap().1).unwrap();
                }
                let st = match stream {
                    Some((_, st)) => st,
                    None => {
                        let st = s
                            .open_subgroup(ep, &SubgroupHeader::new(a, group, 0, 0))
                            .unwrap();
                        stream = Some((group, st));
                        st
                    }
                };
                s.write_object(
                    ep,
                    st,
                    next_object % 4,
                    &Kvps::new(),
                    format!("object {next_object}").as_bytes(),
                )
                .unwrap();
                next_object += 1;
                p.flush().unwrap();
            }
        }
        // Subscriber side.
        match c.poll(Duration::from_millis(5)).unwrap() {
            Some(SessionEvent::Object(o)) if o.request_id == Some(rid) && o.status.is_none() => {
                got.push(String::from_utf8(o.payload.to_vec()).unwrap());
            }
            Some(SessionEvent::RequestError { code, reason, .. }) => {
                panic!("SUBSCRIBE refused: {code:#x} {reason}")
            }
            Some(SessionEvent::Closed { reason }) => panic!("subscriber closed: {reason}"),
            _ => {}
        }
    }
    eprintln!("received {got:?}");
    // What a stats view of a call shows, from the live relay: who answered
    // (its SETUP and, over WebTransport, its CONNECT response, where a
    // Cloudflare data center names itself in cf-ray) and the path.
    for (role, client) in [("publisher", &p), ("subscriber", &c)] {
        let stats = client.stats().expect("stats");
        eprintln!(
            "{role}: relay software {:?}, response headers {:?}, rtt {:?}, sent {} packets, lost {}",
            client.peer_implementation(),
            client.response_headers(),
            stats.rtt,
            stats.sent_packets,
            stats.lost_packets,
        );
        assert!(
            stats.sent_packets > 0 && stats.recv_packets > 0,
            "{stats:?}"
        );
        assert!(!stats.rtt.is_zero(), "{stats:?}");
    }
    // In order, with no gaps once they start.
    let first: u64 = got[0].trim_start_matches("object ").parse().unwrap();
    for (i, g) in got.iter().enumerate() {
        assert_eq!(g, &format!("object {}", first + i as u64));
    }
    let _ = c.close(0, "done");
    let _ = p.close(0, "done");
}

fn pairs() -> Vec<(Backend, Backend)> {
    let mut v = Vec::new();
    for a in Backend::all() {
        for b in Backend::all() {
            v.push((a, b));
        }
    }
    v
}

/// Tries to publish a namespace with the subscribe-only token and checks
/// that the relay turns it down, by refusing the request, closing the
/// session or refusing the connection.
fn subscribe_token_cannot_publish(relay: &Relay, backend: Backend) {
    eprintln!(
        "publish with the subscribe-only token on {} via {}",
        backend.name(),
        host_of(&relay.subscribe)
    );
    let options = ClientOptions {
        backend: Some(backend),
        implementation: Some("moqqy-e2e-sub-only".into()),
        ..Default::default()
    };
    let mut c = match Client::connect(&relay.subscribe, options, Duration::from_secs(15)) {
        Ok(c) => c,
        Err(e) => panic!("the subscribe-only token could not connect: {e}"),
    };
    let ns = TrackNamespace::from_path(&format!("moqqy-e2e/{:016x}", rand::random::<u64>()));
    let (s, ep) = c.session();
    s.publish_namespace(ep, ns, Kvps::new()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(
            Instant::now() < deadline,
            "the relay neither accepted nor refused PUBLISH_NAMESPACE"
        );
        match c.poll(Duration::from_millis(100)) {
            Ok(Some(SessionEvent::RequestOk { .. })) => {
                panic!("the relay accepted a publish with the subscribe-only token")
            }
            Ok(Some(SessionEvent::RequestError { code, reason, .. })) => {
                eprintln!("refused as expected: {code:#x} {reason}");
                break;
            }
            Ok(Some(SessionEvent::Closed { reason })) => {
                eprintln!("session closed as expected: {reason}");
                return;
            }
            Ok(_) => {}
            Err(IoError::Closed(reason)) => {
                eprintln!("connection closed as expected: {reason}");
                return;
            }
            Err(e) => panic!("unexpected error: {e}"),
        }
    }
    let _ = c.close(0, "done");
}

fn pub_sub_all(raw_quic: bool) {
    let Some(relay) = relay(raw_quic) else { return };
    if !relay.subscribe_only {
        eprintln!("no subscribe-only token; the subscriber uses the pub/sub URL");
    }
    for (pb, sb) in pairs() {
        pub_sub(&relay, pb, sb);
    }
}

fn refusal_all(raw_quic: bool) {
    let Some(relay) = relay(raw_quic) else { return };
    if !relay.subscribe_only {
        eprintln!("MOQQY_RELAY_SUB_TOKEN is not set; skipping the refusal test");
        return;
    }
    for backend in Backend::all() {
        subscribe_token_cannot_publish(&relay, backend);
    }
}

#[test]
fn webtransport_pub_sub() {
    pub_sub_all(false);
}

#[test]
fn raw_quic_pub_sub() {
    pub_sub_all(true);
}

#[test]
fn webtransport_subscribe_token_cannot_publish() {
    refusal_all(false);
}

#[test]
fn raw_quic_subscribe_token_cannot_publish() {
    refusal_all(true);
}
