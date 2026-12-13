//! End to end through a live MoQT draft-18 relay, such as Cloudflare's.
//!
//! Set `MOQQY_RELAY_URL` to the relay's WebTransport URL, for example
//! `https://draft-18.cloudflare.mediaoverquic.com/<token>`. Without it these
//! tests print a note and pass, so `cargo test` works offline. CI sets it
//! from a repository secret.
//!
//! Each test connects a publisher and a subscriber through the relay, on
//! every backend pair, and checks that objects published on one arrive on
//! the other.

use moqqy::coding::{Kvps, TrackNamespace};
use moqqy::data::SubgroupHeader;
use moqqy::io::{Client, ClientOptions};
use moqqy::message::{ParamsExt, SubscriptionFilter};
use moqqy::quic::{Backend, StreamId};
use moqqy::session::SessionEvent;
use std::time::{Duration, Instant};

fn relay_url() -> Option<String> {
    let url = std::env::var("MOQQY_RELAY_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        eprintln!("MOQQY_RELAY_URL is not set; skipping the live relay test");
    }
    url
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
fn pub_sub(url: &str, pb: Backend, sb: Backend) {
    eprintln!(
        "publisher {} subscriber {} via {}",
        pb.name(),
        sb.name(),
        url.split('/').take(3).collect::<Vec<_>>().join("/")
    );
    let ns = TrackNamespace::from_path(&format!("moqqy-e2e/{:016x}", rand::random::<u64>()));
    let mut p = connect(url, pb, "pub");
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

    let mut c = connect(url, sb, "sub");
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

#[test]
fn relay_over_webtransport() {
    let Some(url) = relay_url() else { return };
    for (pb, sb) in pairs() {
        pub_sub(&url, pb, sb);
    }
}

#[test]
fn relay_over_raw_quic() {
    let Some(url) = relay_url() else { return };
    let url = url.replacen("https://", "moqt://", 1);
    for (pb, sb) in pairs() {
        pub_sub(&url, pb, sb);
    }
}
