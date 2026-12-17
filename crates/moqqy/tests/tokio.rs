//! The tokio drivers (`moqqy::tokio`) over real UDP on localhost, on every
//! backend pair and both transports: a `Publisher` on a tokio `Server`,
//! a `Relay` on a tokio `Server`, and tokio clients that are cancelled
//! over and over without losing anything.
#![cfg(feature = "tokio")]

mod common;

use common::{backend_pairs, pki};
use moqqy::coding::{Kvps, TrackNamespace};
use moqqy::io::{ClientOptions, IoError, ServerOptions};
use moqqy::message::SubscriptionFilter;
use moqqy::pubsub::{Publisher, PublisherEvent, Subscriber, SubscriberEvent};
use moqqy::quic::Backend;
use moqqy::relay::{Relay, RelayEvent};
use moqqy::session::SessionEvent;
use moqqy::tokio::{Client, Server};
use rustls_pki_types::CertificateDer;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::time::timeout;

const N: usize = 200;

async fn bind(sb: Backend) -> (Server, CertificateDer<'static>) {
    let pki = pki();
    let mut options = ServerOptions::new(pki.chain, pki.key);
    options.backend = Some(sb);
    let server = Server::bind("127.0.0.1:0".parse().unwrap(), options)
        .await
        .unwrap();
    (server, pki.ca)
}

async fn connect(cb: Backend, port: u16, ca: &CertificateDer<'static>, wt: bool) -> Client {
    let scheme = if wt { "https" } else { "moqt" };
    Client::connect(
        &format!("{scheme}://localhost:{port}/"),
        ClientOptions {
            backend: Some(cb),
            extra_roots: vec![ca.clone()],
            ..Default::default()
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap()
}

fn subscribe(c: &mut Client, sub: &mut Subscriber, ns: &str, track: &str) -> u64 {
    let (s, ep) = c.session();
    sub.subscribe(
        s,
        ep,
        TrackNamespace::from_path(ns),
        track,
        SubscriptionFilter::LargestObject,
    )
    .unwrap()
}

/// Accepts a session that asks to be one.
fn accept(server: &mut Server, id: moqqy::io::SessionId, event: &SessionEvent) {
    if let SessionEvent::Requested { .. } = event {
        let (s, ep) = server.session(id).unwrap();
        s.accept(ep).unwrap();
    }
}

/// Takes `n` objects, dropping every `next_event` that is not done on its
/// first poll, so most calls are cancelled part-way: nothing may be lost or
/// reordered for it.
async fn take(c: &mut Client, sub: &mut Subscriber, n: usize) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut got = Vec::new();
    let mut cancelled = 0;
    while got.len() < n {
        assert!(Instant::now() < deadline, "only {} objects", got.len());
        // Poll `next_event` once and drop it if it is not done: the
        // harshest cancellation there is.
        let event = tokio::select! {
            biased;
            e = c.next_event() => e.unwrap(),
            () = std::future::ready(()) => {
                cancelled += 1;
                // Let the other side and the socket run.
                tokio::task::yield_now().await;
                continue;
            }
        };
        match sub.handle(c.id(), &event) {
            Some(SubscriberEvent::Object {
                group,
                object,
                payload,
                ..
            }) => got.push(format!(
                "{group}/{object} {}",
                String::from_utf8_lossy(&payload)
            )),
            Some(SubscriberEvent::Started { .. }) | None => {}
            Some(e) => panic!("unexpected {e:?}"),
        }
    }
    assert!(cancelled > 0, "the test never cancelled a call");
    got
}

/// Waits for a subscriber event, without cancelling.
async fn next_sub(c: &mut Client, sub: &mut Subscriber) -> SubscriberEvent {
    loop {
        let event = timeout(Duration::from_secs(5), c.next_event())
            .await
            .expect("no event")
            .unwrap();
        if let Some(e) = sub.handle(c.id(), &event) {
            return e;
        }
    }
}

fn expected(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("0/{i} tick {i}")).collect()
}

/// A tokio server with a `Publisher`: it writes `N` objects once told to,
/// and reports what the publisher saw.
async fn serve_clock(
    mut server: Server,
    mut go: mpsc::UnboundedReceiver<&'static str>,
    log: mpsc::UnboundedSender<PublisherEvent>,
) {
    let mut clock = Publisher::new(TrackNamespace::from_path("test/clock"));
    clock.add_track("tick", 0);
    loop {
        tokio::select! {
            e = server.next_event() => {
                let (id, event) = e.unwrap();
                match clock.handle(&mut server, id, &event) {
                    Some(e) => log.send(e).unwrap(),
                    None => accept(&mut server, id, &event),
                }
            }
            cmd = go.recv() => match cmd {
                Some("write") => {
                    for i in 0..N {
                        clock
                            .write(&mut server, b"tick", i == 0, Kvps::new(), format!("tick {i}"))
                            .unwrap();
                        server.flush().await.unwrap();
                    }
                }
                Some("end") => {
                    clock.end_track(&mut server, b"tick");
                    server.flush().await.unwrap();
                }
                _ => break,
            },
        }
    }
    server.shutdown(0, "done").await.unwrap();
}

#[tokio::test]
async fn publisher_on_a_tokio_server_reaches_tokio_clients() {
    for (cb, sb) in backend_pairs() {
        eprintln!("pair {cb:?}->{sb:?}");
        let (server, ca) = bind(sb).await;
        let port = server.local_addr().unwrap().port();
        let (go, go_rx) = mpsc::unbounded_channel();
        let (log_tx, mut log) = mpsc::unbounded_channel();
        let task = tokio::spawn(serve_clock(server, go_rx, log_tx));

        let mut a = connect(cb, port, &ca, false).await;
        let mut b = connect(cb, port, &ca, true).await;
        let (mut sa, mut sb_) = (Subscriber::new(), Subscriber::new());
        let ida = subscribe(&mut a, &mut sa, "test/clock", "tick");
        let idb = subscribe(&mut b, &mut sb_, "test/clock", "tick");
        a.flush().await.unwrap();
        b.flush().await.unwrap();
        for _ in 0..2 {
            let e = timeout(Duration::from_secs(5), log.recv()).await.unwrap();
            assert!(
                matches!(e, Some(PublisherEvent::Subscribed { .. })),
                "{e:?}"
            );
        }
        assert!(
            matches!(next_sub(&mut a, &mut sa).await, SubscriberEvent::Started { id, .. } if id == ida)
        );
        assert!(
            matches!(next_sub(&mut b, &mut sb_).await, SubscriberEvent::Started { id, .. } if id == idb)
        );

        // Both take every object in order while being cancelled all along.
        go.send("write").unwrap();
        let (ga, gb) = tokio::join!(take(&mut a, &mut sa, N), take(&mut b, &mut sb_, N));
        assert_eq!(ga, expected(N));
        assert_eq!(gb, expected(N));

        // One leaves; the other hears the track end.
        a.close(0, "bye").await.unwrap();
        go.send("end").unwrap();
        assert!(
            matches!(next_sub(&mut b, &mut sb_).await, SubscriberEvent::Ended { id, .. } if id == idb)
        );
        b.close(0, "bye").await.unwrap();
        drop(go);
        task.await.unwrap();
    }
}

/// Runs a relay on a tokio server until told to stop.
async fn run_relay(
    mut server: Server,
    mut stop: mpsc::UnboundedReceiver<()>,
    log: mpsc::UnboundedSender<RelayEvent>,
) {
    let mut relay = Relay::new();
    loop {
        tokio::select! {
            e = server.next_event() => {
                let (id, event) = e.unwrap();
                if !relay.handle(&mut server, id, &event) {
                    accept(&mut server, id, &event);
                }
                while let Some(e) = relay.poll_event() {
                    log.send(e).unwrap();
                }
            }
            _ = stop.recv() => break,
        }
    }
    server.shutdown(0, "done").await.unwrap();
}

/// A tokio client publishing `live/cam`, track `video`: it announces, then
/// writes `N` objects once the relay subscribes, then leaves when told.
async fn run_publisher(mut c: Client, mut stop: mpsc::UnboundedReceiver<()>) {
    let mut p = Publisher::new(TrackNamespace::from_path("live/cam"));
    p.add_track("video", 0);
    let (s, ep) = c.session();
    p.announce(s, ep).unwrap();
    loop {
        tokio::select! {
            e = c.next_event() => {
                let id = c.id();
                if let Some(PublisherEvent::Subscribed { .. }) = p.handle(&mut c, id, &e.unwrap()) {
                    for i in 0..N {
                        p.write(&mut c, b"video", i == 0, Kvps::new(), format!("tick {i}"))
                            .unwrap();
                        c.flush().await.unwrap();
                    }
                }
            }
            _ = stop.recv() => break,
        }
    }
    c.close(0, "bye").await.unwrap();
}

#[tokio::test]
async fn relay_on_a_tokio_server_forwards_between_tokio_clients() {
    for (cb, sb) in backend_pairs() {
        eprintln!("pair {cb:?}->{sb:?}");
        let (server, ca) = bind(sb).await;
        let port = server.local_addr().unwrap().port();
        let (stop_relay, stop_rx) = mpsc::unbounded_channel();
        let (log_tx, mut log) = mpsc::unbounded_channel();
        let relay = tokio::spawn(run_relay(server, stop_rx, log_tx));

        let publisher = connect(cb, port, &ca, true).await;
        let (stop_pub, stop_rx) = mpsc::unbounded_channel();
        let publisher = tokio::spawn(run_publisher(publisher, stop_rx));
        loop {
            let e = timeout(Duration::from_secs(5), log.recv()).await.unwrap();
            if let Some(RelayEvent::Announced { .. }) = e {
                break;
            }
        }

        let mut c = connect(cb, port, &ca, false).await;
        let mut sub = Subscriber::new();
        let id = subscribe(&mut c, &mut sub, "live/cam", "video");
        assert!(
            matches!(next_sub(&mut c, &mut sub).await, SubscriberEvent::Started { id: i, .. } if i == id)
        );
        assert_eq!(take(&mut c, &mut sub, N).await, expected(N));

        // When the publisher leaves, the subscriber hears the track end.
        stop_pub.send(()).unwrap();
        publisher.await.unwrap();
        assert!(
            matches!(next_sub(&mut c, &mut sub).await, SubscriberEvent::Ended { id: i, .. } if i == id)
        );
        c.close(0, "bye").await.unwrap();
        stop_relay.send(()).unwrap();
        relay.await.unwrap();
    }
}

#[tokio::test]
async fn connect_gives_up_after_the_timeout() {
    // A bound socket that never answers.
    let silent = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let port = silent.local_addr().unwrap().port();
    let started = Instant::now();
    let r = Client::connect(
        &format!("moqt://localhost:{port}/"),
        ClientOptions::default(),
        Duration::from_millis(300),
    )
    .await;
    assert!(matches!(r, Err(IoError::Timeout)), "{:?}", r.err());
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn server_rejects_options_with_no_transport() {
    let pki = pki();
    let mut options = ServerOptions::new(pki.chain, pki.key);
    options.raw_quic = false;
    options.webtransport = false;
    let r = Server::bind("127.0.0.1:0".parse().unwrap(), options).await;
    assert!(r.is_err());
}
