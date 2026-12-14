//! `relay::Relay` on an `io::Server`: a publisher and subscribers connect to
//! it over real UDP on localhost, on every backend pair and both transports.

mod common;

use common::{backend_pairs, pki};
use moqqy::coding::{Kvps, Location, TrackNamespace};
use moqqy::io::{Client, ClientOptions, Server, ServerOptions};
use moqqy::message::{request_error, SubscriptionFilter};
use moqqy::pubsub::{Publisher, PublisherEvent, Subscriber, SubscriberEvent};
use moqqy::quic::Backend;
use moqqy::relay::{Relay, RelayEvent};
use moqqy::session::SessionEvent;
use rustls_pki_types::CertificateDer;
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// Runs a relay until `stop` says so, reporting what it did.
fn run_relay(mut server: Server, stop: mpsc::Receiver<()>, log: mpsc::Sender<RelayEvent>) {
    let mut relay = Relay::new();
    let started = Instant::now();
    while stop.try_recv().is_err() {
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "relay ran too long"
        );
        if let Some((id, event)) = server.poll(Duration::from_millis(5)).unwrap() {
            if !relay.handle(&mut server, id, &event) {
                if let SessionEvent::Requested { .. } = event {
                    let (s, ep) = server.session(id).unwrap();
                    s.accept(ep).unwrap();
                }
            }
        }
        while let Some(e) = relay.poll_event() {
            log.send(e).unwrap();
        }
    }
    server.shutdown(0, "done").unwrap();
}

fn connect(cb: Backend, port: u16, ca: &CertificateDer<'static>, wt: bool) -> Client {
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
    .unwrap()
}

/// The publishing side: a client with a `Publisher` of `live/cam`, track `video`.
struct Pub {
    c: Client,
    p: Publisher,
    events: Vec<PublisherEvent>,
}

impl Pub {
    fn turn(&mut self) {
        let id = self.c.id();
        if let Some(e) = self.c.poll(Duration::from_millis(1)).unwrap() {
            if let Some(e) = self.p.handle(&mut self.c, id, &e) {
                self.events.push(e);
            }
        }
    }

    fn write(&mut self, new_group: bool, text: &'static str) {
        self.p
            .write(&mut self.c, b"video", new_group, Kvps::new(), text)
            .unwrap();
        self.c.flush().unwrap();
    }

    /// Keeps the publisher running until it has seen `n` events.
    fn wait_events(&mut self, n: usize) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.events.len() < n {
            assert!(
                Instant::now() < deadline,
                "publisher saw only {:?}",
                self.events
            );
            self.turn();
        }
    }
}

/// Waits for the next event about `sub`'s subscriptions, keeping the
/// publisher running meanwhile.
fn next(p: &mut Pub, c: &mut Client, sub: &mut Subscriber) -> SubscriberEvent {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        assert!(Instant::now() < deadline, "no subscriber event");
        p.turn();
        let id = c.id();
        if let Some(e) = c.poll(Duration::from_millis(2)).unwrap() {
            if let Some(e) = sub.handle(id, &e) {
                return e;
            }
        }
    }
}

fn texts(p: &mut Pub, c: &mut Client, sub: &mut Subscriber, n: usize) -> Vec<String> {
    (0..n)
        .map(|_| match next(p, c, sub) {
            SubscriberEvent::Object {
                group,
                object,
                payload,
                ..
            } => format!("{group}/{object} {}", String::from_utf8_lossy(&payload)),
            e => panic!("expected an object, got {e:?}"),
        })
        .collect()
}

fn subscribe(c: &mut Client, sub: &mut Subscriber, ns: &str) -> u64 {
    let (s, ep) = c.session();
    sub.subscribe(
        s,
        ep,
        TrackNamespace::from_path(ns),
        "video",
        SubscriptionFilter::LargestObject,
    )
    .unwrap()
}

#[test]
fn relay_fans_one_publisher_out_to_many_subscribers() {
    for (cb, sb) in backend_pairs() {
        eprintln!("pair {cb:?}->{sb:?}");
        let pki = pki();
        let mut options = ServerOptions::new(pki.chain, pki.key);
        options.backend = Some(sb);
        let server = Server::bind("127.0.0.1:0".parse().unwrap(), options).unwrap();
        let port = server.local_addr().unwrap().port();
        let (stop_tx, stop_rx) = mpsc::channel();
        let (log_tx, log) = mpsc::channel();
        let relay = std::thread::spawn(move || run_relay(server, stop_rx, log_tx));
        let logged = |want: &dyn Fn(&RelayEvent) -> bool| loop {
            let e = log.recv_timeout(Duration::from_secs(5)).unwrap();
            if want(&e) {
                return e;
            }
        };

        // The publisher announces over WebTransport.
        let mut p = Pub {
            c: connect(cb, port, &pki.ca, true),
            p: Publisher::new(TrackNamespace::from_path("live/cam")),
            events: Vec::new(),
        };
        p.p.add_track("video", 0);
        let (s, ep) = p.c.session();
        p.p.announce(s, ep).unwrap();
        p.wait_events(1);
        assert!(matches!(p.events[0], PublisherEvent::Announced { .. }));
        logged(&|e| matches!(e, RelayEvent::Announced { .. }));
        p.write(true, "key0");

        // A raw QUIC subscriber: the relay subscribes upstream for it, and
        // the publisher replays the group in progress.
        let mut a = connect(cb, port, &pki.ca, false);
        let mut sa = Subscriber::new();
        let ida = subscribe(&mut a, &mut sa, "live/cam");
        assert!(
            matches!(next(&mut p, &mut a, &mut sa), SubscriberEvent::Started { id, .. } if id == ida)
        );
        assert_eq!(texts(&mut p, &mut a, &mut sa, 1), ["0/0 key0"]);
        p.write(false, "delta1");
        // An empty object is forwarded like any other.
        p.write(false, "");
        assert_eq!(texts(&mut p, &mut a, &mut sa, 2), ["0/1 delta1", "0/2 "]);

        // A WebTransport subscriber joins the same track: no second upstream
        // subscription, and it starts from the group's first object, which
        // the relay kept.
        let mut b = connect(cb, port, &pki.ca, true);
        let mut sb_ = Subscriber::new();
        let idb = subscribe(&mut b, &mut sb_, "live/cam");
        assert!(
            matches!(next(&mut p, &mut b, &mut sb_), SubscriberEvent::Started { id, .. } if id == idb)
        );
        assert_eq!(
            texts(&mut p, &mut b, &mut sb_, 3),
            ["0/0 key0", "0/1 delta1", "0/2 "]
        );
        assert_eq!(p.p.subscribers(b"video"), 1, "one upstream subscription");

        // Both get what comes next, across a new group. Each group has its
        // own stream, so the two may arrive in either order.
        p.write(false, "delta2");
        p.write(true, "key3");
        let want = ["0/3 delta2", "1/0 key3"];
        let mut got = texts(&mut p, &mut a, &mut sa, 2);
        got.sort();
        assert_eq!(got, want);
        let mut got = texts(&mut p, &mut b, &mut sb_, 2);
        got.sort();
        assert_eq!(got, want);

        // A namespace nobody announced is refused.
        let idx = subscribe(&mut b, &mut sb_, "live/other");
        match next(&mut p, &mut b, &mut sb_) {
            SubscriberEvent::Refused { id, code, .. } => {
                assert_eq!((id, code), (idx, request_error::DOES_NOT_EXIST))
            }
            e => panic!("expected a refusal, got {e:?}"),
        }

        // When the last subscriber leaves, the relay unsubscribes upstream.
        let before = p.events.len();
        a.close(0, "bye").unwrap();
        let (s, ep) = b.session();
        sb_.unsubscribe(s, ep, idb).unwrap();
        b.flush().unwrap();
        logged(&|e| matches!(e, RelayEvent::TrackClosed { .. }));
        p.wait_events(before + 1);
        assert!(p.events[before..]
            .iter()
            .any(|e| matches!(e, PublisherEvent::Unsubscribed { .. })));
        assert_eq!(p.p.subscribers(b"video"), 0);

        // Subscribing again opens the track again; when the publisher
        // leaves, the subscriber hears the track has ended.
        let idc = subscribe(&mut b, &mut sb_, "live/cam");
        assert!(
            matches!(next(&mut p, &mut b, &mut sb_), SubscriberEvent::Started { id, .. } if id == idc)
        );
        assert_eq!(texts(&mut p, &mut b, &mut sb_, 1), ["1/0 key3"]);
        p.c.close(0, "bye").unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            assert!(Instant::now() < deadline, "no end of track");
            let id = b.id();
            if let Some(e) = b.poll(Duration::from_millis(20)).unwrap() {
                if let Some(e) = sb_.handle(id, &e) {
                    assert!(
                        matches!(e, SubscriberEvent::Ended { id, .. } if id == idc),
                        "{e:?}"
                    );
                    break;
                }
            }
        }
        logged(&|e| matches!(e, RelayEvent::Withdrawn { .. }));

        b.close(0, "bye").unwrap();
        stop_tx.send(()).unwrap();
        relay.join().unwrap();
    }
}

/// A relay on its own thread, with what it logs.
struct Running {
    port: u16,
    ca: CertificateDer<'static>,
    stop: mpsc::Sender<()>,
    log: mpsc::Receiver<RelayEvent>,
    thread: std::thread::JoinHandle<()>,
}

impl Running {
    fn start(sb: Backend) -> Running {
        let pki = pki();
        let mut options = ServerOptions::new(pki.chain, pki.key);
        options.backend = Some(sb);
        let server = Server::bind("127.0.0.1:0".parse().unwrap(), options).unwrap();
        let port = server.local_addr().unwrap().port();
        let (stop, stop_rx) = mpsc::channel();
        let (log_tx, log) = mpsc::channel();
        let thread = std::thread::spawn(move || run_relay(server, stop_rx, log_tx));
        Running {
            port,
            ca: pki.ca,
            stop,
            log,
            thread,
        }
    }

    /// Waits for the relay to log an event that `want` matches.
    fn logged(&self, want: impl Fn(&RelayEvent) -> bool) -> RelayEvent {
        loop {
            let e = self.log.recv_timeout(Duration::from_secs(5)).unwrap();
            if want(&e) {
                return e;
            }
        }
    }

    /// A publisher of `live/cam` that has announced it.
    fn publisher(&self, cb: Backend) -> Pub {
        let mut p = Pub {
            c: connect(cb, self.port, &self.ca, false),
            p: Publisher::new(TrackNamespace::from_path("live/cam")),
            events: Vec::new(),
        };
        p.p.add_track("video", 0);
        let (s, ep) = p.c.session();
        p.p.announce(s, ep).unwrap();
        p.wait_events(1);
        assert!(matches!(p.events[0], PublisherEvent::Announced { .. }));
        self.logged(|e| matches!(e, RelayEvent::Announced { .. }));
        p
    }

    fn stop(self) {
        self.stop.send(()).unwrap();
        self.thread.join().unwrap();
    }
}

#[test]
fn namespace_falls_back_to_the_older_announcer() {
    for (cb, sb) in backend_pairs() {
        eprintln!("pair {cb:?}->{sb:?}");
        let relay = Running::start(sb);
        let mut a = relay.publisher(cb);
        let b = relay.publisher(cb);

        // The newer announcer leaves. The older one never withdrew, so the
        // namespace stays routable, now to it.
        b.c.close(0, "bye").unwrap();
        relay.logged(|e| matches!(e, RelayEvent::Withdrawn { .. }));

        a.write(true, "from a");
        let mut c = connect(cb, relay.port, &relay.ca, true);
        let mut sc = Subscriber::new();
        let id = subscribe(&mut c, &mut sc, "live/cam");
        match next(&mut a, &mut c, &mut sc) {
            SubscriberEvent::Started { id: got, .. } => assert_eq!(got, id),
            e => panic!("expected the subscription to start, got {e:?}"),
        }
        assert_eq!(texts(&mut a, &mut c, &mut sc, 1), ["0/0 from a"]);

        c.close(0, "bye").unwrap();
        a.c.close(0, "bye").unwrap();
        relay.stop();
    }
}

#[test]
fn relay_lets_go_of_a_track_when_the_last_range_ends() {
    for (cb, sb) in backend_pairs() {
        eprintln!("pair {cb:?}->{sb:?}");
        let relay = Running::start(sb);
        let mut p = relay.publisher(cb);
        p.write(true, "g0");

        // The only subscriber wants group 0 and no more.
        let mut c = connect(cb, relay.port, &relay.ca, false);
        let mut sc = Subscriber::new();
        let (s, ep) = c.session();
        let id = sc
            .subscribe(
                s,
                ep,
                TrackNamespace::from_path("live/cam"),
                "video",
                SubscriptionFilter::AbsoluteRange {
                    start: Location::new(0, 0),
                    end_group: 0,
                },
            )
            .unwrap();
        match next(&mut p, &mut c, &mut sc) {
            SubscriberEvent::Started { id: got, .. } => assert_eq!(got, id),
            e => panic!("expected the subscription to start, got {e:?}"),
        }
        assert_eq!(texts(&mut p, &mut c, &mut sc, 1), ["0/0 g0"]);
        let subscribed = p.events.len();

        // Group 1 is past its range: the subscription ends, and with no
        // subscriber left the relay unsubscribes from the publisher.
        p.write(true, "g1");
        match next(&mut p, &mut c, &mut sc) {
            SubscriberEvent::Ended { id: got, .. } => assert_eq!(got, id),
            e => panic!("expected the subscription to end, got {e:?}"),
        }
        relay.logged(|e| matches!(e, RelayEvent::TrackClosed { .. }));
        p.wait_events(subscribed + 1);
        assert!(
            matches!(p.events[subscribed], PublisherEvent::Unsubscribed { .. }),
            "{:?}",
            &p.events[subscribed..]
        );
        assert_eq!(p.p.subscribers(b"video"), 0);

        c.close(0, "bye").unwrap();
        p.c.close(0, "bye").unwrap();
        relay.stop();
    }
}
