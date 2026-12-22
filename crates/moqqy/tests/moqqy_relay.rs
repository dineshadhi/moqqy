//! `relay::Relay` on an `io::Server`: a publisher and subscribers connect to
//! it over real UDP on localhost, on every backend pair and both transports.

mod common;

use common::{backend_pairs, pki};
use moqqy::coding::{param, Kvps, Location, TrackNamespace};
use moqqy::data::{
    Datagram, DatagramContent, FetchObject, FetchRecord, ObjectStatus, SubgroupHeader,
};
use moqqy::io::{Client, ClientOptions, Server, ServerOptions};
use moqqy::message::{request_error, FetchKind, GroupOrder, ParamsExt, SubscriptionFilter};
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
        relay.handle_timeout(&mut server, Instant::now());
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

/// Polls a publisher's and a subscriber's clients, collecting the objects
/// the subscriber gets as "group/subgroup/object text" (or the status),
/// until `done` says so. The publisher's events go to `on_pub`.
fn pump(
    publisher: &mut Client,
    subscriber: &mut Client,
    got: &mut Vec<String>,
    mut on_pub: impl FnMut(&mut Client, SessionEvent),
    done: impl Fn(&[String]) -> bool,
) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !done(got) {
        assert!(Instant::now() < deadline, "subscriber got only {got:?}");
        if let Some(e) = publisher.poll(Duration::from_millis(1)).unwrap() {
            on_pub(publisher, e);
        }
        if let Some(SessionEvent::Object(o)) = subscriber.poll(Duration::from_millis(1)).unwrap() {
            let what = match o.status {
                Some(st) => format!("{st:?}"),
                None => String::from_utf8_lossy(&o.payload).into_owned(),
            };
            // Datagrams show as subgroup "d", and "!" ends their group.
            got.push(format!(
                "{}/{}/{} {what}{}",
                o.group_id,
                o.subgroup_id.map_or("d".to_string(), |s| s.to_string()),
                o.object_id,
                if o.end_of_group { "!" } else { "" }
            ));
        }
    }
}

#[test]
fn relay_forwards_late_objects_subgroups_and_end_of_group() {
    for (cb, sb) in backend_pairs() {
        eprintln!("pair {cb:?}->{sb:?}");
        let relay = Running::start(sb);

        // A publisher driven by hand, so it can send objects out of order.
        let mut p = connect(cb, relay.port, &relay.ca, false);
        let (s, ep) = p.session();
        s.publish_namespace(ep, TrackNamespace::from_path("live/cam"), Kvps::new())
            .unwrap();
        p.flush().unwrap();
        relay.logged(|e| matches!(e, RelayEvent::Announced { .. }));

        // A subscriber; the relay subscribes upstream and we accept.
        let mut c = connect(cb, relay.port, &relay.ca, true);
        let mut sc = Subscriber::new();
        subscribe(&mut c, &mut sc, "live/cam");
        let alias = 9;
        let mut got = Vec::new();
        let accepted = std::cell::Cell::new(false);
        pump(
            &mut p,
            &mut c,
            &mut got,
            |p, e| {
                if let SessionEvent::SubscribeRequested { request_id, .. } = e {
                    let (s, ep) = p.session();
                    s.accept_subscribe(ep, request_id, alias, None, Kvps::new())
                        .unwrap();
                    p.flush().unwrap();
                    accepted.set(true);
                }
            },
            |_| accepted.get(),
        );
        relay.logged(|e| matches!(e, RelayEvent::Subscribed { .. }));

        let ignore = |_: &mut Client, _: SessionEvent| {};
        let (s, ep) = p.session();
        let g0 = s
            .open_subgroup(ep, &SubgroupHeader::new(alias, 0, 0, 0))
            .unwrap();
        s.write_object(ep, g0, 0, &Kvps::new(), b"key").unwrap();
        let g0s1 = s
            .open_subgroup(ep, &SubgroupHeader::new(alias, 0, 1, 0))
            .unwrap();
        s.write_object(ep, g0s1, 1, &Kvps::new(), b"side").unwrap();
        p.flush().unwrap();
        pump(&mut p, &mut c, &mut got, ignore, |g| g.len() == 2);

        // Group 1 starts before group 0 is done.
        let (s, ep) = p.session();
        let g1 = s
            .open_subgroup(ep, &SubgroupHeader::new(alias, 1, 0, 0))
            .unwrap();
        s.write_object(ep, g1, 0, &Kvps::new(), b"next").unwrap();
        p.flush().unwrap();
        pump(&mut p, &mut c, &mut got, ignore, |g| g.len() == 3);

        // The rest of group 0 arrives late, then its end.
        let (s, ep) = p.session();
        s.write_object(ep, g0, 2, &Kvps::new(), b"late").unwrap();
        s.write_status(ep, g0, 3, ObjectStatus::EndOfGroup).unwrap();
        s.close_subgroup(ep, g0).unwrap();
        p.flush().unwrap();
        pump(&mut p, &mut c, &mut got, ignore, |g| g.len() == 5);

        got.sort();
        assert_eq!(
            got,
            [
                "0/0/0 key",
                "0/0/2 late",
                "0/0/3 EndOfGroup",
                "0/1/1 side",
                "1/0/0 next"
            ]
        );

        c.close(0, "bye").unwrap();
        p.close(0, "bye").unwrap();
        relay.stop();
    }
}

#[test]
fn relay_subscribes_upstream_unfiltered_so_an_early_object_arrives() {
    for (cb, sb) in backend_pairs() {
        eprintln!("pair {cb:?}->{sb:?}");
        let relay = Running::start(sb);

        let mut p = connect(cb, relay.port, &relay.ca, false);
        let (s, ep) = p.session();
        s.publish_namespace(ep, TrackNamespace::from_path("early/cam"), Kvps::new())
            .unwrap();
        p.flush().unwrap();
        relay.logged(|e| matches!(e, RelayEvent::Announced { .. }));

        // A subscriber with no filter; the relay subscribes upstream.
        let mut c = connect(cb, relay.port, &relay.ca, true);
        let mut sc = Subscriber::new();
        subscribe(&mut c, &mut sc, "early/cam");

        // The publisher has already written (0,0) when it answers, so it
        // reports that as the largest object, as moq-rs does. A Largest
        // Object filter would start after it; no filter means everything.
        let alias = 4;
        let mut got = Vec::new();
        let filters = std::cell::RefCell::new(Vec::new());
        pump(
            &mut p,
            &mut c,
            &mut got,
            |p, e| {
                if let SessionEvent::SubscribeRequested {
                    request_id, params, ..
                } = e
                {
                    filters
                        .borrow_mut()
                        .push(params.subscription_filter().unwrap());
                    let (s, ep) = p.session();
                    let g = s
                        .open_subgroup(ep, &SubgroupHeader::new(alias, 0, 0, 0))
                        .unwrap();
                    s.write_object(ep, g, 0, &Kvps::new(), b"first").unwrap();
                    s.accept_subscribe(
                        ep,
                        request_id,
                        alias,
                        Some(Location::new(0, 0)),
                        Kvps::new(),
                    )
                    .unwrap();
                    s.write_object(ep, g, 1, &Kvps::new(), b"second").unwrap();
                    p.flush().unwrap();
                }
            },
            |g| g.len() == 2,
        );
        assert_eq!(*filters.borrow(), [None]);
        assert_eq!(got, ["0/0/0 first", "0/0/1 second"]);

        c.close(0, "bye").unwrap();
        p.close(0, "bye").unwrap();
        relay.stop();
    }
}

#[test]
fn relay_forwards_objects_that_arrive_groups_late() {
    for (cb, sb) in backend_pairs() {
        eprintln!("pair {cb:?}->{sb:?}");
        let relay = Running::start(sb);
        let mut p = connect(cb, relay.port, &relay.ca, false);
        let (s, ep) = p.session();
        s.publish_namespace(ep, TrackNamespace::from_path("live/late"), Kvps::new())
            .unwrap();
        p.flush().unwrap();
        relay.logged(|e| matches!(e, RelayEvent::Announced { .. }));

        let mut c = connect(cb, relay.port, &relay.ca, true);
        let mut sc = Subscriber::new();
        subscribe(&mut c, &mut sc, "live/late");
        let alias = 5;
        let mut got = Vec::new();
        let accepted = std::cell::Cell::new(false);
        pump(
            &mut p,
            &mut c,
            &mut got,
            |p, e| {
                if let SessionEvent::SubscribeRequested { request_id, .. } = e {
                    let (s, ep) = p.session();
                    s.accept_subscribe(ep, request_id, alias, None, Kvps::new())
                        .unwrap();
                    p.flush().unwrap();
                    accepted.set(true);
                }
            },
            |_| accepted.get(),
        );
        relay.logged(|e| matches!(e, RelayEvent::Subscribed { .. }));

        let ignore = |_: &mut Client, _: SessionEvent| {};
        let (s, ep) = p.session();
        let g0 = s
            .open_subgroup(ep, &SubgroupHeader::new(alias, 0, 0, 0))
            .unwrap();
        s.write_object(ep, g0, 0, &Kvps::new(), b"a").unwrap();
        p.flush().unwrap();
        pump(&mut p, &mut c, &mut got, ignore, |g| g.len() == 1);

        // Three later groups overtake the rest of group 0.
        for g in 1..=3 {
            let (s, ep) = p.session();
            let st = s
                .open_subgroup(ep, &SubgroupHeader::new(alias, g, 0, 0))
                .unwrap();
            s.write_object(ep, st, 0, &Kvps::new(), b"b").unwrap();
            s.close_subgroup(ep, st).unwrap();
            p.flush().unwrap();
            pump(&mut p, &mut c, &mut got, ignore, |got| {
                got.len() == 1 + g as usize
            });
        }

        let (s, ep) = p.session();
        s.write_object(ep, g0, 1, &Kvps::new(), b"late").unwrap();
        s.write_status(ep, g0, 2, ObjectStatus::EndOfGroup).unwrap();
        s.close_subgroup(ep, g0).unwrap();
        p.flush().unwrap();
        pump(&mut p, &mut c, &mut got, ignore, |g| g.len() == 6);

        got.sort();
        assert_eq!(
            got,
            [
                "0/0/0 a",
                "0/0/1 late",
                "0/0/2 EndOfGroup",
                "1/0/0 b",
                "2/0/0 b",
                "3/0/0 b"
            ]
        );

        c.close(0, "bye").unwrap();
        p.close(0, "bye").unwrap();
        relay.stop();
    }
}

#[test]
fn relay_keeps_each_objects_publisher_priority() {
    for (cb, sb) in backend_pairs() {
        eprintln!("pair {cb:?}->{sb:?}");
        let relay = Running::start(sb);
        let mut p = connect(cb, relay.port, &relay.ca, false);
        let (s, ep) = p.session();
        s.publish_namespace(ep, TrackNamespace::from_path("live/prio"), Kvps::new())
            .unwrap();
        p.flush().unwrap();
        relay.logged(|e| matches!(e, RelayEvent::Announced { .. }));

        let mut c = connect(cb, relay.port, &relay.ca, true);
        let mut sc = Subscriber::new();
        subscribe(&mut c, &mut sc, "live/prio");
        let alias = 3;
        let mut got = Vec::new();
        let accepted = std::cell::Cell::new(false);
        pump(
            &mut p,
            &mut c,
            &mut got,
            |p, e| {
                if let SessionEvent::SubscribeRequested { request_id, .. } = e {
                    let (s, ep) = p.session();
                    s.accept_subscribe(ep, request_id, alias, None, Kvps::new())
                        .unwrap();
                    p.flush().unwrap();
                    accepted.set(true);
                }
            },
            |_| accepted.get(),
        );
        relay.logged(|e| matches!(e, RelayEvent::Subscribed { .. }));

        let (s, ep) = p.session();
        let g0 = s
            .open_subgroup(ep, &SubgroupHeader::new(alias, 0, 0, 200))
            .unwrap();
        s.write_object(ep, g0, 0, &Kvps::new(), b"a").unwrap();
        let g1 = s
            .open_subgroup(ep, &SubgroupHeader::new(alias, 1, 0, 9))
            .unwrap();
        s.write_object(ep, g1, 0, &Kvps::new(), b"b").unwrap();
        s.send_datagram(
            ep,
            &Datagram {
                track_alias: alias,
                group_id: 1,
                object_id: 1,
                publisher_priority: Some(7),
                properties: Kvps::new(),
                end_of_group: false,
                content: DatagramContent::Payload(b"c".as_slice().into()),
            },
        )
        .unwrap();
        p.flush().unwrap();

        let mut prios = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while prios.len() < 3 {
            assert!(Instant::now() < deadline, "subscriber got only {prios:?}");
            p.poll(Duration::from_millis(1)).unwrap();
            if let Some(SessionEvent::Object(o)) = c.poll(Duration::from_millis(1)).unwrap() {
                prios.push((o.group_id, o.object_id, o.publisher_priority));
            }
        }
        prios.sort();
        assert_eq!(prios, [(0, 0, Some(200)), (1, 0, Some(9)), (1, 1, Some(7))]);

        c.close(0, "bye").unwrap();
        p.close(0, "bye").unwrap();
        relay.stop();
    }
}

/// Starts a relay on `sb`; returns its port, the CA and a stop handle.
fn start_relay(sb: Backend) -> (u16, CertificateDer<'static>, impl FnOnce()) {
    let pki = pki();
    let ca = pki.ca.clone();
    let mut options = ServerOptions::new(pki.chain, pki.key);
    options.backend = Some(sb);
    let server = Server::bind("127.0.0.1:0".parse().unwrap(), options).unwrap();
    let port = server.local_addr().unwrap().port();
    let (stop_tx, stop_rx) = mpsc::channel();
    let (log_tx, _log) = mpsc::channel();
    let relay = std::thread::spawn(move || run_relay(server, stop_rx, log_tx));
    let stop = move || {
        stop_tx.send(()).unwrap();
        relay.join().unwrap();
        drop(_log);
    };
    (port, ca, stop)
}

/// Polls every client in turn until `want` picks an event from client
/// `which`; a client that is sent a SUBSCRIBE accepts it.
fn wait_for<T>(
    clients: &mut [&mut Client],
    which: usize,
    mut want: impl FnMut(&SessionEvent) -> Option<T>,
) -> T {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        assert!(Instant::now() < deadline, "timed out");
        for (i, c) in clients.iter_mut().enumerate() {
            let Some(e) = c.poll(Duration::from_millis(2)).unwrap() else {
                continue;
            };
            if let SessionEvent::SubscribeRequested { request_id, .. } = &e {
                let (s, ep) = c.session();
                s.accept_subscribe(ep, *request_id, *request_id + 100, None, Kvps::new())
                    .unwrap();
            }
            if i == which {
                if let Some(t) = want(&e) {
                    return t;
                }
            }
        }
    }
}

fn announce(clients: &mut [&mut Client], which: usize, ns: &str) -> u64 {
    let (s, ep) = clients[which].session();
    let rid = s
        .publish_namespace(ep, TrackNamespace::from_path(ns), Kvps::new())
        .unwrap();
    wait_for(clients, which, |e| match e {
        SessionEvent::RequestOk { request_id, .. } if *request_id == rid => Some(()),
        _ => None,
    });
    rid
}

#[test]
fn relay_tells_namespace_subscribers_what_is_published() {
    for (cb, sb) in backend_pairs() {
        for wt in [false, true] {
            eprintln!("pair {cb:?}->{sb:?} webtransport {wt}");
            let (port, ca, stop) = start_relay(sb);
            let mut p1 = connect(cb, port, &ca, wt);
            let mut p2 = connect(cb, port, &ca, wt);
            let mut sub = connect(cb, port, &ca, wt);
            let mut all = [&mut p1, &mut p2, &mut sub];
            // Announced before the namespace subscription: listed at once.
            let early = announce(&mut all, 0, "meet/early");
            let (s, ep) = all[2].session();
            let rid = s
                .subscribe_namespace(ep, TrackNamespace::from_path("meet"), Kvps::new())
                .unwrap();
            let suffix = |n: &str| TrackNamespace::from_path(n);
            wait_for(&mut all, 2, |e| match e {
                SessionEvent::RequestOk { request_id, .. } if *request_id == rid => Some(()),
                _ => None,
            });
            wait_for(&mut all, 2, |e| match e {
                SessionEvent::NamespaceAdded {
                    request_id,
                    suffix: s,
                } if *request_id == rid && *s == suffix("early") => Some(()),
                _ => None,
            });
            // Announced by two publishers: gone only when both withdraw.
            let (s, ep) = all[0].session();
            let a = s
                .publish_namespace(ep, TrackNamespace::from_path("meet/shared"), Kvps::new())
                .unwrap();
            wait_each(&mut all, &[0, 2], |i, e| match (i, e) {
                (0, SessionEvent::RequestOk { request_id, .. }) => *request_id == a,
                (2, SessionEvent::NamespaceAdded { suffix: s, .. }) => *s == suffix("shared"),
                _ => false,
            });
            let b = announce(&mut all, 1, "meet/shared");
            {
                let (s, ep) = all[0].session();
                s.cancel_request(ep, a).unwrap();
                s.cancel_request(ep, early).unwrap();
            }
            // The next change is "early" going; "shared" stays.
            let gone = wait_for(&mut all, 2, |e| match e {
                SessionEvent::NamespaceRemoved { suffix: s, .. } => Some(s.clone()),
                SessionEvent::NamespaceAdded { .. } => panic!("unexpected {e:?}"),
                _ => None,
            });
            assert_eq!(gone, suffix("early"));
            {
                let (s, ep) = all[1].session();
                s.publish_namespace_done(ep, b).unwrap();
            }
            wait_for(&mut all, 2, |e| match e {
                SessionEvent::NamespaceRemoved { suffix: s, .. } if *s == suffix("shared") => {
                    Some(())
                }
                _ => None,
            });
            // A second, overlapping prefix on the same session is refused.
            let (s, ep) = all[2].session();
            let rid2 = s
                .subscribe_namespace(ep, TrackNamespace::from_path("meet/x"), Kvps::new())
                .unwrap();
            let code = wait_for(&mut all, 2, |e| match e {
                SessionEvent::RequestError {
                    request_id, code, ..
                } if *request_id == rid2 => Some(*code),
                _ => None,
            });
            assert_eq!(code, request_error::PREFIX_OVERLAP);
            stop();
        }
    }
}

#[test]
fn relay_holds_a_subscribe_for_its_rendezvous_timeout() {
    for (cb, sb) in backend_pairs() {
        eprintln!("pair {cb:?}->{sb:?}");
        let (port, ca, stop) = start_relay(sb);
        let mut publ = connect(cb, port, &ca, false);
        let mut sub = connect(cb, port, &ca, false);
        let mut all = [&mut publ, &mut sub];
        let subscribe = |all: &mut [&mut Client], ns: &str, wait_ms: Option<u64>| {
            let mut params = Kvps::new();
            if let Some(ms) = wait_ms {
                params.set_int(param::RENDEZVOUS_TIMEOUT, ms);
            }
            let (s, ep) = all[1].session();
            s.subscribe(ep, TrackNamespace::from_path(ns), "video", params)
                .unwrap()
        };
        let answer = |all: &mut [&mut Client], rid: u64| {
            wait_for(all, 1, |e| match e {
                SessionEvent::SubscribeOk { request_id, .. } if *request_id == rid => Some(None),
                SessionEvent::RequestError {
                    request_id, code, ..
                } if *request_id == rid => Some(Some(*code)),
                _ => None,
            })
        };
        // No wait asked: refused at once.
        let rid = subscribe(&mut all, "nobody", None);
        assert_eq!(answer(&mut all, rid), Some(request_error::DOES_NOT_EXIST));
        // Nobody announces within the wait: TIMEOUT, after the wait.
        let started = Instant::now();
        let rid = subscribe(&mut all, "nobody", Some(300));
        assert_eq!(answer(&mut all, rid), Some(request_error::TIMEOUT));
        assert!(started.elapsed() >= Duration::from_millis(250));
        // A publisher announces during the wait: the subscription goes ahead.
        let rid = subscribe(&mut all, "late/cam", Some(3000));
        std::thread::sleep(Duration::from_millis(200));
        announce(&mut all, 0, "late");
        assert_eq!(answer(&mut all, rid), None);
        stop();
    }
}

fn wait_each(
    clients: &mut [&mut Client],
    which: &[usize],
    mut matches: impl FnMut(usize, &SessionEvent) -> bool,
) {
    let mut pending = which.to_vec();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !pending.is_empty() {
        assert!(Instant::now() < deadline, "waiting for clients {pending:?}");
        for (i, c) in clients.iter_mut().enumerate() {
            if let Some(e) = c.poll(Duration::from_millis(2)).unwrap() {
                if pending.contains(&i) && matches(i, &e) {
                    pending.retain(|n| *n != i);
                }
            }
        }
    }
}

#[test]
fn relay_serves_a_track_pushed_with_publish() {
    for (cb, sb) in backend_pairs() {
        for wt in [false, true] {
            eprintln!("pair {cb:?}->{sb:?} wt={wt}");
            let (port, ca, stop) = start_relay(sb);
            let mut p = connect(cb, port, &ca, wt);
            let mut early = connect(cb, port, &ca, wt);
            let mut late = connect(cb, port, &ca, wt);
            let mut other = connect(cb, port, &ca, wt);
            let ns = TrackNamespace::from_path("push/cam");

            // A subscriber that waits for the track before anyone has it.
            let mut wait = Kvps::new();
            wait.set_int(param::RENDEZVOUS_TIMEOUT, 5000);
            let (s, ep) = early.session();
            let early_id = s
                .subscribe(ep, ns.clone(), b"video".to_vec(), wait)
                .unwrap();

            // The publisher pushes the track without announcing anything.
            let alias = 7;
            let (s, ep) = p.session();
            let pid = s
                .publish(ep, ns.clone(), b"video".to_vec(), alias, Kvps::new())
                .unwrap();
            let mut clients = [&mut p, &mut early, &mut late, &mut other];
            wait_each(&mut clients, &[0, 1], |i, e| match (i, e) {
                (0, SessionEvent::PublishOk { request_id, .. }) => *request_id == pid,
                (1, SessionEvent::SubscribeOk { request_id, .. }) => *request_id == early_id,
                _ => false,
            });

            // A subscriber that comes after the PUBLISH is served at once.
            let (s, ep) = clients[2].session();
            let late_id = s
                .subscribe(ep, ns.clone(), b"video".to_vec(), Kvps::new())
                .unwrap();
            wait_for(&mut clients, 2, |e| match e {
                SessionEvent::SubscribeOk { request_id, .. } if *request_id == late_id => Some(()),
                _ => None,
            });

            // A second publisher of the same track is refused.
            let (s, ep) = clients[3].session();
            let dup = s
                .publish(ep, ns.clone(), b"video".to_vec(), 1, Kvps::new())
                .unwrap();
            wait_for(&mut clients, 3, |e| match e {
                SessionEvent::RequestError {
                    request_id, code, ..
                } if *request_id == dup => {
                    assert_eq!(*code, request_error::UNINTERESTED);
                    Some(())
                }
                _ => None,
            });

            // Objects reach both subscribers.
            let (s, ep) = clients[0].session();
            let g = s
                .open_subgroup(ep, &SubgroupHeader::new(alias, 0, 0, 0))
                .unwrap();
            s.write_object(ep, g, 0, &Kvps::new(), b"frame").unwrap();
            s.close_subgroup(ep, g).unwrap();
            wait_each(&mut clients, &[1, 2], |_, e| {
                if let SessionEvent::Object(o) = e {
                    assert_eq!(&o.payload[..], b"frame");
                    true
                } else {
                    false
                }
            });

            // When the publisher ends it, the subscribers hear PUBLISH_DONE.
            let (s, ep) = clients[0].session();
            s.publish_done(ep, pid, 0x2, 1, "done").unwrap();
            wait_each(&mut clients, &[1, 2], |_, e| {
                matches!(e, SessionEvent::PublishDone { .. })
            });
            for c in [p, early, late, other] {
                c.close(0, "bye").unwrap();
            }
            stop();
        }
    }
}

#[test]
fn relay_forwards_datagrams_as_datagrams_and_holds_back_forward_zero() {
    for (cb, sb) in backend_pairs() {
        eprintln!("pair {cb:?}->{sb:?}");
        let relay = Running::start(sb);
        let mut p = connect(cb, relay.port, &relay.ca, false);
        let (s, ep) = p.session();
        s.publish_namespace(ep, TrackNamespace::from_path("live/dg"), Kvps::new())
            .unwrap();
        p.flush().unwrap();
        relay.logged(|e| matches!(e, RelayEvent::Announced { .. }));

        // A subscriber that takes objects, and one with FORWARD 0.
        let mut c = connect(cb, relay.port, &relay.ca, true);
        let (s, ep) = c.session();
        s.subscribe(
            ep,
            TrackNamespace::from_path("live/dg"),
            b"video".to_vec(),
            Kvps::new(),
        )
        .unwrap();
        c.flush().unwrap();
        let alias = 4;
        let mut got = Vec::new();
        let accepted = std::cell::Cell::new(false);
        pump(
            &mut p,
            &mut c,
            &mut got,
            |p, e| {
                if let SessionEvent::SubscribeRequested { request_id, .. } = e {
                    let (s, ep) = p.session();
                    s.accept_subscribe(ep, request_id, alias, None, Kvps::new())
                        .unwrap();
                    p.flush().unwrap();
                    accepted.set(true);
                }
            },
            |_| accepted.get(),
        );
        relay.logged(|e| matches!(e, RelayEvent::Subscribed { .. }));

        let mut z = connect(cb, relay.port, &relay.ca, false);
        let mut params = Kvps::new();
        params.set_int(param::FORWARD, 0);
        let (s, ep) = z.session();
        s.subscribe(
            ep,
            TrackNamespace::from_path("live/dg"),
            b"video".to_vec(),
            params,
        )
        .unwrap();
        z.flush().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            assert!(Instant::now() < deadline, "no SUBSCRIBE_OK for FORWARD 0");
            p.poll(Duration::from_millis(1)).unwrap();
            if let Some(SessionEvent::SubscribeOk { .. }) =
                z.poll(Duration::from_millis(1)).unwrap()
            {
                break;
            }
        }

        let (s, ep) = p.session();
        let dg = |object_id, end_of_group, payload: &'static [u8]| Datagram {
            track_alias: alias,
            group_id: 0,
            object_id,
            publisher_priority: None,
            properties: Kvps::new(),
            end_of_group,
            content: DatagramContent::Payload(payload.into()),
        };
        s.send_datagram(ep, &dg(0, false, b"a")).unwrap();
        s.send_datagram(ep, &dg(1, true, b"b")).unwrap();
        p.flush().unwrap();
        let ignore = |_: &mut Client, _: SessionEvent| {};
        pump(&mut p, &mut c, &mut got, ignore, |g| g.len() == 2);
        // Then a group on a stream, after the datagrams' group.
        let (s, ep) = p.session();
        let g1 = s
            .open_subgroup(ep, &SubgroupHeader::new(alias, 1, 0, 0))
            .unwrap();
        s.write_object(ep, g1, 0, &Kvps::new(), b"c").unwrap();
        p.flush().unwrap();
        pump(&mut p, &mut c, &mut got, ignore, |g| g.len() == 3);
        got.sort();
        assert_eq!(got, ["0/d/0 a", "0/d/1 b!", "1/0/0 c"]);

        // The FORWARD 0 subscriber got none of it.
        let until = Instant::now() + Duration::from_millis(300);
        while Instant::now() < until {
            p.poll(Duration::from_millis(1)).unwrap();
            c.poll(Duration::from_millis(1)).unwrap();
            if let Some(SessionEvent::Object(o)) = z.poll(Duration::from_millis(1)).unwrap() {
                panic!("FORWARD 0 subscriber got {o:?}");
            }
        }

        z.close(0, "bye").unwrap();
        c.close(0, "bye").unwrap();
        p.close(0, "bye").unwrap();
        relay.stop();
    }
}

/// Polls every client in turn, keeping every event as (client, event),
/// until `done` says it has what it needs.
fn collect(
    clients: &mut [&mut Client],
    done: impl Fn(&[(usize, SessionEvent)]) -> bool,
) -> Vec<(usize, SessionEvent)> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut got = Vec::new();
    while !done(&got) {
        assert!(Instant::now() < deadline, "timed out with {got:?}");
        for (i, c) in clients.iter_mut().enumerate() {
            if let Some(e) = c.poll(Duration::from_millis(2)).unwrap() {
                got.push((i, e));
            }
        }
    }
    got
}

#[test]
fn relay_answers_subscribe_tracks_with_a_publish_per_track() {
    let answered = |got: &[(usize, SessionEvent)], who: usize, id: u64| {
        got.iter().any(|(i, e)| {
            *i == who
                && matches!(e, SessionEvent::RequestOk { request_id, .. }
                    | SessionEvent::RequestError { request_id, .. } if *request_id == id)
        })
    };
    let offer = |got: &[(usize, SessionEvent)], who: usize| {
        got.iter().find_map(|(i, e)| match e {
            SessionEvent::PublishRequested {
                request_id,
                namespace,
                name,
                ..
            } if *i == who => Some((*request_id, namespace.clone(), name.clone())),
            _ => None,
        })
    };
    for (cb, sb) in backend_pairs() {
        for wt in [false, true] {
            eprintln!("pair {cb:?}->{sb:?} wt={wt}");
            let (port, ca, stop) = start_relay(sb);
            let mut p = connect(cb, port, &ca, wt);
            let mut early = connect(cb, port, &ca, wt);
            let mut late = connect(cb, port, &ca, wt);
            let ns = TrackNamespace::from_path("disco/cam");
            let prefix = TrackNamespace::from_path("disco");

            // A subscriber asks for every track under the prefix before
            // any exists; a second, overlapping ask on its session is
            // refused. The publisher asks too, and must not be offered its
            // own track.
            let (s, ep) = early.session();
            let tracks_id = s.subscribe_tracks(ep, prefix.clone(), Kvps::new()).unwrap();
            let overlap = s.subscribe_tracks(ep, ns.clone(), Kvps::new()).unwrap();
            let (s, ep) = p.session();
            let own = s.subscribe_tracks(ep, prefix.clone(), Kvps::new()).unwrap();
            let mut clients = [&mut p, &mut early, &mut late];
            let got = collect(&mut clients, |g| {
                answered(g, 1, tracks_id) && answered(g, 1, overlap) && answered(g, 0, own)
            });
            for (i, e) in &got {
                match e {
                    SessionEvent::RequestError {
                        request_id, code, ..
                    } => {
                        assert_eq!((*i, *request_id), (1, overlap));
                        assert_eq!(*code, request_error::PREFIX_OVERLAP);
                    }
                    SessionEvent::PublishRequested { .. } => panic!("offered {e:?}"),
                    _ => {}
                }
            }

            // The publisher pushes a track; the subscriber is offered it.
            let alias = 5;
            let (s, ep) = clients[0].session();
            let pid = s
                .publish(ep, ns.clone(), b"video".to_vec(), alias, Kvps::new())
                .unwrap();
            let got = collect(&mut clients, |g| {
                offer(g, 1).is_some()
                    && g.iter().any(|(i, e)| {
                        *i == 0
                            && matches!(e, SessionEvent::PublishOk { request_id, .. } if *request_id == pid)
                    })
            });
            assert!(offer(&got, 0).is_none(), "offered its own track");
            let (offered, namespace, name) = offer(&got, 1).unwrap();
            assert_eq!((namespace, name), (ns.clone(), b"video".to_vec()));
            let (s, ep) = clients[1].session();
            s.accept_publish(ep, offered, Kvps::new()).unwrap();

            // A subscriber that asks after the track exists is offered it
            // at once.
            let (s, ep) = clients[2].session();
            let late_tracks = s.subscribe_tracks(ep, prefix.clone(), Kvps::new()).unwrap();
            let got = collect(&mut clients, |g| offer(g, 2).is_some());
            assert!(!got.iter().any(|(i, e)| *i == 2
                && matches!(e, SessionEvent::RequestError { request_id, .. } if *request_id == late_tracks)));
            let (late_offer, _, _) = offer(&got, 2).unwrap();
            let (s, ep) = clients[2].session();
            s.accept_publish(ep, late_offer, Kvps::new()).unwrap();
            // Let both PUBLISH_OKs reach the relay before objects flow.
            let until = Instant::now() + Duration::from_millis(300);
            collect(&mut clients, |_| Instant::now() > until);

            // Objects reach both.
            let (s, ep) = clients[0].session();
            let g = s
                .open_subgroup(ep, &SubgroupHeader::new(alias, 0, 0, 0))
                .unwrap();
            s.write_object(ep, g, 0, &Kvps::new(), b"frame").unwrap();
            s.close_subgroup(ep, g).unwrap();
            let object = |got: &[(usize, SessionEvent)], who: usize| {
                got.iter().any(|(i, e)| {
                    *i == who && matches!(e, SessionEvent::Object(o) if &o.payload[..] == b"frame")
                })
            };
            collect(&mut clients, |g| object(g, 1) && object(g, 2));

            // When the publisher ends it, both hear PUBLISH_DONE.
            let (s, ep) = clients[0].session();
            s.publish_done(ep, pid, 0x2, 1, "done").unwrap();
            let done = |got: &[(usize, SessionEvent)], who: usize| {
                got.iter()
                    .any(|(i, e)| *i == who && matches!(e, SessionEvent::PublishDone { .. }))
            };
            collect(&mut clients, |g| done(g, 1) && done(g, 2));
            for c in [p, early, late] {
                c.close(0, "bye").unwrap();
            }
            stop();
        }
    }
}

/// Polls every client until `want` picks an event from client `which`,
/// handing every event of client 0 (a publisher) to `serve` first.
fn wait_serving<T>(
    clients: &mut [&mut Client],
    which: usize,
    serve: &mut dyn FnMut(&mut Client, &SessionEvent),
    mut want: impl FnMut(&SessionEvent) -> Option<T>,
) -> T {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        assert!(Instant::now() < deadline, "timed out");
        for (i, c) in clients.iter_mut().enumerate() {
            let Some(e) = c.poll(Duration::from_millis(2)).unwrap() else {
                continue;
            };
            if i == 0 {
                serve(c, &e);
            }
            if i == which {
                if let Some(t) = want(&e) {
                    return t;
                }
            }
        }
    }
}

/// What a FETCH brought: its FETCH_OK end, records in order, and whether
/// its stream ended with a FIN.
#[derive(Debug, Default)]
struct FetchResult {
    end: Option<Location>,
    records: Vec<String>,
    complete: Option<bool>,
}

fn fetch_result(
    clients: &mut [&mut Client],
    which: usize,
    serve: &mut dyn FnMut(&mut Client, &SessionEvent),
    rid: u64,
) -> FetchResult {
    let mut r = FetchResult::default();
    while r.end.is_none() || r.complete.is_none() {
        wait_serving(clients, which, serve, |e| {
            match e {
                SessionEvent::FetchOk {
                    request_id,
                    end_location,
                    ..
                } if *request_id == rid => r.end = Some(*end_location),
                SessionEvent::FetchObject(o) if o.request_id == rid => r.records.push(format!(
                    "{}/{} {}",
                    o.group_id,
                    o.object_id,
                    String::from_utf8_lossy(&o.payload)
                )),
                SessionEvent::FetchSkipped {
                    request_id,
                    end,
                    unknown,
                } if *request_id == rid => r.records.push(format!(
                    "{} to {}/{}",
                    if *unknown { "unknown" } else { "none" },
                    end.group,
                    end.object
                )),
                SessionEvent::FetchDone {
                    request_id,
                    complete,
                } if *request_id == rid => r.complete = Some(*complete),
                SessionEvent::RequestError { request_id, .. } if *request_id == rid => {
                    panic!("fetch refused: {e:?}")
                }
                _ => return None,
            }
            Some(())
        });
    }
    r
}

#[test]
fn relay_passes_fetches_to_the_publisher_and_joins_a_quiet_track() {
    for (cb, sb) in backend_pairs() {
        for wt in [false, true] {
            eprintln!("pair {cb:?}->{sb:?} wt={wt}");
            let (port, ca, stop) = start_relay(sb);
            let mut p = connect(cb, port, &ca, wt);
            let mut sub = connect(cb, port, &ca, wt);
            let ns = TrackNamespace::from_path("quiet/cast");

            // The publisher pushes a catalog written once, before anyone
            // came, and sends nothing more on the subscription: as moq-net
            // does, a subscriber must FETCH it.
            let mut params = Kvps::new();
            params.set_largest_object(Location::new(0, 0));
            let (s, ep) = p.session();
            let pid = s
                .publish(ep, ns.clone(), b"catalog".to_vec(), 9, params)
                .unwrap();
            let fetched = std::cell::RefCell::new(Vec::new());
            let mut serve = |c: &mut Client, e: &SessionEvent| {
                let SessionEvent::FetchRequested {
                    request_id, kind, ..
                } = e
                else {
                    return;
                };
                fetched.borrow_mut().push(kind.clone());
                let (s, ep) = c.session();
                if let FetchKind::Standalone { start, .. } = kind {
                    if start.group > 0 {
                        s.reject_request(ep, *request_id, request_error::INVALID_RANGE, "past it")
                            .unwrap();
                        return;
                    }
                }
                // The object first, FETCH_OK after it.
                s.open_fetch(ep, *request_id, GroupOrder::Ascending)
                    .unwrap();
                let record = FetchRecord::Object(FetchObject {
                    group_id: 0,
                    subgroup_id: Some(0),
                    object_id: 0,
                    publisher_priority: 3,
                    properties: Kvps::new(),
                    payload_len: 0,
                });
                s.write_fetch(ep, *request_id, &record, b"catalog").unwrap();
                s.accept_fetch(ep, *request_id, false, Location::new(0, 1), Kvps::new())
                    .unwrap();
                s.finish_fetch(ep, *request_id).unwrap();
            };
            let mut clients = [&mut p, &mut sub];
            wait_serving(&mut clients, 0, &mut serve, |e| match e {
                SessionEvent::PublishOk { request_id, .. } if *request_id == pid => Some(()),
                _ => None,
            });

            // The subscriber hears the largest object in SUBSCRIBE_OK.
            let (s, ep) = clients[1].session();
            let sid = s
                .subscribe(ep, ns.clone(), b"catalog".to_vec(), Kvps::new())
                .unwrap();
            let largest = wait_serving(&mut clients, 1, &mut serve, |e| match e {
                SessionEvent::SubscribeOk {
                    request_id, params, ..
                } if *request_id == sid => Some(params.largest_object().unwrap()),
                _ => None,
            });
            assert_eq!(largest, Some(Location::new(0, 0)));

            // A relative joining FETCH, as moq-net sends after SUBSCRIBE,
            // reaches the publisher as the standalone range it stands for.
            let (s, ep) = clients[1].session();
            let joining = FetchKind::RelativeJoining {
                joining_request_id: sid,
                joining_start: 0,
            };
            let fid = s.fetch(ep, joining, Kvps::new()).unwrap();
            let r = fetch_result(&mut clients, 1, &mut serve, fid);
            assert_eq!(r.records, ["0/0 catalog"]);
            assert_eq!(r.end, Some(Location::new(0, 1)));
            assert_eq!(r.complete, Some(true));
            assert_eq!(
                fetched.borrow_mut().pop(),
                Some(FetchKind::Standalone {
                    namespace: ns.clone(),
                    name: b"catalog".to_vec(),
                    start: Location::new(0, 0),
                    end: Location::new(0, 1),
                })
            );

            // A standalone FETCH goes through as it is, and a refusal comes
            // back to the subscriber.
            let (s, ep) = clients[1].session();
            let standalone = FetchKind::Standalone {
                namespace: ns.clone(),
                name: b"catalog".to_vec(),
                start: Location::new(3, 0),
                end: Location::new(4, 0),
            };
            let bad = s.fetch(ep, standalone, Kvps::new()).unwrap();
            let code = wait_serving(&mut clients, 1, &mut serve, |e| match e {
                SessionEvent::RequestError {
                    request_id, code, ..
                } if *request_id == bad => Some(*code),
                _ => None,
            });
            assert_eq!(code, request_error::INVALID_RANGE);

            // A joining FETCH for a subscription that does not exist.
            let (s, ep) = clients[1].session();
            let joining = FetchKind::AbsoluteJoining {
                joining_request_id: 999,
                joining_start: 0,
            };
            let nobody = s.fetch(ep, joining, Kvps::new()).unwrap();
            let code = wait_serving(&mut clients, 1, &mut serve, |e| match e {
                SessionEvent::RequestError {
                    request_id, code, ..
                } if *request_id == nobody => Some(*code),
                _ => None,
            });
            assert_eq!(code, request_error::INVALID_JOINING_REQUEST_ID);
            for c in [p, sub] {
                c.close(0, "bye").unwrap();
            }
            stop();
        }
    }
}

#[test]
fn publisher_answers_a_fetch_through_the_relay_from_the_group_it_keeps() {
    for (cb, sb) in backend_pairs() {
        eprintln!("pair {cb:?}->{sb:?}");
        let (port, ca, stop) = start_relay(sb);
        let mut p = Pub {
            c: connect(cb, port, &ca, false),
            p: Publisher::new(TrackNamespace::from_path("live/cam")),
            events: Vec::new(),
        };
        p.p.add_track("video", 0);
        let (s, ep) = p.c.session();
        p.p.announce(s, ep).unwrap();
        p.wait_events(1);
        p.write(true, "a");
        p.write(false, "b");
        p.write(true, "c");

        let mut c = connect(cb, port, &ca, true);
        let mut sub = Subscriber::new();
        let sid = subscribe(&mut c, &mut sub, "live/cam");
        assert!(matches!(
            next(&mut p, &mut c, &mut sub),
            SubscriberEvent::Started { largest: Some(l), .. } if l == Location::new(1, 0)
        ));
        assert_eq!(texts(&mut p, &mut c, &mut sub, 1), ["1/0 c"]);

        // One group back: group 0 is no longer kept, so the publisher says
        // its status is unknown, then sends what it has.
        let (s, ep) = c.session();
        let joining = FetchKind::RelativeJoining {
            joining_request_id: sid,
            joining_start: 1,
        };
        let fid = s.fetch(ep, joining, Kvps::new()).unwrap();
        let mut records = Vec::new();
        let mut end = None;
        let mut complete = None;
        let deadline = Instant::now() + Duration::from_secs(5);
        while end.is_none() || complete.is_none() {
            assert!(Instant::now() < deadline, "fetch incomplete: {records:?}");
            p.turn();
            let Some(e) = c.poll(Duration::from_millis(2)).unwrap() else {
                continue;
            };
            match e {
                SessionEvent::FetchOk {
                    request_id,
                    end_location,
                    ..
                } if request_id == fid => end = Some(end_location),
                SessionEvent::FetchObject(o) if o.request_id == fid => records.push(format!(
                    "{}/{} {}",
                    o.group_id,
                    o.object_id,
                    String::from_utf8_lossy(&o.payload)
                )),
                SessionEvent::FetchSkipped {
                    request_id, end, ..
                } if request_id == fid => {
                    records.push(format!("unknown to {}/{}", end.group, end.object))
                }
                SessionEvent::FetchDone {
                    request_id,
                    complete: done,
                } if request_id == fid => complete = Some(done),
                SessionEvent::RequestError { .. } => panic!("refused: {e:?}"),
                _ => {}
            }
        }
        assert_eq!(records, ["unknown to 0/1", "1/0 c"]);
        assert_eq!(end, Some(Location::new(1, 1)));
        assert_eq!(complete, Some(true));
        assert!(p
            .events
            .iter()
            .any(|e| matches!(e, PublisherEvent::Fetched { .. })));
        c.close(0, "bye").unwrap();
        p.c.close(0, "bye").unwrap();
        stop();
    }
}

#[test]
fn relay_cancels_an_upstream_that_exceeds_the_group_cache_limit() {
    for (cb, sb) in backend_pairs() {
        for wt in [false, true] {
            let (port, ca, stop) = start_relay(sb);
            let mut p = connect(cb, port, &ca, wt);
            let ns = TrackNamespace::from_path("limited");
            let (s, ep) = p.session();
            let rid = s
                .publish(ep, ns, b"video".to_vec(), 7, Kvps::new())
                .unwrap();
            wait_for(&mut [&mut p], 0, |e| {
                matches!(e, SessionEvent::PublishOk { request_id, .. } if *request_id == rid)
                    .then_some(())
            });
            let (s, ep) = p.session();
            let stream = s
                .open_subgroup(ep, &SubgroupHeader::new(7, 0, 0, 128))
                .unwrap();
            for id in 0..=moqqy::pubsub::MAX_CACHED_OBJECTS as u64 {
                s.write_object(ep, stream, id, &Kvps::new(), &[]).unwrap();
            }
            s.close_subgroup(ep, stream).unwrap();
            wait_for(&mut [&mut p], 0, |e| {
                matches!(e, SessionEvent::Unsubscribed { request_id } if *request_id == rid)
                    .then_some(())
            });
            p.close(0, "done").unwrap();
            stop();
        }
    }
}

#[test]
fn relay_status_update_and_dynamic_group_feedback() {
    for (cb, sb) in backend_pairs() {
        let relay = Running::start(sb);
        let mut publisher = relay.publisher(cb);
        publisher.p.set_dynamic_groups(b"video", true);
        publisher.write(true, "initial");
        let mut client = connect(cb, relay.port, &relay.ca, true);
        let namespace = TrackNamespace::from_path("live/cam");

        let (s, ep) = client.session();
        let query = s
            .track_status(ep, namespace.clone(), "video", Kvps::new())
            .unwrap();
        let mut serve = |c: &mut Client, event: &SessionEvent| {
            publisher.p.handle(c, c.id(), event);
        };
        let (params, props) = wait_serving(
            &mut [&mut publisher.c, &mut client],
            1,
            &mut serve,
            |event| match event {
                SessionEvent::RequestOk {
                    request_id,
                    params,
                    track_properties,
                } if *request_id == query => Some((params.clone(), track_properties.clone())),
                _ => None,
            },
        );
        assert_eq!(params.largest_object().unwrap(), Some(Location::new(0, 0)));
        assert_eq!(
            props.get_int(moqqy::coding::property::DYNAMIC_GROUPS),
            Some(1)
        );
        assert_eq!(publisher.p.subscribers(b"video"), 0);

        let (s, ep) = client.session();
        let rid = s.subscribe(ep, namespace, "video", Kvps::new()).unwrap();
        let mut serve = |c: &mut Client, event: &SessionEvent| {
            publisher.p.handle(c, c.id(), event);
        };
        wait_serving(
            &mut [&mut publisher.c, &mut client],
            1,
            &mut serve,
            |event| match event {
                SessionEvent::Object(object) if object.request_id == Some(rid) => Some(()),
                _ => None,
            },
        );

        let mut pause = Kvps::new();
        pause.set_int(param::FORWARD, 0);
        let (s, ep) = client.session();
        let pause_id = s.update_request(ep, rid, pause).unwrap();
        let mut feedback = Kvps::new();
        feedback.set_int(param::NEW_GROUP_REQUEST, 1);
        let feedback_id = s.update_request(ep, rid, feedback).unwrap();
        for expected in [pause_id, feedback_id] {
            wait_serving(
                &mut [&mut publisher.c, &mut client],
                1,
                &mut serve,
                |event| match event {
                    SessionEvent::UpdateOk {
                        request_id,
                        update_id,
                        ..
                    } if *request_id == rid => {
                        assert_eq!(*update_id, expected);
                        Some(())
                    }
                    _ => None,
                },
            );
        }
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            publisher.turn();
            if let Some(group) = publisher.p.take_new_group_request(b"video") {
                assert_eq!(group, 1);
                break;
            }
            assert!(
                Instant::now() < until,
                "relay did not forward the group request"
            );
        }

        publisher.write(true, "paused");
        let (s, ep) = client.session();
        let query = s
            .track_status(
                ep,
                TrackNamespace::from_path("live/cam"),
                "video",
                Kvps::new(),
            )
            .unwrap();
        let mut serve = |c: &mut Client, event: &SessionEvent| {
            publisher.p.handle(c, c.id(), event);
        };
        // Wait until the relay's status reflects the paused group's object.
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut current_query = query;
        loop {
            let largest = wait_serving(
                &mut [&mut publisher.c, &mut client],
                1,
                &mut serve,
                |event| match event {
                    SessionEvent::RequestOk {
                        request_id, params, ..
                    } if *request_id == current_query => Some(params.largest_object().unwrap()),
                    SessionEvent::Object(object) if object.request_id == Some(rid) => {
                        panic!("received paused object: {object:?}")
                    }
                    _ => None,
                },
            );
            if largest == Some(Location::new(1, 0)) {
                break;
            }
            assert!(Instant::now() < deadline);
            let (s, ep) = client.session();
            current_query = s
                .track_status(
                    ep,
                    TrackNamespace::from_path("live/cam"),
                    "video",
                    Kvps::new(),
                )
                .unwrap();
        }

        let mut resume = Kvps::new();
        resume.set_int(param::FORWARD, 1);
        let (s, ep) = client.session();
        let resume_id = s.update_request(ep, rid, resume).unwrap();
        wait_serving(
            &mut [&mut publisher.c, &mut client],
            1,
            &mut serve,
            |event| match event {
                SessionEvent::UpdateOk { update_id, .. } if *update_id == resume_id => Some(()),
                _ => None,
            },
        );
        publisher.write(true, "resumed");
        let mut serve = |c: &mut Client, event: &SessionEvent| {
            publisher.p.handle(c, c.id(), event);
        };
        let payload = wait_serving(
            &mut [&mut publisher.c, &mut client],
            1,
            &mut serve,
            |event| match event {
                SessionEvent::Object(object) if object.request_id == Some(rid) => {
                    Some(object.payload.clone())
                }
                _ => None,
            },
        );
        assert_eq!(&payload[..], b"resumed");
        // A malformed filter fails the update and terminates the subscription.
        let mut bad = Kvps::new();
        bad.set_bytes(param::SUBSCRIPTION_FILTER, vec![255]);
        let (s, ep) = client.session();
        let bad_id = s.update_request(ep, rid, bad).unwrap();
        wait_serving(
            &mut [&mut publisher.c, &mut client],
            1,
            &mut serve,
            |event| match event {
                SessionEvent::UpdateError {
                    request_id,
                    update_id,
                    code,
                    ..
                } if *request_id == rid => {
                    assert_eq!((*update_id, *code), (bad_id, request_error::INVALID_RANGE));
                    Some(())
                }
                _ => None,
            },
        );
        wait_serving(
            &mut [&mut publisher.c, &mut client],
            1,
            &mut serve,
            |event| match event {
                SessionEvent::PublishDone {
                    request_id,
                    status_code,
                    ..
                } if *request_id == rid => {
                    assert_eq!(*status_code, moqqy::message::publish_done::UPDATE_FAILED);
                    Some(())
                }
                _ => None,
            },
        );
        relay.stop();
    }
}

#[test]
fn namespace_update_uses_the_new_prefix_and_rejects_overlap() {
    use moqqy::coding::Encode;

    for (cb, sb) in backend_pairs() {
        let relay = Running::start(sb);
        let mut publisher = relay.publisher(cb);
        let mut client = connect(cb, relay.port, &relay.ca, false);
        let (s, ep) = client.session();
        let rid = s
            .subscribe_namespace(ep, TrackNamespace::from_path("unused"), Kvps::new())
            .unwrap();
        let mut ignore = |_: &mut Client, _: &SessionEvent| {};
        let wait_ok = |event: &SessionEvent| match event {
            SessionEvent::RequestOk { .. } => Some(()),
            _ => None,
        };
        wait_serving(
            &mut [&mut publisher.c, &mut client],
            1,
            &mut ignore,
            wait_ok,
        );

        let mut params = Kvps::new();
        params.set_bytes(
            param::TRACK_NAMESPACE_PREFIX,
            TrackNamespace::from_path("live").to_vec().unwrap(),
        );
        let (s, ep) = client.session();
        let update = s.update_request(ep, rid, params.clone()).unwrap();
        wait_serving(
            &mut [&mut publisher.c, &mut client],
            1,
            &mut ignore,
            |event| match event {
                SessionEvent::UpdateOk { update_id, .. } if *update_id == update => Some(()),
                _ => None,
            },
        );
        let suffix = wait_serving(
            &mut [&mut publisher.c, &mut client],
            1,
            &mut ignore,
            |event| match event {
                SessionEvent::NamespaceAdded { request_id, suffix } if *request_id == rid => {
                    Some(suffix.clone())
                }
                _ => None,
            },
        );
        assert_eq!(suffix, TrackNamespace::from_path("cam"));

        let (s, ep) = client.session();
        let other = s
            .subscribe_namespace(ep, TrackNamespace::from_path("other"), Kvps::new())
            .unwrap();
        wait_serving(
            &mut [&mut publisher.c, &mut client],
            1,
            &mut ignore,
            wait_ok,
        );
        let (s, ep) = client.session();
        let update = s.update_request(ep, other, params).unwrap();
        wait_serving(
            &mut [&mut publisher.c, &mut client],
            1,
            &mut ignore,
            |event| match event {
                SessionEvent::UpdateError {
                    update_id, code, ..
                } if *update_id == update => {
                    assert_eq!(*code, request_error::PREFIX_OVERLAP);
                    Some(())
                }
                _ => None,
            },
        );
        relay.stop();
    }
}
