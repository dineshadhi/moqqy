//! `pubsub::Publisher` on an `io::Server`, and `pubsub::Subscriber` on
//! `io::Client`s, over real UDP on localhost, on every backend pair.

mod common;

use common::{backend_pairs, pki};
use moqqy::coding::{Kvps, Location, TrackNamespace};
use moqqy::io::{Client, ClientOptions, Server, ServerOptions};
use moqqy::message::{request_error, SubscriptionFilter};
use moqqy::pubsub::{Publisher, PublisherEvent, Subscriber, SubscriberEvent};
use moqqy::quic::Backend;
use std::sync::mpsc;
use std::time::{Duration, Instant};

enum Cmd {
    StartMax(mpsc::Sender<()>),
    Write { new_group: bool, text: &'static str },
    End,
    Stop,
}

/// Runs a publisher of `live/video` until told to stop. Reports what the
/// publisher saw on `events`.
fn serve(server: Server, cmds: mpsc::Receiver<Cmd>, events: mpsc::Sender<PublisherEvent>) {
    let mut server = server;
    let mut publisher = Publisher::new(TrackNamespace::from_path("live"));
    publisher.add_track("video", 10);
    let started = Instant::now();
    loop {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "server ran too long"
        );
        if let Some((id, event)) = server.poll(Duration::from_millis(5)).unwrap() {
            if let Some(e) = publisher.handle(&mut server, id, &event) {
                events.send(e).unwrap();
            } else if let moqqy::session::SessionEvent::Requested { .. } = event {
                let (s, ep) = server.session(id).unwrap();
                s.accept(ep).unwrap();
            }
        }
        while let Ok(cmd) = cmds.try_recv() {
            match cmd {
                Cmd::StartMax(ack) => {
                    publisher
                        .start_group(&mut server, b"video", u64::MAX)
                        .unwrap();
                    ack.send(()).unwrap();
                }
                Cmd::Write { new_group, text } => {
                    publisher
                        .write(
                            &mut server,
                            b"video",
                            new_group,
                            Kvps::new(),
                            text.as_bytes(),
                        )
                        .unwrap();
                }
                Cmd::End => publisher.end_track(&mut server, b"video"),
                Cmd::Stop => {
                    server.shutdown(0, "done").unwrap();
                    return;
                }
            }
            server.flush().unwrap();
        }
    }
}

/// Waits for the next event about `sub`'s subscriptions on `c`.
fn next(c: &mut Client, sub: &mut Subscriber) -> SubscriberEvent {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        assert!(Instant::now() < deadline, "no subscriber event");
        let id = c.id();
        if let Some(e) = c.poll(Duration::from_millis(20)).unwrap() {
            if let Some(e) = sub.handle(id, &e) {
                return e;
            }
        }
    }
}

/// Reads objects until `n` have come, as "group/object text".
fn objects(c: &mut Client, sub: &mut Subscriber, n: usize) -> Vec<String> {
    let mut got = Vec::new();
    while got.len() < n {
        match next(c, sub) {
            SubscriberEvent::Object {
                group,
                object,
                payload,
                ..
            } => got.push(format!(
                "{group}/{object} {}",
                String::from_utf8_lossy(&payload)
            )),
            e => panic!("expected an object, got {e:?} after {got:?}"),
        }
    }
    got
}

/// Polls a client briefly and checks no object for `sub` arrives.
fn quiet(c: &mut Client, sub: &mut Subscriber) {
    let until = Instant::now() + Duration::from_millis(200);
    while Instant::now() < until {
        let id = c.id();
        if let Some(e) = c.poll(Duration::from_millis(20)).unwrap() {
            if let Some(e) = sub.handle(id, &e) {
                panic!("expected nothing yet, got {e:?}");
            }
        }
    }
}

fn connect(
    cb: Backend,
    port: u16,
    ca: &rustls_pki_types::CertificateDer<'static>,
    wt: bool,
) -> Client {
    let scheme = if wt { "https" } else { "moqt" };
    Client::connect(
        &format!("{scheme}://localhost:{port}/live"),
        ClientOptions {
            backend: Some(cb),
            extra_roots: vec![ca.clone()],
            skip_verify: false,
            implementation: None,
            remote: None,
        },
        Duration::from_secs(5),
    )
    .unwrap()
}

fn subscribe(c: &mut Client, sub: &mut Subscriber, track: &str, f: SubscriptionFilter) -> u64 {
    let (s, ep) = c.session();
    sub.subscribe(s, ep, TrackNamespace::from_path("live"), track, f)
        .unwrap()
}

#[test]
fn publisher_fans_out_and_late_joiners_start_at_the_group() {
    for (cb, sb) in backend_pairs() {
        eprintln!("pair {cb:?}->{sb:?}");
        let pki = pki();
        let mut options = ServerOptions::new(pki.chain, pki.key);
        options.backend = Some(sb);
        let server = Server::bind("127.0.0.1:0".parse().unwrap(), options).unwrap();
        let port = server.local_addr().unwrap().port();
        let (cmd_tx, cmd_rx) = mpsc::channel();
        let (ev_tx, ev_rx) = mpsc::channel();
        let handle = std::thread::spawn(move || serve(server, cmd_rx, ev_tx));
        let write = |new_group, text| cmd_tx.send(Cmd::Write { new_group, text }).unwrap();
        let subscribed = || loop {
            match ev_rx.recv_timeout(Duration::from_secs(5)).unwrap() {
                PublisherEvent::Subscribed { .. } => return,
                PublisherEvent::Refused { .. } => {}
                e => panic!("unexpected {e:?}"),
            }
        };

        // A raw QUIC viewer joins before anything is written.
        let mut a = connect(cb, port, &pki.ca, false);
        let mut sa = Subscriber::new();
        let ida = subscribe(&mut a, &mut sa, "video", SubscriptionFilter::LargestObject);
        assert_eq!(
            next(&mut a, &mut sa),
            SubscriberEvent::Started {
                id: ida,
                largest: None
            }
        );
        subscribed();
        write(true, "key0");
        write(false, "delta1");
        assert_eq!(objects(&mut a, &mut sa, 2), ["0/0 key0", "0/1 delta1"]);

        // A WebTransport viewer joins partway through group 0 and gets it
        // from the keyframe. A second one asks for the next group only.
        let mut b = connect(cb, port, &pki.ca, true);
        let mut sb_ = Subscriber::new();
        let idb = subscribe(&mut b, &mut sb_, "video", SubscriptionFilter::LargestObject);
        assert_eq!(
            next(&mut b, &mut sb_),
            SubscriberEvent::Started {
                id: idb,
                largest: Some(Location::new(0, 1))
            }
        );
        subscribed();
        assert_eq!(objects(&mut b, &mut sb_, 2), ["0/0 key0", "0/1 delta1"]);
        let idn = subscribe(
            &mut b,
            &mut sb_,
            "video",
            SubscriptionFilter::NextGroupStart,
        );
        assert!(matches!(next(&mut b, &mut sb_), SubscriberEvent::Started { id, .. } if id == idn));
        subscribed();

        // A track that does not exist is refused.
        let idx = subscribe(&mut b, &mut sb_, "audio", SubscriptionFilter::LargestObject);
        assert_eq!(
            next(&mut b, &mut sb_),
            SubscriberEvent::Refused {
                id: idx,
                code: request_error::DOES_NOT_EXIST,
                reason: "no such track".into()
            }
        );

        write(false, "delta2");
        assert_eq!(objects(&mut a, &mut sa, 1), ["0/2 delta2"]);
        // b has two subscriptions; only the first gets group 0.
        match next(&mut b, &mut sb_) {
            SubscriberEvent::Object {
                id, group, object, ..
            } => {
                assert_eq!((id, group, object), (idb, 0, 2))
            }
            e => panic!("expected an object, got {e:?}"),
        }
        quiet(&mut b, &mut sb_);

        write(true, "key3");
        assert_eq!(objects(&mut a, &mut sa, 1), ["1/0 key3"]);
        let mut ids = Vec::new();
        while ids.len() < 2 {
            if let SubscriberEvent::Object {
                id, group, object, ..
            } = next(&mut b, &mut sb_)
            {
                assert_eq!((group, object), (1, 0));
                ids.push(id);
            }
        }
        ids.sort();
        assert_eq!(ids, [idb, idn]);

        // a leaves; the publisher hears of it.
        let (s, ep) = a.session();
        sa.unsubscribe(s, ep, ida).unwrap();
        a.flush().unwrap();
        loop {
            match ev_rx.recv_timeout(Duration::from_secs(5)).unwrap() {
                PublisherEvent::Unsubscribed { request_id, .. } => {
                    assert_eq!(request_id, ida);
                    break;
                }
                // The refusal of "audio" above, with what b was told.
                PublisherEvent::Refused {
                    request_id,
                    code,
                    reason,
                    ..
                } => {
                    assert_eq!(request_id, idx);
                    assert_eq!(code, request_error::DOES_NOT_EXIST);
                    assert_eq!(reason, "no such track");
                }
                e => panic!("unexpected {e:?}"),
            }
        }

        // Ending the track ends both of b's subscriptions.
        cmd_tx.send(Cmd::End).unwrap();
        let mut ended = Vec::new();
        while ended.len() < 2 {
            match next(&mut b, &mut sb_) {
                SubscriberEvent::Ended { id, .. } => ended.push(id),
                e => panic!("unexpected {e:?}"),
            }
        }
        ended.sort();
        assert_eq!(ended, [idb, idn]);
        assert_eq!(sb_.ids(b.id()).count(), 0);

        a.close(0, "bye").unwrap();
        b.close(0, "bye").unwrap();
        cmd_tx.send(Cmd::Stop).unwrap();
        handle.join().unwrap();
    }
}

#[test]
fn start_group_only_moves_forward() {
    let mut p = Publisher::new(TrackNamespace::from_path("live"));
    p.add_track("t", 0);
    let mut none = NoSessions;
    assert_eq!(
        p.start_group(&mut none, b"x", 5),
        Err(moqqy::pubsub::PublishError::UnknownTrack)
    );
    p.start_group(&mut none, b"t", 100).unwrap();
    assert_eq!(
        p.write(&mut none, b"t", false, Kvps::new(), "a"),
        Ok(Location::new(100, 0))
    );
    assert_eq!(
        p.start_group(&mut none, b"t", 100),
        Err(moqqy::pubsub::PublishError::GroupNotAfter)
    );
    assert_eq!(
        p.write(&mut none, b"t", true, Kvps::new(), "b"),
        Ok(Location::new(101, 0))
    );
    assert_eq!(p.position(b"t"), Some(Location::new(101, 1)));
}

#[test]
fn late_objects_are_taken_for_the_last_few_groups() {
    use moqqy::pubsub::{PublishError, LATE_GROUPS};
    assert_eq!(LATE_GROUPS, 4);
    let mut p = Publisher::new(TrackNamespace::from_path("relayed"));
    p.add_track("t", 0);
    let at = |p: &mut Publisher, g, o| {
        p.write_object_at(
            &mut NoSessions,
            b"t",
            Location::new(g, o),
            0,
            Kvps::new(),
            "x",
        )
    };
    at(&mut p, 0, 0).unwrap();
    at(&mut p, 1, 0).unwrap();
    at(&mut p, 4, 0).unwrap();
    // Group 0 is four groups back: still open.
    at(&mut p, 0, 1).unwrap();
    // A group that never started, inside the window, is taken too.
    at(&mut p, 3, 0).unwrap();
    at(&mut p, 5, 0).unwrap();
    // Now group 0 has closed, and stays closed.
    assert_eq!(at(&mut p, 0, 2), Err(PublishError::GroupNotAfter));
    at(&mut p, 1, 1).unwrap();
    // Within a subgroup, ids still only go up.
    assert_eq!(at(&mut p, 1, 1), Err(PublishError::ObjectNotAfter));
    // A publisher that starts its own group closes every earlier one.
    p.start_group(&mut NoSessions, b"t", 6).unwrap();
    assert_eq!(at(&mut p, 5, 1), Err(PublishError::GroupNotAfter));
}

/// A publisher with nobody connected.
struct NoSessions;

impl moqqy::pubsub::SessionSet for NoSessions {
    fn session(
        &mut self,
        _: moqqy::pubsub::SessionId,
    ) -> Option<(&mut moqqy::session::Session, &mut moqqy::quic::Endpoint)> {
        None
    }
}

#[test]
fn next_group_subscription_is_refused_after_group_id_exhaustion() {
    for (cb, sb) in backend_pairs() {
        let pki = pki();
        let mut options = ServerOptions::new(pki.chain, pki.key);
        options.backend = Some(sb);
        let server = Server::bind("127.0.0.1:0".parse().unwrap(), options).unwrap();
        let port = server.local_addr().unwrap().port();
        let (cmd_tx, cmd_rx) = mpsc::channel();
        let (ev_tx, _ev_rx) = mpsc::channel();
        let handle = std::thread::spawn(move || serve(server, cmd_rx, ev_tx));
        let (ack_tx, ack_rx) = mpsc::channel();
        cmd_tx.send(Cmd::StartMax(ack_tx)).unwrap();
        ack_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        for wt in [false, true] {
            let mut c = connect(cb, port, &pki.ca, wt);
            let mut sub = Subscriber::new();
            let id = subscribe(
                &mut c,
                &mut sub,
                "video",
                SubscriptionFilter::NextGroupStart,
            );
            match next(&mut c, &mut sub) {
                SubscriberEvent::Refused {
                    id: request_id,
                    code,
                    ..
                } => {
                    assert_eq!(request_id, id);
                    assert_eq!(code, request_error::INVALID_RANGE);
                }
                e => panic!("unexpected event: {e:?}"),
            }
            c.close(0, "done").unwrap();
        }
        cmd_tx.send(Cmd::Stop).unwrap();
        handle.join().unwrap();
    }
}
