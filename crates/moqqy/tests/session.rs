//! MoQ Transport sessions over raw QUIC and WebTransport, on every backend
//! pair, in memory.

mod common;

use bytes::Bytes;
use common::{backend_pairs, pair};
use moqqy::coding::{setup_option, Kvps, Location, TrackNamespace};
use moqqy::data::{Datagram, DatagramContent, ObjectStatus, SubgroupHeader};
use moqqy::message::{publish_done, request_error};
use moqqy::quic::loopback::Loopback;
use moqqy::quic::{Backend, Event};
use moqqy::session::{
    ReceivedObject, Session, SessionConfig, SessionEvent, Transport, ALPN, H3_ALPN,
};

#[derive(Debug, Clone, Copy)]
enum Mode {
    Quic,
    WebTransport,
}

struct Moq {
    lo: Loopback,
    c: Session,
    s: Option<Session>,
    mode: Mode,
    cev: Vec<SessionEvent>,
    sev: Vec<SessionEvent>,
}

impl Moq {
    fn new(cb: Backend, sb: Backend, mode: Mode) -> Moq {
        let mut m = Moq::start(cb, sb, mode, "/room?token=t");
        m.run(|m| m.c.is_ready() && m.s.as_ref().is_some_and(|s| s.is_ready()));
        m
    }

    fn start(cb: Backend, sb: Backend, mode: Mode, path: &str) -> Moq {
        eprintln!("pair {cb:?}->{sb:?} over {mode:?}");
        let alpn: &[u8] = match mode {
            Mode::Quic => ALPN,
            Mode::WebTransport => H3_ALPN,
        };
        let (lo, ch) = pair(cb, sb, &[alpn], &[alpn]);
        let config = SessionConfig {
            path: Some(path.into()),
            authority: Some("localhost".into()),
            implementation: None,
        };
        let transport = match mode {
            Mode::Quic => Transport::quic(ch),
            Mode::WebTransport => {
                let url = url::Url::parse(&format!("https://localhost{path}")).unwrap();
                Transport::webtransport_client(ch, &url).unwrap()
            }
        };
        Moq {
            lo,
            c: Session::client(transport, config),
            s: None,
            mode,
            cev: Vec::new(),
            sev: Vec::new(),
        }
    }

    fn s(&mut self) -> &mut Session {
        self.s.as_mut().unwrap()
    }

    fn pump(&mut self) {
        while let Some((h, e)) = self.lo.a.poll_event() {
            self.c.handle(&mut self.lo.a, self.lo.now, h, &e);
        }
        while let Some((h, e)) = self.lo.b.poll_event() {
            if matches!(e, Event::Accepted { .. }) {
                let t = match self.mode {
                    Mode::Quic => Transport::quic(h),
                    Mode::WebTransport => Transport::webtransport_server(h),
                };
                self.s = Some(Session::server(t));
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
                if let SessionEvent::Requested { path, .. } = &e {
                    if path.contains("refuse") {
                        s.reject(&mut self.lo.b, 404).unwrap();
                    } else {
                        s.accept(&mut self.lo.b).unwrap();
                    }
                }
                self.sev.push(e);
            }
        }
    }

    fn run(&mut self, mut done: impl FnMut(&mut Moq) -> bool) {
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

    fn client_objects(&self) -> Vec<ReceivedObject> {
        objects(&self.cev)
    }
}

fn objects(evs: &[SessionEvent]) -> Vec<ReceivedObject> {
    evs.iter()
        .filter_map(|e| match e {
            SessionEvent::Object(o) => Some(o.clone()),
            _ => None,
        })
        .collect()
}

fn each(f: impl Fn(Backend, Backend, Mode)) {
    for (c, s) in backend_pairs() {
        for mode in [Mode::Quic, Mode::WebTransport] {
            f(c, s, mode);
        }
    }
}

fn ns() -> TrackNamespace {
    TrackNamespace::from_path("moqqy/test")
}

#[test]
fn setup_completes() {
    each(|cb, sb, mode| {
        let m = Moq::new(cb, sb, mode);
        let peer = m
            .sev
            .iter()
            .find_map(|e| match e {
                SessionEvent::Ready { peer_options } => Some(peer_options.clone()),
                _ => None,
            })
            .expect("server Ready");
        match mode {
            Mode::Quic => {
                assert_eq!(
                    peer.get_bytes(setup_option::PATH).map(|v| v.to_vec()),
                    Some(b"/room?token=t".to_vec())
                );
                assert_eq!(
                    peer.get_bytes(setup_option::AUTHORITY).map(|v| v.to_vec()),
                    Some(b"localhost".to_vec())
                );
            }
            Mode::WebTransport => {
                assert!(peer.get(setup_option::PATH).is_none());
                assert!(m.sev.iter().any(
                    |e| matches!(e, SessionEvent::Requested { path, authority } if path == "/room?token=t" && authority == "localhost")
                ));
            }
        }
        assert!(peer.get(setup_option::MOQT_IMPLEMENTATION).is_some());
        assert!(m
            .cev
            .iter()
            .any(|e| matches!(e, SessionEvent::Ready { .. })));
    });
}

#[test]
fn subscribe_and_receive_a_group() {
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        let rid =
            m.c.subscribe(&mut m.lo.a, ns(), "clock", Kvps::new())
                .unwrap();
        assert_eq!(rid, 0, "client request ids start at 0");
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::SubscribeRequested { .. }))
        });
        let (srid, name) = m
            .sev
            .iter()
            .find_map(|e| match e {
                SessionEvent::SubscribeRequested {
                    request_id,
                    namespace,
                    name,
                    ..
                } => {
                    assert_eq!(namespace, &ns());
                    Some((*request_id, name.clone()))
                }
                _ => None,
            })
            .unwrap();
        assert_eq!((srid, name.as_slice()), (0, &b"clock"[..]));

        let lo = &mut m.lo;
        let s = m.s.as_mut().unwrap();
        s.accept_subscribe(&mut lo.b, srid, 7, Some(Location::new(4, 0)), Kvps::new())
            .unwrap();
        m.run(|m| {
            m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::SubscribeOk { .. }))
        });
        assert!(m.cev.iter().any(|e| matches!(
            e,
            SessionEvent::SubscribeOk {
                request_id: 0,
                track_alias: 7,
                ..
            }
        )));

        // One group: two small objects, one large, one empty, then end of
        // group.
        let big: Vec<u8> = (0..300_000u32).map(|i| i as u8).collect();
        let lo = &mut m.lo;
        let s = m.s.as_mut().unwrap();
        let st = s
            .open_subgroup(&mut lo.b, &SubgroupHeader::new(7, 5, 0, 10))
            .unwrap();
        s.write_object(&mut lo.b, st, 0, &Kvps::new(), b"tick")
            .unwrap();
        s.write_object(&mut lo.b, st, 1, &Kvps::new(), b"tock")
            .unwrap();
        s.write_object(&mut lo.b, st, 2, &Kvps::new(), &big)
            .unwrap();
        s.write_object(&mut lo.b, st, 3, &Kvps::new(), b"").unwrap();
        s.write_status(&mut lo.b, st, 4, ObjectStatus::EndOfGroup)
            .unwrap();
        s.close_subgroup(&mut lo.b, st).unwrap();
        m.run(|m| m.client_objects().len() == 5);

        let objs = m.client_objects();
        for (i, o) in objs.iter().enumerate() {
            assert_eq!(
                (o.track_alias, o.request_id, o.group_id, o.object_id),
                (7, Some(0), 5, i as u64)
            );
            assert_eq!(o.subgroup_id, Some(0));
            assert_eq!(o.publisher_priority, Some(10));
            assert!(!o.datagram);
        }
        assert_eq!(&objs[0].payload[..], b"tick");
        assert_eq!(&objs[1].payload[..], b"tock");
        assert_eq!(objs[2].payload.len(), big.len());
        assert_eq!(&objs[2].payload[..], &big[..]);
        // An empty object is an object, not a status.
        assert!(objs[3].payload.is_empty());
        assert_eq!(objs[3].status, None);
        assert_eq!(objs[4].status, Some(ObjectStatus::EndOfGroup));

        let lo = &mut m.lo;
        m.s.as_mut()
            .unwrap()
            .publish_done(&mut lo.b, srid, publish_done::TRACK_ENDED, 1, "done")
            .unwrap();
        m.run(|m| {
            m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::PublishDone { .. }))
        });
        assert!(m.cev.iter().any(|e| matches!(e,
            SessionEvent::PublishDone { request_id: 0, status_code, stream_count: 1, reason }
                if *status_code == publish_done::TRACK_ENDED && reason == "done")));
        // The subscription's request and data streams are all gone on both
        // sides once each has ended its end.
        m.run(|m| m.c.tracked_streams() == 2 && m.s.as_ref().unwrap().tracked_streams() == 2);
    });
}

#[test]
fn datagrams_carry_objects() {
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        m.c.subscribe(&mut m.lo.a, ns(), "dg", Kvps::new()).unwrap();
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::SubscribeRequested { .. }))
        });
        let lo = &mut m.lo;
        m.s.as_mut()
            .unwrap()
            .accept_subscribe(&mut lo.b, 0, 3, None, Kvps::new())
            .unwrap();
        m.run(|m| {
            m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::SubscribeOk { .. }))
        });
        let dg = Datagram {
            track_alias: 3,
            group_id: 9,
            object_id: 0,
            publisher_priority: None,
            properties: Kvps::new(),
            end_of_group: false,
            content: DatagramContent::Payload(Bytes::from_static(b"over datagram")),
        };
        let lo = &mut m.lo;
        m.s.as_mut().unwrap().send_datagram(&mut lo.b, &dg).unwrap();
        m.run(|m| !m.client_objects().is_empty());
        let o = &m.client_objects()[0];
        assert!(o.datagram);
        assert_eq!(
            (o.track_alias, o.request_id, o.group_id, o.subgroup_id),
            (3, Some(0), 9, None)
        );
        assert_eq!(&o.payload[..], b"over datagram");
    });
}

#[test]
fn rejected_subscribe() {
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        m.c.subscribe(&mut m.lo.a, ns(), "missing", Kvps::new())
            .unwrap();
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::SubscribeRequested { .. }))
        });
        let lo = &mut m.lo;
        m.s.as_mut()
            .unwrap()
            .reject_request(&mut lo.b, 0, request_error::DOES_NOT_EXIST, "no such track")
            .unwrap();
        m.run(|m| {
            m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::RequestError { .. }))
        });
        assert!(m.cev.iter().any(|e| matches!(e,
            SessionEvent::RequestError { request_id: 0, code, reason, .. }
                if *code == request_error::DOES_NOT_EXIST && reason == "no such track")));
        // The next request still works and uses the next even id.
        assert_eq!(
            m.c.subscribe(&mut m.lo.a, ns(), "other", Kvps::new())
                .unwrap(),
            2
        );
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::SubscribeRequested { request_id: 2, .. }))
        });
        assert!(m.c.is_ready());
    });
}

#[test]
fn unsubscribe_reaches_the_publisher() {
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        m.c.subscribe(&mut m.lo.a, ns(), "t", Kvps::new()).unwrap();
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::SubscribeRequested { .. }))
        });
        let lo = &mut m.lo;
        m.s.as_mut()
            .unwrap()
            .accept_subscribe(&mut lo.b, 0, 1, None, Kvps::new())
            .unwrap();
        m.run(|m| {
            m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::SubscribeOk { .. }))
        });
        m.c.unsubscribe(&mut m.lo.a, 0).unwrap();
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::Unsubscribed { request_id: 0 }))
        });
        assert_eq!(
            m.sev
                .iter()
                .filter(|e| matches!(e, SessionEvent::Unsubscribed { .. }))
                .count(),
            1
        );
    });
}

#[test]
fn publish_namespace_and_withdraw_it() {
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        let rid =
            m.c.publish_namespace(&mut m.lo.a, ns(), Kvps::new())
                .unwrap();
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::NamespacePublished { .. }))
        });
        let lo = &mut m.lo;
        m.s.as_mut()
            .unwrap()
            .accept_request(&mut lo.b, rid, Kvps::new())
            .unwrap();
        m.run(|m| {
            m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::RequestOk { .. }))
        });
        m.c.publish_namespace_done(&mut m.lo.a, rid).unwrap();
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::NamespaceDone { .. }))
        });
    });
}

#[test]
fn server_subscribes_to_the_client() {
    // A relay subscribes to a publishing client: server-side request ids are odd.
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        let lo = &mut m.lo;
        let rid =
            m.s.as_mut()
                .unwrap()
                .subscribe(&mut lo.b, ns(), "cam", Kvps::new())
                .unwrap();
        assert_eq!(rid, 1);
        m.run(|m| {
            m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::SubscribeRequested { request_id: 1, .. }))
        });
        m.c.accept_subscribe(&mut m.lo.a, 1, 42, None, Kvps::new())
            .unwrap();
        let st =
            m.c.open_subgroup(&mut m.lo.a, &SubgroupHeader::new(42, 0, 0, 0))
                .unwrap();
        m.c.write_object(&mut m.lo.a, st, 0, &Kvps::new(), b"frame")
            .unwrap();
        m.c.close_subgroup(&mut m.lo.a, st).unwrap();
        m.run(|m| !objects(&m.sev).is_empty());
        let o = &objects(&m.sev)[0];
        assert_eq!(
            (o.track_alias, o.request_id, &o.payload[..]),
            (42, Some(1), &b"frame"[..])
        );
    });
}

#[test]
fn publish_pushes_a_track() {
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        let rid =
            m.c.publish(&mut m.lo.a, ns(), "push", 11, Kvps::new())
                .unwrap();
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::PublishRequested { .. }))
        });
        assert!(m.sev.iter().any(|e| matches!(e, SessionEvent::PublishRequested { track_alias: 11, name, .. } if name == b"push")));
        let lo = &mut m.lo;
        m.s.as_mut()
            .unwrap()
            .accept_publish(&mut lo.b, rid, Kvps::new())
            .unwrap();
        m.run(|m| {
            m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::PublishOk { .. }))
        });
        let st =
            m.c.open_subgroup(&mut m.lo.a, &SubgroupHeader::new(11, 2, 0, 0))
                .unwrap();
        m.c.write_object(&mut m.lo.a, st, 0, &Kvps::new(), b"pushed")
            .unwrap();
        m.c.close_subgroup(&mut m.lo.a, st).unwrap();
        m.run(|m| !objects(&m.sev).is_empty());
        assert_eq!(objects(&m.sev)[0].request_id, Some(rid));
    });
}

#[test]
fn goaway_and_close() {
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        let lo = &mut m.lo;
        m.s.as_mut()
            .unwrap()
            .go_away(&mut lo.b, b"moqt://elsewhere")
            .unwrap();
        m.run(|m| {
            m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::GoAway { .. }))
        });
        let now = m.lo.now;
        m.c.close(&mut m.lo.a, now, 0, "bye");
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::Closed { .. }))
        });
        assert!(m.c.is_closed());
        assert!(m.s().is_closed());
    });
}

#[test]
fn webtransport_server_can_refuse_the_session() {
    for (cb, sb) in backend_pairs() {
        let mut m = Moq::start(cb, sb, Mode::WebTransport, "/refuse");
        m.run(|m| m.c.is_closed());
        assert!(m.s().is_closed());
        assert!(!m
            .cev
            .iter()
            .any(|e| matches!(e, SessionEvent::Ready { .. })));
    }
}

/// A raw-QUIC client written by hand, to send what `Session` never would.
struct Raw {
    lo: moqqy::quic::loopback::Loopback,
    ch: moqqy::quic::ConnectionHandle,
    s: Option<Session>,
    sev: Vec<SessionEvent>,
}

impl Raw {
    fn new(cb: Backend, sb: Backend) -> Raw {
        let (lo, ch) = pair(cb, sb, &[ALPN], &[ALPN]);
        let mut r = Raw {
            lo,
            ch,
            s: None,
            sev: Vec::new(),
        };
        r.run(|r| r.s.is_some() && r.lo.a.poll_timeout().is_some());
        // Our SETUP.
        let ctl =
            r.lo.a
                .open_stream(r.ch, moqqy::quic::Dir::Uni)
                .unwrap()
                .unwrap();
        let mut buf = Vec::new();
        moqqy::message::Setup::default().encode(&mut buf).unwrap();
        r.lo.a.write(r.ch, ctl, &buf, false).unwrap();
        r.run(|r| r.s.as_ref().is_some_and(|s| s.is_ready()));
        r
    }

    fn pump(&mut self) {
        while self.lo.a.poll_event().is_some() {}
        while let Some((h, e)) = self.lo.b.poll_event() {
            if matches!(e, Event::Accepted { .. }) {
                self.s = Some(Session::server(Transport::quic(h)));
            }
            if let Some(s) = &mut self.s {
                s.handle(&mut self.lo.b, self.lo.now, h, &e);
                while let Some(e) = s.poll_event() {
                    self.sev.push(e);
                }
            }
        }
    }

    fn run(&mut self, mut done: impl FnMut(&mut Raw) -> bool) {
        let started = std::time::Instant::now();
        loop {
            self.pump();
            if done(self) {
                return;
            }
            assert!(
                started.elapsed() < std::time::Duration::from_secs(8),
                "ran too long: {:?}",
                self.sev
            );
            if !self.lo.step() {
                self.pump();
                assert!(done(self), "went idle: {:?}", self.sev);
                return;
            }
        }
    }

    fn request(&mut self, msg: moqqy::message::Message) -> moqqy::quic::StreamId {
        let id = self
            .lo
            .a
            .open_stream(self.ch, moqqy::quic::Dir::Bi)
            .unwrap()
            .unwrap();
        self.lo
            .a
            .write(self.ch, id, &msg.to_vec().unwrap(), false)
            .unwrap();
        id
    }

    /// Reads whatever arrived on `id`.
    fn read(&mut self, id: moqqy::quic::StreamId) -> Vec<u8> {
        let mut out = Vec::new();
        let mut buf = [0u8; 1024];
        while let Ok(moqqy::quic::Read::Data(n)) = self.lo.a.read(self.ch, id, &mut buf) {
            out.extend_from_slice(&buf[..n]);
        }
        out
    }
}

#[test]
fn a_fetch_reaches_the_application_and_can_be_refused() {
    use moqqy::message::{Fetch, FetchKind, Message};
    for (cb, sb) in backend_pairs() {
        let mut r = Raw::new(cb, sb);
        let kind = FetchKind::Standalone {
            namespace: ns(),
            name: b"t".to_vec(),
            start: Location::new(0, 0),
            end: Location::new(1, 0),
        };
        let id = r.request(Message::Fetch(Fetch {
            request_id: 0,
            kind: kind.clone(),
            params: Kvps::new(),
        }));
        r.run(|r| {
            r.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::FetchRequested { .. }))
        });
        assert!(r.sev.iter().any(|e| matches!(
            e,
            SessionEvent::FetchRequested { request_id: 0, kind: k, .. } if *k == kind
        )));
        let s = r.s.as_mut().unwrap();
        s.reject_request(&mut r.lo.b, 0, request_error::NOT_SUPPORTED, "no")
            .unwrap();
        let mut got = Vec::new();
        r.run(|r| {
            got.extend(r.read(id));
            Message::parse(&got).unwrap().is_some()
        });
        match Message::parse(&got).unwrap().unwrap().0 {
            Message::RequestError(e) => assert_eq!(e.error_code, request_error::NOT_SUPPORTED),
            m => panic!("got {m:?}"),
        }
        assert!(r.s.as_ref().unwrap().is_ready(), "the session carries on");
    }
}

#[test]
fn wrong_request_id_parity_closes_the_session() {
    use moqqy::message::{Message, Subscribe};
    for (cb, sb) in backend_pairs() {
        let mut r = Raw::new(cb, sb);
        // Client request ids are even; 1 belongs to the server.
        r.request(Message::Subscribe(Subscribe {
            request_id: 1,
            namespace: ns(),
            name: b"t".to_vec(),
            params: Kvps::new(),
        }));
        r.run(|r| r.s.as_ref().unwrap().is_closed());
        assert!(r
            .sev
            .iter()
            .any(|e| matches!(e, SessionEvent::Closed { reason } if reason.contains("parity"))));
    }
}

#[test]
fn objects_sent_before_publish_done_keep_their_subscription() {
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        let rid = m.c.subscribe(&mut m.lo.a, ns(), "t", Kvps::new()).unwrap();
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::SubscribeRequested { .. }))
        });
        let lo = &mut m.lo;
        let s = m.s.as_mut().unwrap();
        s.accept_subscribe(&mut lo.b, rid, 9, None, Kvps::new())
            .unwrap();
        m.run(|m| {
            m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::SubscribeOk { .. }))
        });
        // A big last object, then PUBLISH_DONE straight away: the end of the
        // data is still on its way when the request stream says done.
        let big = vec![7u8; 6_000_000];
        let lo = &mut m.lo;
        let s = m.s.as_mut().unwrap();
        let st = s
            .open_subgroup(&mut lo.b, &SubgroupHeader::new(9, 0, 0, 10))
            .unwrap();
        s.write_object(&mut lo.b, st, 0, &Kvps::new(), &big)
            .unwrap();
        s.close_subgroup(&mut lo.b, st).unwrap();
        s.publish_done(&mut lo.b, rid, publish_done::TRACK_ENDED, 1, "done")
            .unwrap();
        m.run(|m| {
            m.client_objects().len() == 1
                && m.cev
                    .iter()
                    .any(|e| matches!(e, SessionEvent::PublishDone { .. }))
        });
        let o = &m.client_objects()[0];
        assert_eq!(o.payload.len(), big.len());
        assert_eq!(o.request_id, Some(rid), "object lost its subscription");
        let done_at = m
            .cev
            .iter()
            .position(|e| matches!(e, SessionEvent::PublishDone { .. }))
            .unwrap();
        let obj_at = m
            .cev
            .iter()
            .position(|e| matches!(e, SessionEvent::Object(_)))
            .unwrap();
        assert!(
            obj_at < done_at,
            "PUBLISH_DONE came before the object it counted"
        );
    });
}

#[test]
fn publish_done_ends_a_pushed_track() {
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        let rid =
            m.c.publish(&mut m.lo.a, ns(), "push", 12, Kvps::new())
                .unwrap();
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::PublishRequested { .. }))
        });
        let lo = &mut m.lo;
        m.s.as_mut()
            .unwrap()
            .accept_publish(&mut lo.b, rid, Kvps::new())
            .unwrap();
        m.run(|m| {
            m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::PublishOk { .. }))
        });
        let st =
            m.c.open_subgroup(&mut m.lo.a, &SubgroupHeader::new(12, 0, 0, 0))
                .unwrap();
        m.c.write_object(&mut m.lo.a, st, 0, &Kvps::new(), b"last")
            .unwrap();
        m.c.close_subgroup(&mut m.lo.a, st).unwrap();
        m.c.publish_done(&mut m.lo.a, rid, publish_done::TRACK_ENDED, 1, "bye")
            .unwrap();
        m.run(|m| {
            m.sev.iter().any(|e| {
                matches!(
                    e,
                    SessionEvent::PublishDone { .. } | SessionEvent::Closed { .. }
                )
            })
        });
        assert!(
            m.sev.iter().any(|e| matches!(e, SessionEvent::PublishDone { request_id, stream_count: 1, .. } if *request_id == rid)),
            "server: {:?}", m.sev
        );
        assert!(!m.s().is_closed(), "PUBLISH_DONE closed the session");
        assert_eq!(objects(&m.sev)[0].request_id, Some(rid));
    });
}

#[test]
fn subscriber_can_unsubscribe_from_a_pushed_track() {
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        let rid =
            m.c.publish(&mut m.lo.a, ns(), "push", 13, Kvps::new())
                .unwrap();
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::PublishRequested { .. }))
        });
        let lo = &mut m.lo;
        m.s.as_mut()
            .unwrap()
            .accept_publish(&mut lo.b, rid, Kvps::new())
            .unwrap();
        m.run(|m| {
            m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::PublishOk { .. }))
        });
        let lo = &mut m.lo;
        m.s.as_mut().unwrap().unsubscribe(&mut lo.b, rid).unwrap();
        m.run(|m| {
            m.cev.iter().any(|e| {
                matches!(
                    e,
                    SessionEvent::Unsubscribed { .. } | SessionEvent::Closed { .. }
                )
            })
        });
        assert!(
            m.cev.iter().any(
                |e| matches!(e, SessionEvent::Unsubscribed { request_id } if *request_id == rid)
            ),
            "client: {:?}",
            m.cev
        );
        assert!(!m.c.is_closed());
    });
}

#[test]
fn publish_done_with_a_wrong_stream_count_still_ends() {
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        let rid = m.c.subscribe(&mut m.lo.a, ns(), "t", Kvps::new()).unwrap();
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::SubscribeRequested { .. }))
        });
        let lo = &mut m.lo;
        let s = m.s.as_mut().unwrap();
        s.accept_subscribe(&mut lo.b, rid, 9, None, Kvps::new())
            .unwrap();
        // One stream sent, three counted: the subscriber waits a little
        // for the other two, then gives up on them.
        let st = s
            .open_subgroup(&mut lo.b, &SubgroupHeader::new(9, 0, 0, 10))
            .unwrap();
        s.write_object(&mut lo.b, st, 0, &Kvps::new(), b"only")
            .unwrap();
        s.close_subgroup(&mut lo.b, st).unwrap();
        s.publish_done(&mut lo.b, rid, publish_done::TRACK_ENDED, 3, "done")
            .unwrap();
        m.run(|m| m.client_objects().len() == 1 && m.c.poll_timeout().is_some());
        let deadline = m.c.poll_timeout().unwrap();
        m.c.handle_timeout(deadline - std::time::Duration::from_millis(1));
        assert!(m.c.poll_event().is_none());
        // The peer sends nothing else. The session timer alone must wake us.
        m.c.handle_timeout(deadline);
        assert!(
            matches!(m.c.poll_event(), Some(SessionEvent::PublishDone { request_id, .. }) if request_id == rid)
        );
        assert!(m.c.poll_timeout().is_none());
        assert!(!m.c.is_closed());
    });
}

#[test]
fn namespace_subscriber_hears_namespaces_come_and_go() {
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        let rid =
            m.c.subscribe_namespace(&mut m.lo.a, ns(), Kvps::new())
                .unwrap();
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::NamespaceSubscribeRequested { .. }))
        });
        let room = TrackNamespace::from_path("room");
        let lo = &mut m.lo;
        let s = m.s.as_mut().unwrap();
        s.accept_request(&mut lo.b, rid, Kvps::new()).unwrap();
        s.send_namespace(&mut lo.b, rid, room.clone()).unwrap();
        s.send_namespace_done(&mut lo.b, rid, room.clone()).unwrap();
        m.run(|m| {
            m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::NamespaceRemoved { .. }))
        });
        let got: Vec<_> = m
            .cev
            .iter()
            .filter(|e| {
                matches!(
                    e,
                    SessionEvent::RequestOk { .. }
                        | SessionEvent::NamespaceAdded { .. }
                        | SessionEvent::NamespaceRemoved { .. }
                )
            })
            .cloned()
            .collect();
        assert_eq!(
            got,
            vec![
                SessionEvent::RequestOk {
                    request_id: rid,
                    params: Kvps::new(),
                    track_properties: Kvps::new(),
                },
                SessionEvent::NamespaceAdded {
                    request_id: rid,
                    suffix: room.clone(),
                },
                SessionEvent::NamespaceRemoved {
                    request_id: rid,
                    suffix: room,
                },
            ]
        );
        // Cancelling the namespace subscription reaches the publisher.
        m.c.cancel_request(&mut m.lo.a, rid).unwrap();
        m.run(|m| {
            m.sev.iter().any(
                |e| matches!(e, SessionEvent::RequestClosed { request_id } if *request_id == rid),
            )
        });
        assert!(!m.c.is_closed());
        assert!(!m.s.as_ref().unwrap().is_closed());
    });
}

#[test]
fn publish_answered_with_request_ok_is_accepted() {
    // Draft-18 makes PUBLISH_OK an alias of REQUEST_OK; peers send either.
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        let rid =
            m.c.publish(&mut m.lo.a, ns(), "push", 7, Kvps::new())
                .unwrap();
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::PublishRequested { .. }))
        });
        let lo = &mut m.lo;
        m.s.as_mut()
            .unwrap()
            .accept_request(&mut lo.b, rid, Kvps::new())
            .unwrap();
        m.run(|m| {
            m.cev.iter().any(
                |e| matches!(e, SessionEvent::PublishOk { request_id, .. } if *request_id == rid),
            )
        });
        assert!(!m.c.is_closed());
    });
}

#[test]
fn fetch_round_trip_in_descending_order_and_cancel() {
    use moqqy::data::{FetchObject, FetchRecord};
    use moqqy::message::{FetchKind, GroupOrder};
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        let kind = FetchKind::Standalone {
            namespace: ns(),
            name: b"t".to_vec(),
            start: Location::new(0, 0),
            end: Location::new(3, 0),
        };
        let mut params = Kvps::new();
        params.set_int(moqqy::coding::param::GROUP_ORDER, 2);
        let rid = m.c.fetch(&mut m.lo.a, kind.clone(), params).unwrap();
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::FetchRequested { .. }))
        });
        let lo = &mut m.lo;
        let s = m.s.as_mut().unwrap();
        s.accept_fetch(&mut lo.b, rid, true, Location::new(2, 1), Kvps::new())
            .unwrap();
        s.open_fetch(&mut lo.b, rid, GroupOrder::Descending)
            .unwrap();
        let object = |g: u64, o: u64| {
            FetchRecord::Object(FetchObject {
                group_id: g,
                subgroup_id: Some(0),
                object_id: o,
                publisher_priority: 5,
                properties: Kvps::new(),
                payload_len: 0,
            })
        };
        // Descending: group 2, then 1 (whose first object is gone), then 0.
        s.write_fetch(&mut lo.b, rid, &object(2, 0), b"two")
            .unwrap();
        s.write_fetch(
            &mut lo.b,
            rid,
            &FetchRecord::NotExist {
                end: Location::new(1, 0),
            },
            &[],
        )
        .unwrap();
        s.write_fetch(&mut lo.b, rid, &object(1, 1), b"").unwrap();
        s.write_fetch(&mut lo.b, rid, &object(0, 0), b"zero")
            .unwrap();
        s.finish_fetch(&mut lo.b, rid).unwrap();
        m.run(|m| {
            m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::FetchDone { .. }))
                && m.cev
                    .iter()
                    .any(|e| matches!(e, SessionEvent::FetchOk { .. }))
        });
        let got: Vec<String> = m
            .cev
            .iter()
            .filter_map(|e| match e {
                SessionEvent::FetchObject(o) => Some(format!(
                    "{}/{} {}",
                    o.group_id,
                    o.object_id,
                    String::from_utf8_lossy(&o.payload)
                )),
                SessionEvent::FetchSkipped { end, unknown, .. } => {
                    Some(format!("skip {}/{} {unknown}", end.group, end.object))
                }
                SessionEvent::FetchOk {
                    end_of_track,
                    end_location,
                    ..
                } => Some(format!(
                    "ok {}/{} {end_of_track}",
                    end_location.group, end_location.object
                )),
                SessionEvent::FetchDone { complete, .. } => Some(format!("done {complete}")),
                _ => None,
            })
            .collect();
        let mut sorted = got.clone();
        // FETCH_OK and the objects travel on different streams.
        sorted.retain(|g| !g.starts_with("ok"));
        assert_eq!(
            sorted,
            ["2/0 two", "skip 1/0 false", "1/1 ", "0/0 zero", "done true"]
        );
        assert!(got.contains(&"ok 2/1 true".to_string()));
        assert!(
            !m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::RequestClosed { .. })),
            "a finished FETCH ends quietly"
        );

        // A second FETCH, cancelled by the subscriber before its answer:
        // the publisher hears it, and the response it then starts is
        // dropped.
        let rid2 = m.c.fetch(&mut m.lo.a, kind, Kvps::new()).unwrap();
        m.run(|m| {
            m.sev.iter().any(
                |e| matches!(e, SessionEvent::FetchRequested { request_id, .. } if *request_id == rid2),
            )
        });
        m.c.cancel_request(&mut m.lo.a, rid2).unwrap();
        m.run(|m| {
            m.sev.iter().any(
                |e| matches!(e, SessionEvent::RequestClosed { request_id } if *request_id == rid2),
            )
        });
        let lo = &mut m.lo;
        let s = m.s.as_mut().unwrap();
        assert!(s
            .open_fetch(&mut lo.b, rid2, GroupOrder::Ascending)
            .is_err());
        assert!(m.c.is_ready() && m.s.as_ref().unwrap().is_ready());
    });
}

#[test]
fn stalled_subgroup_streams_have_bounded_backlogs() {
    use moqqy::session::{SessionError, MAX_SESSION_BACKLOG, MAX_STREAM_BACKLOG};
    for (cb, sb) in backend_pairs() {
        for mode in [Mode::Quic, Mode::WebTransport] {
            let mut m = Moq::new(cb, sb, mode);
            let payload = Bytes::from(vec![0; 1024 * 1024]);
            let mut total = 0;
            for group in 0..6 {
                let st =
                    m.c.open_subgroup(&mut m.lo.a, &SubgroupHeader::new(1, group, 0, 128))
                        .unwrap();
                let oversized = Bytes::from(vec![0; MAX_STREAM_BACKLOG + 1]);
                assert_eq!(
                    m.c.write_object_bytes(&mut m.lo.a, st, 0, &Kvps::new(), oversized),
                    Err(SessionError::Backpressure)
                );
                // The rejected write must not consume object id zero.
                let mut blocked = false;
                for id in 0..40 {
                    match m
                        .c
                        .write_object_bytes(&mut m.lo.a, st, id, &Kvps::new(), payload.clone())
                    {
                        Ok(()) => {}
                        Err(SessionError::Backpressure) => {
                            blocked = true;
                            break;
                        }
                        Err(e) => panic!("unexpected error: {e}"),
                    }
                }
                assert!(blocked);
                assert!(m.c.buffered(st) <= MAX_STREAM_BACKLOG);
                total += m.c.buffered(st);
            }
            assert!(
                !payload.is_unique(),
                "queued subscribers should share payload storage"
            );
            assert_eq!(m.c.buffered_total(), total);
            assert!(total <= MAX_SESSION_BACKLOG);
            assert!(total > MAX_SESSION_BACKLOG - 2 * payload.len());
        }
    }
}

#[test]
fn total_backlog_decreases_as_partial_writes_drain() {
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        assert_eq!(m.c.buffered_total(), 0);
        let payload = Bytes::from(vec![1; 1024 * 1024]);
        let st =
            m.c.open_subgroup(&mut m.lo.a, &SubgroupHeader::new(1, 0, 0, 128))
                .unwrap();
        for id in 0..8 {
            m.c.write_object_bytes(&mut m.lo.a, st, id, &Kvps::new(), payload.clone())
                .unwrap();
        }
        let queued = m.c.buffered(st);
        assert!(queued > 0);
        assert_eq!(m.c.buffered_total(), queued);
        m.c.close_subgroup(&mut m.lo.a, st).unwrap();
        m.run(|m| m.c.buffered_total() == 0);
        assert_eq!(m.c.buffered(st), 0);
        // A new stream must still have its full budget after the FIN cleanup.
        let next =
            m.c.open_subgroup(&mut m.lo.a, &SubgroupHeader::new(1, 1, 0, 128))
                .unwrap();
        m.c.write_object_bytes(&mut m.lo.a, next, 0, &Kvps::new(), payload)
            .unwrap();
        assert_eq!(m.c.buffered_total(), m.c.buffered(next));
    });
}

#[test]
fn peer_stop_releases_only_the_stopped_streams_backlog() {
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        let st =
            m.c.open_subgroup(&mut m.lo.a, &SubgroupHeader::new(1, 0, 0, 128))
                .unwrap();
        m.c.write_object(&mut m.lo.a, st, 0, &Kvps::new(), b"start")
            .unwrap();
        let payload = Bytes::from(vec![1; 1024 * 1024]);
        for id in 1..9 {
            m.c.write_object_bytes(&mut m.lo.a, st, id, &Kvps::new(), payload.clone())
                .unwrap();
        }
        let other =
            m.c.open_subgroup(&mut m.lo.a, &SubgroupHeader::new(1, 1, 0, 128))
                .unwrap();
        m.c.write_object_bytes(&mut m.lo.a, other, 0, &Kvps::new(), payload)
            .unwrap();
        m.run(|m| {
            m.sev.iter().any(
                |e| matches!(e, SessionEvent::Object(o) if o.group_id == 0 && o.object_id == 0),
            )
        });
        assert!(m.c.buffered(st) > 0);
        let peer = m.s.as_ref().unwrap().connection();
        m.lo.b.stop(peer, st, 1).unwrap();
        m.run(|m| m.c.buffered(st) == 0);
        assert_eq!(m.c.buffered_total(), m.c.buffered(other));
        assert_eq!(
            m.c.write_object(&mut m.lo.a, st, 9, &Kvps::new(), b"stopped"),
            Err(moqqy::session::SessionError::UnknownStream)
        );
        m.run(|m| m.c.buffered_total() == 0);
    });
}

/// Every request the server answers and ends (here REQUEST_ERROR, which
/// closes the server's side) must give the client its stream credit back
/// once the client ends its side too. Otherwise a long-lived session runs
/// out of bidirectional streams after `max_bidi_streams` requests.
#[test]
fn ended_requests_return_their_stream_credit() {
    each(|cb, sb, mode| {
        let mut m = Moq::new(cb, sb, mode);
        // More requests than the default limit of 256 open bidi streams.
        for i in 0..300u64 {
            let rid =
                m.c.subscribe(&mut m.lo.a, ns(), "missing", Kvps::new())
                    .unwrap_or_else(|e| panic!("request {i}: {e}"));
            m.run(|m| {
                m.sev.iter().any(
                    |e| matches!(e, SessionEvent::SubscribeRequested { request_id, .. } if *request_id == rid),
                )
            });
            let lo = &mut m.lo;
            m.s.as_mut()
                .unwrap()
                .reject_request(&mut lo.b, rid, request_error::DOES_NOT_EXIST, "no")
                .unwrap();
            m.run(|m| {
                m.cev.iter().any(
                    |e| matches!(e, SessionEvent::RequestError { request_id, .. } if *request_id == rid),
                )
            });
            m.cev.clear();
            m.sev.clear();
        }
        // Both sides are left with their two control streams and nothing
        // from the 300 requests.
        m.run(|m| m.c.tracked_streams() <= 2 && m.s.as_ref().unwrap().tracked_streams() <= 2);
        if let Transport::WebTransport(w) = m.s.as_ref().unwrap().transport() {
            assert!(
                w.tracked_streams() < 8,
                "server WebTransport keeps {} streams",
                w.tracked_streams()
            );
        }
    });
}

/// Throughput of large objects over raw QUIC, for comparing receive paths:
/// `cargo test --release -p moqqy --test session receive_throughput -- --ignored --nocapture`
#[test]
#[ignore]
fn receive_throughput() {
    for backend in Backend::all() {
        let mut m = Moq::new(backend, backend, Mode::Quic);
        let rid =
            m.c.subscribe(&mut m.lo.a, ns(), "video", Kvps::new())
                .unwrap();
        m.run(|m| {
            m.sev
                .iter()
                .any(|e| matches!(e, SessionEvent::SubscribeRequested { .. }))
        });
        let lo = &mut m.lo;
        m.s.as_mut()
            .unwrap()
            .accept_subscribe(&mut lo.b, rid, 1, None, Kvps::new())
            .unwrap();
        m.run(|m| {
            m.cev
                .iter()
                .any(|e| matches!(e, SessionEvent::SubscribeOk { .. }))
        });
        let lo = &mut m.lo;
        let st =
            m.s.as_mut()
                .unwrap()
                .open_subgroup(&mut lo.b, &SubgroupHeader::new(1, 0, 0, 128))
                .unwrap();
        let payload = Bytes::from(vec![0xab; 256 * 1024]);
        let (total, mut sent, mut got) = (200u64, 0u64, 0u64);
        let started = std::time::Instant::now();
        while got < total {
            while sent < total {
                let lo = &mut m.lo;
                match m.s.as_mut().unwrap().write_object_bytes(
                    &mut lo.b,
                    st,
                    sent,
                    &Kvps::new(),
                    payload.clone(),
                ) {
                    Ok(()) => sent += 1,
                    Err(_) => break,
                }
            }
            m.pump();
            got += m
                .cev
                .iter()
                .filter(|e| matches!(e, SessionEvent::Object(_)))
                .count() as u64;
            m.cev.clear();
            m.lo.step();
        }
        let secs = started.elapsed().as_secs_f64();
        eprintln!(
            "{backend:?}: {:.0} MB/s",
            (total * payload.len() as u64) as f64 / secs / 1e6
        );
    }
}
