use super::*;
use crate::coding::{param, property, setup_option, Value};

fn params() -> Kvps {
    let mut p = Kvps::new();
    p.set_int(param::SUBSCRIBER_PRIORITY, 128);
    p.set_int(param::FORWARD, 1);
    p.set_subscription_filter(SubscriptionFilter::LargestObject);
    p.set_bytes(param::AUTHORIZATION_TOKEN, b"tok".to_vec());
    p
}

fn props() -> Kvps {
    let mut p = Kvps::new();
    p.set_int(property::DEFAULT_PUBLISHER_PRIORITY, 7);
    p
}

fn all_messages() -> Vec<Message> {
    let ns = TrackNamespace::from_path("moqqy/clock");
    vec![
        Message::Subscribe(Subscribe {
            request_id: 0,
            namespace: ns.clone(),
            name: b"seconds".to_vec(),
            params: params(),
        }),
        Message::SubscribeOk(SubscribeOk {
            track_alias: 9,
            params: Kvps::new(),
            track_properties: props(),
        }),
        Message::RequestOk(RequestOk::default()),
        Message::RequestOk(RequestOk {
            params: params(),
            track_properties: props(),
        }),
        Message::RequestError(RequestError {
            error_code: request_error::DOES_NOT_EXIST,
            retry_interval: 0,
            reason: Reason::new("no such track"),
        }),
        Message::PublishDone(PublishDone {
            status_code: publish_done::TRACK_ENDED,
            stream_count: 12,
            reason: Reason::new("bye"),
        }),
        Message::Unsubscribe,
        Message::PublishNamespace(PublishNamespace {
            request_id: 2,
            namespace: ns.clone(),
            params: Kvps::new(),
        }),
        Message::PublishNamespaceDone,
        Message::TrackStatus(TrackStatus {
            request_id: 4,
            namespace: ns.clone(),
            name: b"seconds".to_vec(),
            params: Kvps::new(),
        }),
        Message::Publish(Publish {
            request_id: 6,
            namespace: ns.clone(),
            name: b"seconds".to_vec(),
            track_alias: 3,
            params: Kvps::new(),
            track_properties: props(),
        }),
        Message::PublishOk(PublishOk { params: params() }),
        Message::Fetch(Fetch {
            request_id: 8,
            kind: FetchKind::Standalone {
                namespace: ns.clone(),
                name: b"seconds".to_vec(),
                start: Location::new(1, 0),
                end: Location::new(5, 0),
            },
            params: Kvps::new(),
        }),
        Message::Fetch(Fetch {
            request_id: 10,
            kind: FetchKind::RelativeJoining {
                joining_request_id: 0,
                joining_start: 2,
            },
            params: Kvps::new(),
        }),
        Message::Fetch(Fetch {
            request_id: 12,
            kind: FetchKind::AbsoluteJoining {
                joining_request_id: 0,
                joining_start: 40,
            },
            params: Kvps::new(),
        }),
        Message::FetchOk(FetchOk {
            end_of_track: true,
            end_location: Location::new(5, 3),
            params: Kvps::new(),
            track_properties: Kvps::new(),
        }),
        Message::SubscribeNamespace(SubscribeNamespace {
            request_id: 14,
            prefix: TrackNamespace(vec![]),
            params: Kvps::new(),
        }),
        Message::SubscribeTracks(SubscribeTracks {
            request_id: 16,
            prefix: ns.clone(),
            params: Kvps::new(),
        }),
        Message::Namespace(Namespace {
            suffix: TrackNamespace::from_path("clock"),
        }),
        Message::NamespaceDone(NamespaceDone {
            suffix: TrackNamespace(vec![]),
        }),
        Message::PublishBlocked(PublishBlocked {
            suffix: TrackNamespace::from_path("a"),
            name: b"t".to_vec(),
        }),
        Message::RequestUpdate(RequestUpdate {
            request_id: 18,
            params: params(),
        }),
        Message::GoAway(GoAway {
            uri: b"moqt://elsewhere.example/".to_vec(),
        }),
    ]
}

#[test]
fn every_message_round_trips() {
    for msg in all_messages() {
        let bytes = msg.to_vec().unwrap();
        let (back, used) = Message::parse(&bytes).unwrap().unwrap();
        assert_eq!(back, msg, "{}", msg.name());
        assert_eq!(used, bytes.len());
        assert_eq!(back.type_id(), msg.type_id());
    }
}

#[test]
fn partial_frames_wait_for_more() {
    for msg in all_messages() {
        let bytes = msg.to_vec().unwrap();
        for cut in 0..bytes.len() {
            assert_eq!(
                Message::parse(&bytes[..cut]).unwrap(),
                None,
                "{} cut at {cut}",
                msg.name()
            );
        }
    }
}

#[test]
fn back_to_back_frames() {
    let msgs = all_messages();
    let mut stream = Vec::new();
    for m in &msgs {
        m.encode(&mut stream).unwrap();
    }
    let mut at = 0;
    for m in &msgs {
        let (back, used) = Message::parse(&stream[at..]).unwrap().unwrap();
        assert_eq!(&back, m);
        at += used;
    }
    assert_eq!(at, stream.len());
}

#[test]
fn responses_omit_request_id() {
    // REQUEST_OK with no params: type 0x07, length 1, params count 0.
    assert_eq!(
        Message::RequestOk(RequestOk::default()).to_vec().unwrap(),
        [0x07, 0x00, 0x01, 0x00]
    );
    // UNSUBSCRIBE and PUBLISH_NAMESPACE_DONE carry nothing on their stream.
    assert_eq!(Message::Unsubscribe.to_vec().unwrap(), [0x0a, 0x00, 0x00]);
    assert_eq!(
        Message::PublishNamespaceDone.to_vec().unwrap(),
        [0x09, 0x00, 0x00]
    );
}

#[test]
fn subscribe_golden_bytes() {
    let mut p = Kvps::new();
    p.set_int(param::SUBSCRIBER_PRIORITY, 128);
    let msg = Message::Subscribe(Subscribe {
        request_id: 0,
        namespace: TrackNamespace::from_path("a/b"),
        name: b"t".to_vec(),
        params: p,
    });
    let expect = [
        0x03, 0x00, 0x0b, // type, length
        0x00, // request id
        0x02, 0x01, b'a', 0x01, b'b', // namespace
        0x01, b't', // name
        0x01, 0x20, 0x80, // one param: priority 128 as a raw byte
    ];
    assert_eq!(msg.to_vec().unwrap(), expect);
}

#[test]
fn setup_golden_bytes_and_round_trip() {
    let mut options = Kvps::new();
    options.set_bytes(setup_option::PATH, b"/x".to_vec());
    let setup = Setup { options };
    let mut v = Vec::new();
    setup.encode(&mut v).unwrap();
    assert_eq!(v, [0xAF, 0x00, 0x00, 0x04, 0x01, 0x02, b'/', b'x']);
    assert_eq!(Setup::parse(&v).unwrap(), Some((setup, v.len())));

    // An empty server SETUP.
    let mut e = Vec::new();
    Setup::default().encode(&mut e).unwrap();
    assert_eq!(e, [0xAF, 0x00, 0x00, 0x00]);
    assert_eq!(Setup::parse(&e[..3]).unwrap(), None);
}

#[test]
fn setup_rejects_other_types() {
    let bytes = Message::Unsubscribe.to_vec().unwrap();
    assert_eq!(Setup::parse(&bytes), Err(DecodeError::UnknownMessage(0x0a)));
}

#[test]
fn unknown_type_is_an_error() {
    assert_eq!(
        Message::parse(&[0x3f, 0x00, 0x00]),
        Err(DecodeError::UnknownMessage(0x3f))
    );
}

#[test]
fn length_mismatches_are_malformed() {
    // UNSUBSCRIBE with a stray payload byte.
    assert!(matches!(
        Message::parse(&[0x0a, 0x00, 0x01, 0x00]),
        Err(DecodeError::Invalid(_))
    ));
    // REQUEST_ERROR whose payload ends early.
    assert!(matches!(
        Message::parse(&[0x05, 0x00, 0x01, 0x00]),
        Err(DecodeError::Invalid(_))
    ));
}

#[test]
fn bad_fetch_type_and_flag() {
    assert!(matches!(
        Message::parse(&[0x16, 0x00, 0x03, 0x00, 0x04, 0x00]),
        Err(DecodeError::Invalid(_))
    ));
    assert!(matches!(
        Message::parse(&[0x18, 0x00, 0x04, 0x02, 0x00, 0x00, 0x00]),
        Err(DecodeError::Invalid(_))
    ));
}

#[test]
fn subscribe_needs_a_namespace_field() {
    // Namespace with zero fields is not allowed in SUBSCRIBE.
    assert!(Message::parse(&[0x03, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00]).is_err());
}

#[test]
fn full_track_name_limit() {
    let msg = Message::Subscribe(Subscribe {
        request_id: 0,
        namespace: TrackNamespace(vec![vec![b'a'; 3000]]),
        name: vec![b'b'; 2000],
        params: Kvps::new(),
    });
    let bytes = msg.to_vec().unwrap();
    assert!(matches!(
        Message::parse(&bytes),
        Err(DecodeError::Invalid(_))
    ));
}

#[test]
fn filters_round_trip() {
    for f in [
        SubscriptionFilter::NextGroupStart,
        SubscriptionFilter::LargestObject,
        SubscriptionFilter::AbsoluteStart(Location::new(3, 1)),
        SubscriptionFilter::AbsoluteRange {
            start: Location::new(3, 1),
            end_group: 9,
        },
    ] {
        let mut p = Kvps::new();
        p.set_subscription_filter(f);
        assert_eq!(p.subscription_filter().unwrap(), Some(f));
    }
    assert!(SubscriptionFilter::from_bytes(&[4, 5, 0, 2]).is_err());
    assert!(SubscriptionFilter::from_bytes(&[9]).is_err());
}

#[test]
fn largest_object_param() {
    let mut p = Kvps::new();
    p.set_largest_object(Location::new(7, 300));
    assert_eq!(p.largest_object().unwrap(), Some(Location::new(7, 300)));
    assert_eq!(
        p.get(param::LARGEST_OBJECT),
        Some(&Value::Bytes(vec![0x07, 0x81, 0x2c]))
    );
    assert_eq!(p.authorization_tokens().len(), 0);
}
