//! Test vectors shared with the browser library in `web/` at the repository
//! root.
//!
//! This test encodes a set of draft-18 messages and data streams with the
//! crate and compares them with `web/test/vectors.json`, which the
//! JavaScript tests (`cd web && node --test`) check against the browser
//! encoder and decoder. Both sides agreeing on these bytes is what makes
//! the web client compatible with the crate.
//!
//! After changing the wire format on purpose, rewrite the file with
//! `MOQQY_UPDATE_VECTORS=1 cargo test -p moqqy-rs --test web_vectors`.

use moqqy::coding::{
    param, property, setup_option, Encode, Kvps, Location, Reason, TrackNamespace, Value,
};
use moqqy::data::{ObjectStatus, SubgroupEncoder, SubgroupHeader, SubgroupId};
use moqqy::message::*;

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn js_str(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}

/// A key-value list in the JSON shape the JS tests read.
fn js_kvps(k: &Kvps, params: bool) -> String {
    let items: Vec<String> =
        k.0.iter()
            .map(|(key, v)| {
                let value = match v {
                    Value::Int(i) => i.to_string(),
                    Value::Bytes(b) if params && *key == param::LARGEST_OBJECT => {
                        let mut s = &b[..];
                        let l: Location = moqqy::coding::Decode::decode(&mut s).unwrap();
                        format!("{{\"location\":[{},{}]}}", l.group, l.object)
                    }
                    Value::Bytes(b) => format!("{{\"bytes\":\"{}\"}}", hex(b)),
                };
                format!("[{key},{value}]")
            })
            .collect();
    format!("[{}]", items.join(","))
}

fn js_ns(ns: &TrackNamespace) -> String {
    let fields: Vec<String> =
        ns.0.iter()
            .map(|f| js_str(std::str::from_utf8(f).unwrap()))
            .collect();
    format!("[{}]", fields.join(","))
}

fn message_case(name: &str, js: String, m: Message) -> String {
    format!(
        "{{\"name\":{},\"kind\":\"message\",\"message\":{js},\"hex\":\"{}\"}}",
        js_str(name),
        hex(&m.to_vec().unwrap())
    )
}

fn cases() -> Vec<String> {
    let mut out = Vec::new();

    // Variable-length integers, at every length boundary.
    let values: [u64; 19] = [
        0,
        37,
        127,
        128,
        15293,
        16383,
        16384,
        (1 << 21) - 1,
        1 << 21,
        (1 << 28) - 1,
        1 << 28,
        1 << 35,
        1 << 42,
        494_878_333,
        (1 << 49) + 5,
        (1 << 56) - 1,
        1 << 56,
        u64::MAX - 1,
        u64::MAX,
    ];
    for v in values {
        out.push(format!(
            "{{\"name\":\"varint {v}\",\"kind\":\"varint\",\"value\":\"{v}\",\"hex\":\"{}\"}}",
            hex(&v.to_vec().unwrap())
        ));
    }

    // SETUP.
    let mut options = Kvps::new();
    options.set_bytes(setup_option::PATH, b"/moq".to_vec());
    options.set_bytes(setup_option::MOQT_IMPLEMENTATION, b"moqqy-web/0.1".to_vec());
    let mut setup = Vec::new();
    Setup {
        options: options.clone(),
    }
    .encode(&mut setup)
    .unwrap();
    out.push(format!(
        "{{\"name\":\"setup\",\"kind\":\"setup\",\"options\":{},\"hex\":\"{}\"}}",
        js_kvps(&options, false),
        hex(&setup)
    ));

    // Subscription filters.
    for (js, f) in [
        (
            "{\"type\":\"next-group\"}".to_string(),
            SubscriptionFilter::NextGroupStart,
        ),
        (
            "{\"type\":\"largest-object\"}".to_string(),
            SubscriptionFilter::LargestObject,
        ),
        (
            "{\"type\":\"absolute-start\",\"start\":{\"group\":4,\"object\":2}}".to_string(),
            SubscriptionFilter::AbsoluteStart(Location {
                group: 4,
                object: 2,
            }),
        ),
        (
            "{\"type\":\"absolute-range\",\"start\":{\"group\":4,\"object\":2},\"endGroup\":900}"
                .to_string(),
            SubscriptionFilter::AbsoluteRange {
                start: Location {
                    group: 4,
                    object: 2,
                },
                end_group: 900,
            },
        ),
    ] {
        out.push(format!(
            "{{\"name\":\"filter\",\"kind\":\"filter\",\"filter\":{js},\"hex\":\"{}\"}}",
            hex(&f.to_bytes())
        ));
    }

    // Control messages.
    let ns = TrackNamespace::from_path("moqqy/demo/cam");
    let mut params = Kvps::new();
    params.set_subscription_filter(SubscriptionFilter::NextGroupStart);
    params.set_int(param::SUBSCRIBER_PRIORITY, 200);
    params.set_int(param::FORWARD, 0);
    out.push(message_case(
        "subscribe",
        format!(
            "{{\"type\":\"SUBSCRIBE\",\"requestId\":4,\"namespace\":{},\"name\":\"video\",\"params\":{}}}",
            js_ns(&ns),
            js_kvps(&params, true)
        ),
        Message::Subscribe(Subscribe {
            request_id: 4,
            namespace: ns.clone(),
            name: b"video".to_vec(),
            params: params.clone(),
        }),
    ));

    let mut ok_params = Kvps::new();
    ok_params.set_largest_object(Location {
        group: 3,
        object: 9,
    });
    ok_params.set_int(param::EXPIRES, 30_000);
    let mut props = Kvps::new();
    props.set_int(property::DEFAULT_PUBLISHER_PRIORITY, 128);
    out.push(message_case(
        "subscribe_ok",
        format!(
            "{{\"type\":\"SUBSCRIBE_OK\",\"trackAlias\":7,\"params\":{},\"trackProperties\":{}}}",
            js_kvps(&ok_params, true),
            js_kvps(&props, false)
        ),
        Message::SubscribeOk(SubscribeOk {
            track_alias: 7,
            params: ok_params,
            track_properties: props,
        }),
    ));

    out.push(message_case(
        "request_ok",
        "{\"type\":\"REQUEST_OK\",\"params\":[],\"trackProperties\":[]}".into(),
        Message::RequestOk(RequestOk::default()),
    ));

    out.push(message_case(
        "request_error",
        "{\"type\":\"REQUEST_ERROR\",\"code\":1,\"retryInterval\":0,\"reason\":\"unauthorized: read-only scope\"}".into(),
        Message::RequestError(RequestError {
            error_code: 1,
            retry_interval: 0,
            reason: Reason::new("unauthorized: read-only scope"),
        }),
    ));

    let mut pn_params = Kvps::new();
    pn_params.set_bytes(param::AUTHORIZATION_TOKEN, b"token".to_vec());
    out.push(message_case(
        "publish_namespace",
        format!(
            "{{\"type\":\"PUBLISH_NAMESPACE\",\"requestId\":2,\"namespace\":{},\"params\":{}}}",
            js_ns(&ns),
            js_kvps(&pn_params, true)
        ),
        Message::PublishNamespace(PublishNamespace {
            request_id: 2,
            namespace: ns.clone(),
            params: pn_params,
        }),
    ));

    out.push(message_case(
        "publish_done",
        "{\"type\":\"PUBLISH_DONE\",\"status\":2,\"streamCount\":5,\"reason\":\"track ended\"}"
            .into(),
        Message::PublishDone(PublishDone {
            status_code: 2,
            stream_count: 5,
            reason: Reason::new("track ended"),
        }),
    ));

    out.push(message_case(
        "unsubscribe",
        "{\"type\":\"UNSUBSCRIBE\"}".into(),
        Message::Unsubscribe,
    ));
    out.push(message_case(
        "publish_namespace_done",
        "{\"type\":\"PUBLISH_NAMESPACE_DONE\"}".into(),
        Message::PublishNamespaceDone,
    ));

    out.push(message_case(
        "goaway",
        format!(
            "{{\"type\":\"GOAWAY\",\"uri\":{{\"bytes\":\"{}\"}}}}",
            hex(b"https://moqqy.com/next")
        ),
        Message::GoAway(GoAway {
            uri: b"https://moqqy.com/next".to_vec(),
        }),
    ));

    let ab = TrackNamespace::from_path("a/b");
    out.push(message_case(
        "publish",
        format!(
            "{{\"type\":\"PUBLISH\",\"requestId\":6,\"namespace\":{},\"name\":\"t\",\"trackAlias\":9,\"params\":[],\"trackProperties\":[]}}",
            js_ns(&ab)
        ),
        Message::Publish(Publish {
            request_id: 6,
            namespace: ab.clone(),
            name: b"t".to_vec(),
            track_alias: 9,
            params: Kvps::new(),
            track_properties: Kvps::new(),
        }),
    ));

    out.push(message_case(
        "subscribe_namespace",
        "{\"type\":\"SUBSCRIBE_NAMESPACE\",\"requestId\":8,\"namespace\":[],\"params\":[]}".into(),
        Message::SubscribeNamespace(SubscribeNamespace {
            request_id: 8,
            prefix: TrackNamespace::default(),
            params: Kvps::new(),
        }),
    ));

    out.push(message_case(
        "track_status",
        format!(
            "{{\"type\":\"TRACK_STATUS\",\"requestId\":10,\"namespace\":{},\"name\":\"video\",\"params\":[]}}",
            js_ns(&ns)
        ),
        Message::TrackStatus(TrackStatus {
            request_id: 10,
            namespace: ns.clone(),
            name: b"video".to_vec(),
            params: Kvps::new(),
        }),
    ));

    // Subgroup streams.
    let streams: [(SubgroupHeader, &str); 3] = [
        (
            SubgroupHeader {
                track_alias: 1,
                group_id: 5,
                subgroup_id: SubgroupId::Zero,
                publisher_priority: Some(128),
                has_properties: false,
                end_of_group: false,
                first_object: false,
            },
            "{\"trackAlias\":1,\"group\":5,\"subgroup\":\"zero\",\"priority\":128,\"hasProperties\":false,\"endOfGroup\":false,\"firstObject\":false}",
        ),
        (
            SubgroupHeader {
                track_alias: 300,
                group_id: 70_000,
                subgroup_id: SubgroupId::Explicit(3),
                publisher_priority: None,
                has_properties: false,
                end_of_group: true,
                first_object: false,
            },
            "{\"trackAlias\":300,\"group\":70000,\"subgroup\":3,\"priority\":null,\"hasProperties\":false,\"endOfGroup\":true,\"firstObject\":false}",
        ),
        (
            SubgroupHeader {
                track_alias: 2,
                group_id: 0,
                subgroup_id: SubgroupId::FirstObject,
                publisher_priority: Some(7),
                has_properties: true,
                end_of_group: false,
                first_object: true,
            },
            "{\"trackAlias\":2,\"group\":0,\"subgroup\":\"first-object\",\"priority\":7,\"hasProperties\":true,\"endOfGroup\":false,\"firstObject\":true}",
        ),
    ];
    for (i, (h, js_h)) in streams.iter().enumerate() {
        let mut buf = Vec::new();
        let mut enc = SubgroupEncoder::new(h, &mut buf).unwrap();
        let mut objs = Vec::new();
        let mut props = Kvps::new();
        if h.has_properties {
            props.set_int(property::PRIOR_OBJECT_ID_GAP, 2);
        }
        let empty = Kvps::new();
        let plan: [(u64, &[u8], Option<ObjectStatus>); 3] = [
            (0, b"a", None),
            (3, b"bc", None),
            (4, b"", Some(ObjectStatus::EndOfGroup)),
        ];
        for (n, (id, payload, status)) in plan.iter().enumerate() {
            let p = if n == 0 { &props } else { &empty };
            match status {
                None => {
                    enc.object(*id, p, payload.len() as u64, &mut buf).unwrap();
                    buf.extend_from_slice(payload);
                }
                Some(s) => enc.status(*id, p, *s, &mut buf).unwrap(),
            }
            objs.push(format!(
                "{{\"id\":{id},\"payload\":\"{}\",\"properties\":{},\"status\":{}}}",
                hex(payload),
                js_kvps(p, false),
                status.map_or("null".to_string(), |s| (s as u64).to_string())
            ));
        }
        out.push(format!(
            "{{\"name\":\"subgroup stream {i}\",\"kind\":\"subgroup-stream\",\"header\":{js_h},\"objects\":[{}],\"hex\":\"{}\"}}",
            objs.join(","),
            hex(&buf)
        ));
    }
    out
}

#[test]
fn web_vectors_match() {
    let json = format!("[\n  {}\n]\n", cases().join(",\n  "));
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../web/test/vectors.json");
    if std::env::var_os("MOQQY_UPDATE_VECTORS").is_some() {
        std::fs::write(path, &json).unwrap();
        return;
    }
    let on_disk = std::fs::read_to_string(path).unwrap_or_default();
    assert!(
        on_disk == json,
        "web/test/vectors.json is out of date; run MOQQY_UPDATE_VECTORS=1 cargo test -p moqqy-rs --test web_vectors"
    );
}
