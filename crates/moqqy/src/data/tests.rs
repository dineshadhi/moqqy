use super::*;
use crate::coding::{property, Location};

fn props() -> Kvps {
    let mut p = Kvps::new();
    p.set_int(property::PRIOR_GROUP_ID_GAP, 2);
    p
}

/// Feeds `bytes` one at a time and collects every event.
fn decode_bytewise(bytes: &[u8], fetch_order: Option<GroupOrder>) -> Vec<DataEvent> {
    let mut d = DataStreamDecoder::new();
    let mut out = Vec::new();
    for (i, b) in bytes.iter().enumerate() {
        d.push(&[*b]);
        if i + 1 == bytes.len() {
            d.finish();
        }
        while let Some(ev) = d.poll().unwrap() {
            if let (DataEvent::Fetch { .. }, Some(o)) = (&ev, fetch_order) {
                d.set_fetch_order(o);
            }
            out.push(ev);
        }
    }
    assert!(d.is_done());
    out
}

/// Joins payload chunks so tests compare whole objects.
fn merge_payloads(events: Vec<DataEvent>) -> Vec<DataEvent> {
    let mut out: Vec<DataEvent> = Vec::new();
    for ev in events {
        if let DataEvent::Payload(p) = &ev {
            if let Some(DataEvent::Payload(prev)) = out.last_mut() {
                let mut v = prev.to_vec();
                v.extend_from_slice(p);
                *prev = Bytes::from(v);
                continue;
            }
        }
        out.push(ev);
    }
    out
}

#[test]
fn every_subgroup_type_round_trips() {
    for t in 0u64..0x80 {
        if !SubgroupHeader::is_subgroup_type(t) {
            continue;
        }
        let h = SubgroupHeader {
            track_alias: 5,
            group_id: 42,
            subgroup_id: match t & 0x06 {
                0 => SubgroupId::Zero,
                2 => SubgroupId::FirstObject,
                _ => SubgroupId::Explicit(3),
            },
            publisher_priority: if t & 0x20 != 0 { None } else { Some(7) },
            has_properties: t & 0x01 != 0,
            end_of_group: t & 0x08 != 0,
            first_object: t & 0x40 != 0,
        };
        assert_eq!(h.stream_type(), t);
        let mut v = Vec::new();
        h.encode(&mut v).unwrap();
        let mut d = DataStreamDecoder::new();
        d.push(&v);
        assert_eq!(d.poll().unwrap(), Some(DataEvent::Subgroup(h)));
    }
}

#[test]
fn valid_subgroup_types_match_the_draft() {
    let valid: Vec<u64> = (0u64..0x100)
        .filter(|t| SubgroupHeader::is_subgroup_type(*t))
        .collect();
    let mut expect = Vec::new();
    for base in [0x10u64, 0x30, 0x50, 0x70] {
        expect.extend(base..=base + 5);
        expect.extend(base + 8..=base + 0xd);
    }
    assert_eq!(valid, expect);
}

#[test]
fn subgroup_stream_with_objects() {
    let mut h = SubgroupHeader::new(1, 10, 0, 64);
    h.has_properties = true;
    let mut v = Vec::new();
    let mut enc = SubgroupEncoder::new(&h, &mut v).unwrap();
    enc.object(0, &Kvps::new(), 5, &mut v).unwrap();
    v.extend_from_slice(b"hello");
    enc.object(2, &props(), 3, &mut v).unwrap();
    v.extend_from_slice(b"abc");
    enc.status(3, &Kvps::new(), ObjectStatus::EndOfGroup, &mut v)
        .unwrap();

    let events = merge_payloads(decode_bytewise(&v, None));
    assert_eq!(
        events,
        vec![
            DataEvent::Subgroup(h),
            DataEvent::Object(ObjectHeader {
                object_id: 0,
                properties: Kvps::new(),
                payload_len: 5,
                status: None
            }),
            DataEvent::Payload(Bytes::from_static(b"hello")),
            DataEvent::ObjectEnd,
            DataEvent::Object(ObjectHeader {
                object_id: 2,
                properties: props(),
                payload_len: 3,
                status: None
            }),
            DataEvent::Payload(Bytes::from_static(b"abc")),
            DataEvent::ObjectEnd,
            DataEvent::Object(ObjectHeader {
                object_id: 3,
                properties: Kvps::new(),
                payload_len: 0,
                status: Some(ObjectStatus::EndOfGroup),
            }),
        ]
    );
}

#[test]
fn subgroup_golden_bytes() {
    let h = SubgroupHeader::new(1, 2, 3, 4);
    let mut v = Vec::new();
    let mut enc = SubgroupEncoder::new(&h, &mut v).unwrap();
    enc.object(5, &Kvps::new(), 1, &mut v).unwrap();
    v.push(b'x');
    enc.object(6, &Kvps::new(), 1, &mut v).unwrap();
    v.push(b'y');
    // type 0x14, alias, group, subgroup, priority, then delta/len/payload pairs.
    assert_eq!(v, [0x14, 1, 2, 3, 4, 5, 1, b'x', 0, 1, b'y']);
}

#[test]
fn encoder_rejects_bad_objects() {
    let h = SubgroupHeader::new(1, 2, 3, 4);
    let mut v = Vec::new();
    let mut enc = SubgroupEncoder::new(&h, &mut v).unwrap();
    enc.object(5, &Kvps::new(), 1, &mut v).unwrap();
    assert!(enc.object(5, &Kvps::new(), 1, &mut v).is_err());
    assert!(enc.object(9, &props(), 1, &mut v).is_err());
}

#[test]
fn stream_ending_mid_object_is_an_error() {
    let h = SubgroupHeader::new(1, 2, 3, 4);
    let mut v = Vec::new();
    let mut enc = SubgroupEncoder::new(&h, &mut v).unwrap();
    enc.object(0, &Kvps::new(), 10, &mut v).unwrap();
    v.extend_from_slice(b"short");
    let mut d = DataStreamDecoder::new();
    d.push(&v);
    d.finish();
    let mut err = None;
    loop {
        match d.poll() {
            Ok(Some(_)) => continue,
            Ok(None) => break,
            Err(e) => {
                err = Some(e);
                break;
            }
        }
    }
    assert!(err.is_some());
}

#[test]
fn unknown_stream_type() {
    let mut d = DataStreamDecoder::new();
    d.push(&[0x16]);
    assert_eq!(d.poll(), Err(DecodeError::UnknownStreamType(0x16)));
}

#[test]
fn bad_object_status() {
    let mut d = DataStreamDecoder::new();
    d.push(&[0x14, 1, 2, 3, 4, 0, 0, 2]);
    assert!(matches!(d.poll(), Ok(Some(DataEvent::Subgroup(_)))));
    assert!(d.poll().is_err());
}

fn fetch_objects() -> Vec<FetchRecord> {
    let obj = |g, s, o, p, len| {
        FetchRecord::Object(FetchObject {
            group_id: g,
            subgroup_id: s,
            object_id: o,
            publisher_priority: p,
            properties: Kvps::new(),
            payload_len: len,
        })
    };
    vec![
        obj(1, Some(0), 0, 10, 2),
        obj(1, Some(0), 1, 10, 2),
        obj(1, Some(4), 5, 10, 2),
        obj(1, Some(5), 6, 11, 2),
        FetchRecord::NotExist {
            end: Location::new(2, 3),
        },
        obj(3, None, 0, 11, 2),
        FetchRecord::Unknown {
            end: Location::new(4, 0),
        },
        FetchRecord::Object(FetchObject {
            group_id: 6,
            subgroup_id: Some(5),
            object_id: 1,
            publisher_priority: 11,
            properties: props(),
            payload_len: 0,
        }),
    ]
}

fn fetch_round_trip(order: GroupOrder, records: Vec<FetchRecord>) {
    let mut v = Vec::new();
    FetchRecordEncoder::header(8, &mut v).unwrap();
    let mut enc = FetchRecordEncoder::new(order);
    for r in &records {
        enc.encode(r, &mut v).unwrap();
        if let FetchRecord::Object(o) = r {
            v.extend(std::iter::repeat_n(b'z', o.payload_len as usize));
        }
    }
    let events = merge_payloads(decode_bytewise(&v, Some(order)));
    let mut expect = vec![DataEvent::Fetch { request_id: 8 }];
    for r in records {
        let len = match &r {
            FetchRecord::Object(o) => o.payload_len,
            _ => 0,
        };
        expect.push(DataEvent::FetchRecord(r));
        if len > 0 {
            expect.push(DataEvent::Payload(Bytes::from(vec![b'z'; len as usize])));
            expect.push(DataEvent::ObjectEnd);
        }
    }
    assert_eq!(events, expect);
}

#[test]
fn fetch_records_ascending() {
    fetch_round_trip(GroupOrder::Ascending, fetch_objects());
}

#[test]
fn fetch_records_descending() {
    let mut recs = fetch_objects();
    // Reverse group order, keeping objects inside a group ascending.
    recs.sort_by_key(|r| std::cmp::Reverse(r.location().group));
    fetch_round_trip(GroupOrder::Descending, recs);
}

#[test]
fn fetch_compresses_consecutive_objects() {
    let mut v = Vec::new();
    let mut enc = FetchRecordEncoder::new(GroupOrder::Ascending);
    let recs = fetch_objects();
    enc.encode(&recs[0], &mut v).unwrap();
    let first = v.len();
    enc.encode(&recs[1], &mut v).unwrap();
    // Same group, next object, same subgroup 0 and priority: flags and length only.
    assert_eq!(&v[first..], [0x00, 0x02]);
}

#[test]
fn fetch_encoder_rejects_wrong_order() {
    let recs = fetch_objects();
    let mut enc = FetchRecordEncoder::new(GroupOrder::Descending);
    let mut v = Vec::new();
    enc.encode(&recs[0], &mut v).unwrap();
    assert!(enc.encode(&recs[5], &mut v).is_err());
}

#[test]
fn datagrams_round_trip() {
    for object_id in [0, 9] {
        for prio in [None, Some(3)] {
            for p in [Kvps::new(), props()] {
                for (eog, content) in [
                    (false, DatagramContent::Payload(Bytes::from_static(b"data"))),
                    (true, DatagramContent::Payload(Bytes::from_static(b""))),
                    (false, DatagramContent::Status(ObjectStatus::EndOfTrack)),
                ] {
                    let d = Datagram {
                        track_alias: 2,
                        group_id: 77,
                        object_id,
                        publisher_priority: prio,
                        properties: p.clone(),
                        end_of_group: eog,
                        content,
                    };
                    let bytes = d.to_vec().unwrap();
                    assert_eq!(Datagram::decode(&bytes).unwrap(), d);
                }
            }
        }
    }
}

#[test]
fn datagram_golden_and_errors() {
    let d = Datagram {
        track_alias: 1,
        group_id: 2,
        object_id: 0,
        publisher_priority: None,
        properties: Kvps::new(),
        end_of_group: false,
        content: DatagramContent::Payload(Bytes::from_static(b"hi")),
    };
    assert_eq!(d.to_vec().unwrap(), [0x0c, 1, 2, b'h', b'i']);
    assert!(Datagram::decode(&[0x10, 1, 2]).is_err());
    assert!(Datagram::decode(&[0x2c, 1, 2, 4, 9]).is_err());
    assert!(Datagram::decode(&[0x0c, 1]).is_err());
}

/// A stream fed one byte per chunk decodes like one fed in a single
/// chunk: headers that straddle chunks are joined.
#[test]
fn byte_at_a_time_chunks_decode_the_same() {
    let header = SubgroupHeader::new(9, 4, 1, 7);
    let mut wire = Vec::new();
    let mut enc = SubgroupEncoder::new(&header, &mut wire).unwrap();
    for (id, payload) in [(0u64, &b"hello"[..]), (3, &b"world!"[..])] {
        enc.object(id, &Kvps::new(), payload.len() as u64, &mut wire)
            .unwrap();
        wire.extend_from_slice(payload);
    }
    let decode = |chunks: Vec<Bytes>| {
        let mut d = DataStreamDecoder::new();
        for c in chunks {
            d.push_bytes(c);
        }
        d.finish();
        let mut out = Vec::new();
        let mut payload = Vec::new();
        while let Some(ev) = d.poll().unwrap() {
            match ev {
                DataEvent::Payload(p) => payload.extend_from_slice(&p),
                DataEvent::ObjectEnd => out.push(DataEvent::Payload(Bytes::from(std::mem::take(
                    &mut payload,
                )))),
                other => out.push(other),
            }
        }
        assert!(d.is_done());
        out
    };
    let whole = decode(vec![Bytes::from(wire.clone())]);
    let bytes = decode(wire.iter().map(|b| Bytes::copy_from_slice(&[*b])).collect());
    assert_eq!(whole, bytes);
    assert_eq!(whole.len(), 5);
}

/// A payload that arrives in its own chunk is handed out as a slice of
/// that chunk, not a copy.
#[test]
fn payloads_are_slices_of_the_chunks_they_came_in() {
    let header = SubgroupHeader::new(1, 0, 0, 128);
    let mut wire = Vec::new();
    let mut enc = SubgroupEncoder::new(&header, &mut wire).unwrap();
    let payload = Bytes::from(vec![7u8; 4096]);
    enc.object(0, &Kvps::new(), payload.len() as u64, &mut wire)
        .unwrap();
    let mut d = DataStreamDecoder::new();
    d.push_bytes(Bytes::from(wire));
    d.push_bytes(payload.clone());
    assert!(matches!(d.poll().unwrap(), Some(DataEvent::Subgroup(_))));
    assert!(matches!(d.poll().unwrap(), Some(DataEvent::Object(_))));
    let Some(DataEvent::Payload(p)) = d.poll().unwrap() else {
        panic!("payload expected");
    };
    assert_eq!(p.as_ptr(), payload.as_ptr());
    assert_eq!(p.len(), payload.len());
}

#[test]
fn datagram_payloads_are_slices() {
    let d = Datagram {
        track_alias: 3,
        group_id: 1,
        object_id: 2,
        publisher_priority: Some(5),
        properties: Kvps::new(),
        end_of_group: false,
        content: DatagramContent::Payload(Bytes::from_static(b"frame")),
    };
    let wire = Bytes::from(d.to_vec().unwrap());
    let back = Datagram::decode_bytes(wire.clone()).unwrap();
    assert_eq!(back, d);
    let DatagramContent::Payload(p) = &back.content else {
        unreachable!()
    };
    assert_eq!(p.as_ptr(), wire[wire.len() - 5..].as_ptr());
}
