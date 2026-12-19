//! Key-Value-Pairs (draft-18 §1.4.2).
//!
//! Each pair's Type is sent as a delta from the previous pair's Type. By
//! default an even Type carries a varint value and an odd Type carries a
//! varint length and bytes. Draft-18 message parameters (§10.2) override this
//! for a few types: FORWARD, SUBSCRIBER_PRIORITY and GROUP_ORDER carry one raw
//! byte, and LARGEST_OBJECT carries two varints (a Location) with no length.
//!
//! Three framings are used on the wire:
//! - message parameters: a varint count, then the pairs;
//! - SETUP options and track properties: pairs up to the end of a bounded region;
//! - object properties: a varint byte length, then the pairs.

use super::{decode_bytes, need, Decode, DecodeError, Encode, EncodeError, TrackNamespace};
use bytes::{Buf, BufMut};

/// Longest bytes value accepted in a pair.
pub const MAX_KVP_BYTES: usize = u16::MAX as usize;

/// Message parameter types (draft-18 §10.2).
pub mod param {
    pub const DELIVERY_TIMEOUT: u64 = 0x02;
    pub const AUTHORIZATION_TOKEN: u64 = 0x03;
    pub const RENDEZVOUS_TIMEOUT: u64 = 0x04;
    pub const EXPIRES: u64 = 0x08;
    pub const LARGEST_OBJECT: u64 = 0x09;
    pub const FORWARD: u64 = 0x10;
    pub const SUBSCRIBER_PRIORITY: u64 = 0x20;
    pub const SUBSCRIPTION_FILTER: u64 = 0x21;
    pub const GROUP_ORDER: u64 = 0x22;
    pub const NEW_GROUP_REQUEST: u64 = 0x32;
    pub const TRACK_NAMESPACE_PREFIX: u64 = 0x34;
}

/// SETUP option types (draft-18 §10.3).
pub mod setup_option {
    pub const PATH: u64 = 0x01;
    pub const AUTHORIZATION_TOKEN: u64 = 0x03;
    pub const MAX_AUTH_TOKEN_CACHE_SIZE: u64 = 0x04;
    pub const AUTHORITY: u64 = 0x05;
    pub const MOQT_IMPLEMENTATION: u64 = 0x07;
}

/// Track and object property types (draft-18 §12).
pub mod property {
    pub const DELIVERY_TIMEOUT: u64 = 0x02;
    pub const MAX_CACHE_DURATION: u64 = 0x04;
    pub const IMMUTABLE: u64 = 0x0b;
    pub const DEFAULT_PUBLISHER_PRIORITY: u64 = 0x0e;
    pub const DEFAULT_PUBLISHER_GROUP_ORDER: u64 = 0x22;
    pub const DYNAMIC_GROUPS: u64 = 0x30;
    pub const PRIOR_GROUP_ID_GAP: u64 = 0x3c;
    pub const PRIOR_OBJECT_ID_GAP: u64 = 0x3e;
}

/// How values are typed in a Key-Value-Pair sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KvpKind {
    /// Even = varint, odd = length-prefixed bytes.
    Generic,
    /// Draft-18 §10.2 message parameters, with their per-type exceptions.
    MessageParams,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ValueShape {
    Varint,
    Bytes,
    Byte,
    TwoVarints,
    NamespacePrefix,
}

impl KvpKind {
    fn shape(self, key: u64) -> ValueShape {
        if self == KvpKind::MessageParams {
            match key {
                param::FORWARD | param::SUBSCRIBER_PRIORITY | param::GROUP_ORDER => {
                    return ValueShape::Byte
                }
                param::LARGEST_OBJECT => return ValueShape::TwoVarints,
                param::TRACK_NAMESPACE_PREFIX => return ValueShape::NamespacePrefix,
                _ => {}
            }
        }
        if key.is_multiple_of(2) {
            ValueShape::Varint
        } else {
            ValueShape::Bytes
        }
    }
}

/// The value of a Key-Value-Pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Int(u64),
    Bytes(Vec<u8>),
}

/// An ordered list of Key-Value-Pairs with absolute keys.
///
/// Keys may repeat (for example several authorization tokens). The setters
/// keep pairs sorted by key, which is also the wire order, so two lists with
/// the same pairs compare equal however they were built.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Kvps(pub Vec<(u64, Value)>);

impl Kvps {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Replace every pair with `key` by a single pair.
    pub fn set(&mut self, key: u64, value: Value) {
        self.0.retain(|(k, _)| *k != key);
        self.push(key, value);
    }

    pub fn set_int(&mut self, key: u64, v: u64) {
        self.set(key, Value::Int(v));
    }

    pub fn set_bytes(&mut self, key: u64, v: impl Into<Vec<u8>>) {
        self.set(key, Value::Bytes(v.into()));
    }

    /// Add a pair, keeping any existing pairs with the same key.
    pub fn push(&mut self, key: u64, value: Value) {
        let at = self.0.partition_point(|(k, _)| *k <= key);
        self.0.insert(at, (key, value));
    }

    pub fn get(&self, key: u64) -> Option<&Value> {
        self.0.iter().find(|(k, _)| *k == key).map(|(_, v)| v)
    }

    pub fn get_int(&self, key: u64) -> Option<u64> {
        match self.get(key) {
            Some(Value::Int(v)) => Some(*v),
            _ => None,
        }
    }

    pub fn get_bytes(&self, key: u64) -> Option<&[u8]> {
        match self.get(key) {
            Some(Value::Bytes(v)) => Some(v),
            _ => None,
        }
    }

    pub fn get_all(&self, key: u64) -> impl Iterator<Item = &Value> {
        self.0
            .iter()
            .filter(move |(k, _)| *k == key)
            .map(|(_, v)| v)
    }

    /// Encode the pairs with no prefix.
    pub fn encode_pairs<B: BufMut>(&self, kind: KvpKind, buf: &mut B) -> Result<(), EncodeError> {
        if self.0.is_sorted_by_key(|(key, _)| *key) {
            return Self::encode_sorted(&self.0, kind, buf);
        }
        // Callers can construct the public tuple directly, bypassing the setters.
        let mut pairs: Vec<_> = self.0.iter().collect();
        pairs.sort_by_key(|(key, _)| *key);
        Self::encode_sorted(pairs, kind, buf)
    }

    fn encode_sorted<'a>(
        pairs: impl IntoIterator<Item = &'a (u64, Value)>,
        kind: KvpKind,
        buf: &mut impl BufMut,
    ) -> Result<(), EncodeError> {
        let mut prev = 0u64;
        for (key, value) in pairs {
            (key - prev).encode(buf)?;
            prev = *key;
            match (kind.shape(*key), value) {
                (ValueShape::Varint, Value::Int(v)) => v.encode(buf)?,
                (ValueShape::Byte, Value::Int(v)) => {
                    let b = u8::try_from(*v)
                        .map_err(|_| EncodeError::Invalid("byte parameter over 255"))?;
                    b.encode(buf)?
                }
                (ValueShape::Bytes, Value::Bytes(b)) => {
                    if b.len() > MAX_KVP_BYTES {
                        return Err(EncodeError::TooLarge("kvp bytes"));
                    }
                    (b.len() as u64).encode(buf)?;
                    buf.put_slice(b);
                }
                (ValueShape::TwoVarints, Value::Bytes(b)) => {
                    // Stored as two encoded varints; validate and copy.
                    let mut s = &b[..];
                    let a = u64::decode(&mut s).map_err(|_| EncodeError::Invalid("location"))?;
                    let c = u64::decode(&mut s).map_err(|_| EncodeError::Invalid("location"))?;
                    if !s.is_empty() {
                        return Err(EncodeError::Invalid("location"));
                    }
                    a.encode(buf)?;
                    c.encode(buf)?;
                }
                (ValueShape::NamespacePrefix, Value::Bytes(bytes)) => {
                    let mut input = &bytes[..];
                    let prefix = TrackNamespace::decode_with_min(&mut input, 0)
                        .map_err(|_| EncodeError::Invalid("namespace prefix"))?;
                    if !input.is_empty() {
                        return Err(EncodeError::Invalid("namespace prefix"));
                    }
                    prefix.encode(buf)?;
                }
                _ => return Err(EncodeError::Invalid("kvp value does not match its type")),
            }
        }
        Ok(())
    }

    fn decode_pair<B: Buf>(
        buf: &mut B,
        prev: u64,
        kind: KvpKind,
    ) -> Result<(u64, Value), DecodeError> {
        let delta = u64::decode(buf)?;
        let key = prev
            .checked_add(delta)
            .ok_or(DecodeError::Invalid("kvp type overflow"))?;
        let value = match kind.shape(key) {
            ValueShape::Varint => Value::Int(u64::decode(buf)?),
            ValueShape::Byte => Value::Int(u8::decode(buf)?.into()),
            ValueShape::Bytes => Value::Bytes(decode_bytes(buf, MAX_KVP_BYTES)?),
            ValueShape::NamespacePrefix => {
                let prefix = TrackNamespace::decode_with_min(buf, 0)?;
                Value::Bytes(prefix.to_vec().expect("validated namespace prefix"))
            }
            ValueShape::TwoVarints => {
                let a = u64::decode(buf)?;
                let c = u64::decode(buf)?;
                let mut v = Vec::new();
                a.encode(&mut v).expect("vec");
                c.encode(&mut v).expect("vec");
                Value::Bytes(v)
            }
        };
        Ok((key, value))
    }

    /// Decode pairs until `buf` is empty.
    pub fn decode_to_end<B: Buf>(buf: &mut B, kind: KvpKind) -> Result<Self, DecodeError> {
        let mut out = Vec::new();
        let mut prev = 0;
        while buf.has_remaining() {
            let (k, v) = Self::decode_pair(buf, prev, kind).map_err(truncated)?;
            prev = k;
            out.push((k, v));
        }
        Ok(Self(out))
    }

    /// Message parameter block: a varint count, then the pairs.
    pub fn decode_params<B: Buf>(buf: &mut B) -> Result<Self, DecodeError> {
        let count = u64::decode(buf)?;
        let mut out = Vec::new();
        let mut prev = 0;
        for _ in 0..count {
            let (k, v) = Self::decode_pair(buf, prev, KvpKind::MessageParams)?;
            prev = k;
            out.push((k, v));
        }
        Ok(Self(out))
    }

    pub fn encode_params<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        (self.0.len() as u64).encode(buf)?;
        self.encode_pairs(KvpKind::MessageParams, buf)
    }

    /// Object properties: a varint byte length, then generic pairs.
    pub fn decode_length_prefixed<B: Buf>(buf: &mut B) -> Result<Self, DecodeError> {
        let len = u64::decode(buf)?;
        if len > MAX_KVP_BYTES as u64 {
            return Err(DecodeError::Invalid("properties too long"));
        }
        let len = len as usize;
        need(buf, len)?;
        let mut region = buf.copy_to_bytes(len);
        Self::decode_to_end(&mut region, KvpKind::Generic)
    }

    pub fn encode_length_prefixed<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        let mut tmp = Vec::new();
        self.encode_pairs(KvpKind::Generic, &mut tmp)?;
        if tmp.len() > MAX_KVP_BYTES {
            return Err(EncodeError::TooLarge("properties"));
        }
        (tmp.len() as u64).encode(buf)?;
        buf.put_slice(&tmp);
        Ok(())
    }
}

/// Inside a bounded region a short read is a malformed value, not a wait.
fn truncated(e: DecodeError) -> DecodeError {
    match e {
        DecodeError::Short => DecodeError::Invalid("truncated key-value-pair"),
        e => e,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn namespace_prefix_parameter_uses_tuple_encoding() {
        for prefix in [TrackNamespace::default(), TrackNamespace::from_path("a/b")] {
            let mut params = Kvps::new();
            params.set_bytes(param::TRACK_NAMESPACE_PREFIX, prefix.to_vec().unwrap());
            let mut wire = Vec::new();
            params.encode_params(&mut wire).unwrap();
            let mut input = &wire[..];
            assert_eq!(Kvps::decode_params(&mut input).unwrap(), params);
            assert!(input.is_empty());
            assert_eq!(&wire[2..], prefix.to_vec().unwrap());
        }
    }

    #[test]
    fn generic_round_trip_with_deltas() {
        let mut k = Kvps::new();
        k.set_bytes(5, b"host:443".to_vec());
        k.set_bytes(1, b"/path".to_vec());
        k.set_int(2, 1000);
        let mut buf = Vec::new();
        k.encode_pairs(KvpKind::Generic, &mut buf).unwrap();
        // Sorted keys 1, 2, 5 are sent as deltas 1, 1, 3.
        assert_eq!(buf[0], 1);
        let d = Kvps::decode_to_end(&mut &buf[..], KvpKind::Generic).unwrap();
        assert_eq!(d.get_bytes(1), Some(&b"/path"[..]));
        assert_eq!(d.get_int(2), Some(1000));
        assert_eq!(d.get_bytes(5), Some(&b"host:443"[..]));
    }

    #[test]
    fn subscriber_priority_is_one_byte() {
        let mut k = Kvps::new();
        k.set_int(param::SUBSCRIBER_PRIORITY, 128);
        let mut buf = Vec::new();
        k.encode_params(&mut buf).unwrap();
        // count=1, delta=0x20, raw byte 0x80
        assert_eq!(buf, vec![0x01, 0x20, 0x80]);
        let d = Kvps::decode_params(&mut &buf[..]).unwrap();
        assert_eq!(d.get_int(param::SUBSCRIBER_PRIORITY), Some(128));
    }

    #[test]
    fn largest_object_is_two_varints() {
        let mut loc = Vec::new();
        7u64.encode(&mut loc).unwrap();
        300u64.encode(&mut loc).unwrap();
        let mut k = Kvps::new();
        k.set_bytes(param::LARGEST_OBJECT, loc.clone());
        let mut buf = Vec::new();
        k.encode_params(&mut buf).unwrap();
        assert_eq!(buf, vec![0x01, 0x09, 0x07, 0x81, 0x2c]);
        let d = Kvps::decode_params(&mut &buf[..]).unwrap();
        assert_eq!(d.get_bytes(param::LARGEST_OBJECT), Some(&loc[..]));
    }

    #[test]
    fn unsorted_pairs_preserve_repeated_key_order() {
        let pairs = Kvps(vec![
            (4, Value::Int(1)),
            (2, Value::Int(2)),
            (4, Value::Int(3)),
        ]);
        let mut buf = Vec::new();
        pairs.encode_pairs(KvpKind::Generic, &mut buf).unwrap();
        assert_eq!(buf, [2, 2, 2, 1, 0, 3]);
    }

    #[test]
    fn repeated_keys_use_zero_delta() {
        let mut k = Kvps::new();
        k.push(3, Value::Bytes(b"a".to_vec()));
        k.push(3, Value::Bytes(b"b".to_vec()));
        let mut buf = Vec::new();
        k.encode_pairs(KvpKind::Generic, &mut buf).unwrap();
        assert_eq!(buf, vec![3, 1, b'a', 0, 1, b'b']);
        let d = Kvps::decode_to_end(&mut &buf[..], KvpKind::Generic).unwrap();
        assert_eq!(d.get_all(3).count(), 2);
    }

    #[test]
    fn property_limit_includes_keys_and_lengths() {
        let mut properties = Kvps::new();
        properties.set_bytes(1, vec![0; MAX_KVP_BYTES]);
        let mut buf = Vec::new();
        assert!(matches!(
            properties.encode_length_prefixed(&mut buf),
            Err(EncodeError::TooLarge(_))
        ));
        assert!(buf.is_empty());
    }

    #[test]
    fn wrong_value_kind_is_rejected() {
        let mut k = Kvps::new();
        k.set_int(3, 1);
        assert!(k.encode_pairs(KvpKind::Generic, &mut Vec::new()).is_err());
    }

    #[test]
    fn truncated_region_is_invalid() {
        let mut s: &[u8] = &[0x01, 0x05, b'a'];
        assert!(matches!(
            Kvps::decode_to_end(&mut s, KvpKind::Generic),
            Err(DecodeError::Invalid(_))
        ));
    }
}
