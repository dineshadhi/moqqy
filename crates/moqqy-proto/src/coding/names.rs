//! Track namespaces, track names, reason phrases and locations.

use super::{decode_bytes, encode_bytes, Decode, DecodeError, Encode, EncodeError};
use bytes::{Buf, BufMut};
use std::fmt;

/// Namespace plus track name may not exceed this many bytes (draft-18 §2.4.1).
pub const MAX_FULL_TRACK_NAME: usize = 4096;
/// Most fields a namespace tuple may have.
pub const MAX_NAMESPACE_FIELDS: usize = 32;
/// Longest reason phrase.
pub const MAX_REASON: usize = 1024;

/// A track namespace: an ordered tuple of byte strings.
#[derive(Clone, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TrackNamespace(pub Vec<Vec<u8>>);

impl TrackNamespace {
    /// Build from `/`-separated text, e.g. `"moqqy/clock"` becomes `["moqqy", "clock"]`.
    pub fn from_path(path: &str) -> Self {
        Self(
            path.split('/')
                .filter(|s| !s.is_empty())
                .map(|s| s.as_bytes().to_vec())
                .collect(),
        )
    }

    pub fn fields(&self) -> &[Vec<u8>] {
        &self.0
    }

    pub fn byte_len(&self) -> usize {
        self.0.iter().map(Vec::len).sum()
    }

    pub fn has_prefix(&self, prefix: &TrackNamespace) -> bool {
        self.0.starts_with(&prefix.0)
    }

    /// Decode a tuple with between `min` and 32 fields.
    pub fn decode_with_min<B: Buf>(buf: &mut B, min: usize) -> Result<Self, DecodeError> {
        let n = usize::try_from(u64::decode(buf)?)
            .map_err(|_| DecodeError::Invalid("namespace field count"))?;
        if n < min || n > MAX_NAMESPACE_FIELDS {
            return Err(DecodeError::Invalid("namespace field count"));
        }
        let mut fields = Vec::with_capacity(n);
        for _ in 0..n {
            fields.push(decode_bytes(buf, MAX_FULL_TRACK_NAME)?);
        }
        let ns = Self(fields);
        if ns.byte_len() > MAX_FULL_TRACK_NAME {
            return Err(DecodeError::Invalid("namespace too long"));
        }
        Ok(ns)
    }
}

impl Decode for TrackNamespace {
    fn decode<B: Buf>(buf: &mut B) -> Result<Self, DecodeError> {
        Self::decode_with_min(buf, 1)
    }
}

impl Encode for TrackNamespace {
    fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        if self.0.len() > MAX_NAMESPACE_FIELDS {
            return Err(EncodeError::TooLarge("namespace fields"));
        }
        if self.byte_len() > MAX_FULL_TRACK_NAME {
            return Err(EncodeError::TooLarge("namespace"));
        }
        (self.0.len() as u64).encode(buf)?;
        for f in &self.0 {
            encode_bytes(buf, f, MAX_FULL_TRACK_NAME)?;
        }
        Ok(())
    }
}

impl fmt::Debug for TrackNamespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self}")
    }
}

impl fmt::Display for TrackNamespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, field) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str("/")?;
            }
            f.write_str(&String::from_utf8_lossy(field))?;
        }
        Ok(())
    }
}

impl From<&str> for TrackNamespace {
    fn from(s: &str) -> Self {
        Self::from_path(s)
    }
}

/// Decode a track name (a varint-prefixed byte string).
pub fn decode_track_name<B: Buf>(buf: &mut B) -> Result<Vec<u8>, DecodeError> {
    decode_bytes(buf, MAX_FULL_TRACK_NAME)
}

pub fn encode_track_name<B: BufMut>(buf: &mut B, name: &[u8]) -> Result<(), EncodeError> {
    encode_bytes(buf, name, MAX_FULL_TRACK_NAME)
}

/// Check the combined size of a full track name.
pub fn check_full_track_name(ns: &TrackNamespace, name: &[u8]) -> Result<(), DecodeError> {
    if ns.byte_len() + name.len() > MAX_FULL_TRACK_NAME {
        Err(DecodeError::Invalid("full track name too long"))
    } else {
        Ok(())
    }
}

/// A human-readable reason, at most 1024 bytes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Reason(pub String);

impl Reason {
    pub fn new(s: impl Into<String>) -> Self {
        let mut s: String = s.into();
        if s.len() > MAX_REASON {
            let mut end = MAX_REASON;
            while !s.is_char_boundary(end) {
                end -= 1;
            }
            s.truncate(end);
        }
        Self(s)
    }
}

impl Decode for Reason {
    fn decode<B: Buf>(buf: &mut B) -> Result<Self, DecodeError> {
        let b = decode_bytes(buf, MAX_REASON)?;
        Ok(Self(String::from_utf8_lossy(&b).into_owned()))
    }
}

impl Encode for Reason {
    fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        encode_bytes(buf, self.0.as_bytes(), MAX_REASON)
    }
}

/// A position in a track: group and object.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Location {
    pub group: u64,
    pub object: u64,
}

impl Location {
    pub const fn new(group: u64, object: u64) -> Self {
        Self { group, object }
    }
}

impl Decode for Location {
    fn decode<B: Buf>(buf: &mut B) -> Result<Self, DecodeError> {
        Ok(Self {
            group: u64::decode(buf)?,
            object: u64::decode(buf)?,
        })
    }
}

impl Encode for Location {
    fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        self.group.encode(buf)?;
        self.object.encode(buf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn namespace_round_trip() {
        let ns = TrackNamespace::from_path("/moqqy/clock/");
        assert_eq!(ns.fields().len(), 2);
        assert_eq!(ns.to_string(), "moqqy/clock");
        let v = ns.to_vec().unwrap();
        assert_eq!(v, b"\x02\x05moqqy\x05clock");
        assert_eq!(
            crate::coding::decode_exact::<TrackNamespace>(&v).unwrap(),
            ns
        );
    }

    #[test]
    fn empty_namespace_rejected_by_default() {
        assert!(TrackNamespace::decode(&mut &[0u8][..]).is_err());
        assert!(TrackNamespace::decode_with_min(&mut &[0u8][..], 0).is_ok());
    }

    #[test]
    fn prefix_matching() {
        let ns = TrackNamespace::from_path("a/b/c");
        assert!(ns.has_prefix(&"a/b".into()));
        assert!(!ns.has_prefix(&"a/c".into()));
    }

    #[test]
    fn reason_truncates_on_char_boundary() {
        let r = Reason::new("é".repeat(600));
        assert!(r.0.len() <= MAX_REASON);
    }
}
