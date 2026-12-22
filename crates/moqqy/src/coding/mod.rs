//! Wire primitives for MoQ Transport draft-18.
//!
//! Everything here is pure: values are encoded into a [`BufMut`] and decoded
//! from a [`Buf`]. Decoding reports [`DecodeError::Short`] when more bytes are
//! needed, which the sans-io stream parsers use to wait for the rest of a
//! message without consuming anything.

mod kvp;
mod names;
mod varint;

pub use kvp::*;
pub use names::*;
pub use varint::*;

use bytes::{Buf, BufMut};

/// Errors produced while decoding MoQT wire data.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    /// Not enough bytes are buffered yet. Nothing meaningful was consumed.
    #[error("need more bytes")]
    Short,
    /// The bytes are well-formed so far but break a rule of the draft.
    #[error("protocol violation: {0}")]
    Invalid(&'static str),
    /// An unknown control message type.
    #[error("unknown message type {0:#x}")]
    UnknownMessage(u64),
    /// An unknown data stream or datagram type.
    #[error("unknown stream type {0:#x}")]
    UnknownStreamType(u64),
}

/// Errors produced while encoding MoQT wire data.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EncodeError {
    #[error("value too large: {0}")]
    TooLarge(&'static str),
    #[error("invalid value: {0}")]
    Invalid(&'static str),
}

/// A value that can be decoded from MoQT wire bytes.
pub trait Decode: Sized {
    fn decode<B: Buf>(buf: &mut B) -> Result<Self, DecodeError>;
}

/// A value that can be encoded to MoQT wire bytes.
pub trait Encode {
    fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError>;

    /// Encode into a fresh vector.
    fn to_vec(&self) -> Result<Vec<u8>, EncodeError> {
        let mut v = Vec::new();
        self.encode(&mut v)?;
        Ok(v)
    }
}

/// Ensure `n` bytes are available.
#[inline]
pub(crate) fn need<B: Buf>(buf: &B, n: usize) -> Result<(), DecodeError> {
    if buf.remaining() < n {
        Err(DecodeError::Short)
    } else {
        Ok(())
    }
}

impl Decode for u8 {
    fn decode<B: Buf>(buf: &mut B) -> Result<Self, DecodeError> {
        need(buf, 1)?;
        Ok(buf.get_u8())
    }
}

impl Encode for u8 {
    fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        buf.put_u8(*self);
        Ok(())
    }
}

/// 16-bit big-endian integers, used for control message lengths.
impl Decode for u16 {
    fn decode<B: Buf>(buf: &mut B) -> Result<Self, DecodeError> {
        need(buf, 2)?;
        Ok(buf.get_u16())
    }
}

impl Encode for u16 {
    fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        buf.put_u16(*self);
        Ok(())
    }
}

/// `u64` values are always encoded as MoQT variable-length integers.
impl Decode for u64 {
    fn decode<B: Buf>(buf: &mut B) -> Result<Self, DecodeError> {
        VarInt::decode(buf).map(VarInt::into_inner)
    }
}

impl Encode for u64 {
    fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        VarInt(*self).encode(buf)
    }
}

/// Decode a varint-length-prefixed byte string of at most `max` bytes.
pub fn decode_bytes<B: Buf>(buf: &mut B, max: usize) -> Result<Vec<u8>, DecodeError> {
    let len = u64::decode(buf)?;
    let len = usize::try_from(len).map_err(|_| DecodeError::Invalid("length overflow"))?;
    if len > max {
        return Err(DecodeError::Invalid("byte string too long"));
    }
    need(buf, len)?;
    let mut v = vec![0; len];
    buf.copy_to_slice(&mut v);
    Ok(v)
}

/// Encode a varint-length-prefixed byte string of at most `max` bytes.
pub fn encode_bytes<B: BufMut>(buf: &mut B, data: &[u8], max: usize) -> Result<(), EncodeError> {
    if data.len() > max {
        return Err(EncodeError::TooLarge("byte string"));
    }
    (data.len() as u64).encode(buf)?;
    buf.put_slice(data);
    Ok(())
}

/// Decode a value from a complete slice, failing if bytes are left over or missing.
pub fn decode_exact<T: Decode>(data: &[u8]) -> Result<T, DecodeError> {
    let mut buf = data;
    let v = T::decode(&mut buf).map_err(|e| match e {
        DecodeError::Short => DecodeError::Invalid("truncated value"),
        e => e,
    })?;
    if !buf.is_empty() {
        return Err(DecodeError::Invalid("trailing bytes"));
    }
    Ok(v)
}
