//! MoQT variable-length integers (draft-ietf-moq-transport-18 §1.4.1).
//!
//! Unlike QUIC varints, the length is given by the number of leading 1 bits
//! in the first byte: `0xxxxxxx` is one byte, `10xxxxxx` two, up to
//! `11111110` (eight bytes) and `11111111` (nine bytes, a full `u64`).
//! Decoders accept non-minimal encodings; encoders always use the shortest.

use super::{need, Decode, DecodeError, Encode, EncodeError};
use bytes::{Buf, BufMut};

/// A MoQT variable-length integer. Any `u64` can be encoded.
#[derive(Debug, Default, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VarInt(pub u64);

impl VarInt {
    pub const fn into_inner(self) -> u64 {
        self.0
    }

    /// Number of bytes the minimal encoding of `v` takes.
    pub const fn size(v: u64) -> usize {
        // n bytes carry 7n bits for n <= 7, 56 bits for n = 8, 64 for n = 9.
        if v < 1 << 7 {
            1
        } else if v < 1 << 14 {
            2
        } else if v < 1 << 21 {
            3
        } else if v < 1 << 28 {
            4
        } else if v < 1 << 35 {
            5
        } else if v < 1 << 42 {
            6
        } else if v < 1 << 49 {
            7
        } else if v < 1 << 56 {
            8
        } else {
            9
        }
    }

    /// Total encoded length implied by a first byte.
    pub const fn len_from_first(first: u8) -> usize {
        let ones = first.leading_ones() as usize;
        if ones >= 8 {
            9
        } else {
            ones + 1
        }
    }
}

impl From<u64> for VarInt {
    fn from(v: u64) -> Self {
        Self(v)
    }
}

impl Decode for VarInt {
    fn decode<B: Buf>(buf: &mut B) -> Result<Self, DecodeError> {
        need(buf, 1)?;
        let first = buf.chunk()[0];
        let len = Self::len_from_first(first);
        need(buf, len)?;
        buf.advance(1);
        let mut v: u64 = match len {
            9 | 8 => 0,
            n => u64::from(first & (0xff >> n)),
        };
        for _ in 1..len {
            v = (v << 8) | u64::from(buf.get_u8());
        }
        Ok(Self(v))
    }
}

impl Encode for VarInt {
    fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        let v = self.0;
        let len = Self::size(v);
        match len {
            1 => buf.put_u8(v as u8),
            9 => {
                buf.put_u8(0xff);
                buf.put_u64(v);
            }
            n => {
                // n-1 leading ones, a zero, then the top bits of the value.
                let prefix: u8 = !(0xffu8 >> (n - 1));
                let top = if n == 8 {
                    0
                } else {
                    (v >> ((n - 1) * 8)) as u8
                };
                buf.put_u8(prefix | top);
                let bytes = v.to_be_bytes();
                buf.put_slice(&bytes[8 - (n - 1)..]);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enc(v: u64) -> Vec<u8> {
        VarInt(v).to_vec().unwrap()
    }

    fn dec(b: &[u8]) -> u64 {
        let mut s = b;
        let v = VarInt::decode(&mut s).unwrap().0;
        assert!(s.is_empty(), "trailing bytes for {b:x?}");
        v
    }

    /// Test vectors from draft-ietf-moq-transport-18 §1.4.1.
    #[test]
    fn draft_vectors() {
        let vectors: &[(u64, &[u8])] = &[
            (37, &[0x25]),
            (15293, &[0xbb, 0xbd]),
            (226442877, &[0xed, 0x7f, 0x3e, 0x7d]),
            (2893212287960, &[0xfa, 0xa1, 0xa0, 0xe4, 0x03, 0xd8]),
            (151288809941952, &[0xfc, 0x89, 0x98, 0xab, 0xc6, 0x6b, 0xc0]),
            (
                70423237261249041,
                &[0xfe, 0xfa, 0x31, 0x8f, 0xa8, 0xe3, 0xca, 0x11],
            ),
            (u64::MAX, &[0xff; 9]),
        ];
        for (v, bytes) in vectors {
            assert_eq!(enc(*v), *bytes, "encode {v}");
            assert_eq!(dec(bytes), *v, "decode {v}");
        }
    }

    #[test]
    fn non_minimal_decodes() {
        assert_eq!(dec(&[0x80, 0x25]), 37);
        assert_eq!(dec(&[0xc0, 0x00, 0x01]), 1);
    }

    #[test]
    fn boundaries_round_trip() {
        for bits in 0..64u32 {
            for v in [(1u64 << bits) - 1, 1u64 << bits, (1u64 << bits) + 1] {
                let e = enc(v);
                assert_eq!(e.len(), VarInt::size(v));
                assert_eq!(VarInt::len_from_first(e[0]), e.len());
                assert_eq!(dec(&e), v);
            }
        }
    }

    #[test]
    fn setup_type_is_two_bytes() {
        assert_eq!(enc(0x2f00), vec![0xaf, 0x00]);
    }

    #[test]
    fn short_input_consumes_nothing() {
        let full = enc(1 << 40);
        for cut in 0..full.len() {
            let mut s = &full[..cut];
            assert_eq!(VarInt::decode(&mut s), Err(DecodeError::Short));
            assert_eq!(s.len(), cut);
        }
    }
}
