//! A QPACK (RFC 9204) field-section coder that uses only the static table.
//!
//! moqqy tells the peer its dynamic table capacity is 0, so a conforming
//! peer never refers to a dynamic table. Field sections that do are
//! rejected.

use super::huffman;
use super::tables::STATIC_TABLE;

/// The largest decoded field section accepted, counted as in RFC 9114,
/// section 4.2.2 (name + value + 32 per field).
pub const MAX_FIELD_SECTION: usize = 16 * 1024;

/// A field section could not be decoded.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QpackError {
    #[error("field section ends early")]
    Short,
    #[error("field section uses the dynamic table")]
    DynamicTable,
    #[error("no static table entry {0}")]
    BadIndex(u64),
    #[error("integer too large")]
    Overflow,
    #[error("bad Huffman string")]
    Huffman,
    #[error("field is not UTF-8")]
    NotUtf8,
    #[error("field section is larger than {MAX_FIELD_SECTION} bytes")]
    TooLarge,
}

/// An ordered list of header fields. Names are lower case.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Fields(pub Vec<(String, String)>);

impl Fields {
    /// The first value of `name`.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }

    /// Appends a field.
    pub fn push(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.0.push((name.into(), value.into()));
    }

    /// Encodes the field section, without the HEADERS frame around it.
    pub fn encode(&self, out: &mut Vec<u8>) {
        // Required Insert Count 0, Base 0.
        out.extend_from_slice(&[0, 0]);
        for (name, value) in &self.0 {
            if let Some(i) = STATIC_TABLE
                .iter()
                .position(|(n, v)| n == name && v == value)
            {
                // Indexed field line, static: 1 1 index(6).
                encode_int(out, 0b1100_0000, 6, i as u64);
            } else if let Some(i) = STATIC_TABLE.iter().position(|(n, _)| n == name) {
                // Literal with static name reference: 0 1 N=0 T=1 index(4).
                encode_int(out, 0b0101_0000, 4, i as u64);
                encode_str(out, 0, 7, value.as_bytes());
            } else {
                // Literal with literal name: 0 0 1 N=0 H name-len(3).
                encode_str(out, 0b0010_0000, 3, name.as_bytes());
                encode_str(out, 0, 7, value.as_bytes());
            }
        }
    }

    /// Decodes a whole field section.
    pub fn decode(mut buf: &[u8]) -> Result<Fields, QpackError> {
        let ric = decode_int(&mut buf, 8)?;
        if ric != 0 {
            return Err(QpackError::DynamicTable);
        }
        // Sign bit and Delta Base; meaningless without a dynamic table.
        decode_int(&mut buf, 7)?;

        let mut fields = Fields::default();
        let mut size = 0usize;
        while let Some(&first) = buf.first() {
            let (name, value) = if first & 0x80 != 0 {
                if first & 0x40 == 0 {
                    return Err(QpackError::DynamicTable);
                }
                let i = decode_int(&mut buf, 6)?;
                let (n, v) = entry(i)?;
                (n.to_string(), v.to_string())
            } else if first & 0x40 != 0 {
                if first & 0x10 == 0 {
                    return Err(QpackError::DynamicTable);
                }
                let i = decode_int(&mut buf, 4)?;
                let name = entry(i)?.0.to_string();
                let value = decode_str(&mut buf, 7)?;
                (name, value)
            } else if first & 0x20 != 0 {
                let name = decode_str(&mut buf, 3)?;
                let value = decode_str(&mut buf, 7)?;
                (name, value)
            } else {
                // Post-base forms only exist with a dynamic table.
                return Err(QpackError::DynamicTable);
            };
            size += name.len() + value.len() + 32;
            if size > MAX_FIELD_SECTION {
                return Err(QpackError::TooLarge);
            }
            fields.0.push((name, value));
        }
        Ok(fields)
    }
}

fn entry(i: u64) -> Result<(&'static str, &'static str), QpackError> {
    STATIC_TABLE
        .get(usize::try_from(i).map_err(|_| QpackError::BadIndex(i))?)
        .copied()
        .ok_or(QpackError::BadIndex(i))
}

/// Writes an integer with an `n`-bit prefix (RFC 7541, section 5.1); `flags`
/// fills the bits above the prefix.
fn encode_int(out: &mut Vec<u8>, flags: u8, n: u8, mut v: u64) {
    let max = (1u64 << n) - 1;
    if v < max {
        out.push(flags | v as u8);
        return;
    }
    out.push(flags | max as u8);
    v -= max;
    while v >= 128 {
        out.push((v as u8 & 0x7f) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn decode_int(buf: &mut &[u8], n: u8) -> Result<u64, QpackError> {
    let (&first, rest) = buf.split_first().ok_or(QpackError::Short)?;
    *buf = rest;
    let max = (1u64 << n) - 1;
    let mut v = u64::from(first) & max;
    if v < max {
        return Ok(v);
    }
    let mut shift = 0u32;
    loop {
        let (&b, rest) = buf.split_first().ok_or(QpackError::Short)?;
        *buf = rest;
        if shift > 56 {
            return Err(QpackError::Overflow);
        }
        v = v
            .checked_add(u64::from(b & 0x7f) << shift)
            .ok_or(QpackError::Overflow)?;
        shift += 7;
        if b & 0x80 == 0 {
            return Ok(v);
        }
    }
}

/// Writes a string literal whose length has an `n`-bit prefix and whose
/// Huffman flag sits just above it. Uses Huffman when it is shorter.
fn encode_str(out: &mut Vec<u8>, flags: u8, n: u8, s: &[u8]) {
    let h = huffman::encoded_len(s);
    if h < s.len() {
        encode_int(out, flags | (1 << n), n, h as u64);
        huffman::encode(s, out);
    } else {
        encode_int(out, flags, n, s.len() as u64);
        out.extend_from_slice(s);
    }
}

fn decode_str(buf: &mut &[u8], n: u8) -> Result<String, QpackError> {
    let huff = buf.first().ok_or(QpackError::Short)? & (1 << n) != 0;
    let len = decode_int(buf, n)?;
    if len > MAX_FIELD_SECTION as u64 {
        return Err(QpackError::TooLarge);
    }
    let len = len as usize;
    if buf.len() < len {
        return Err(QpackError::Short);
    }
    let (raw, rest) = buf.split_at(len);
    *buf = rest;
    let bytes = if huff {
        huffman::decode(raw).map_err(|_| QpackError::Huffman)?
    } else {
        raw.to_vec()
    };
    String::from_utf8(bytes).map_err(|_| QpackError::NotUtf8)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fields(list: &[(&str, &str)]) -> Fields {
        Fields(
            list.iter()
                .map(|(n, v)| (n.to_string(), v.to_string()))
                .collect(),
        )
    }

    #[test]
    fn static_table_landmarks() {
        // RFC 9204, appendix A.
        assert_eq!(STATIC_TABLE[0], (":authority", ""));
        assert_eq!(STATIC_TABLE[15], (":method", "CONNECT"));
        assert_eq!(STATIC_TABLE[23], (":scheme", "https"));
        assert_eq!(STATIC_TABLE[25], (":status", "200"));
        assert_eq!(STATIC_TABLE[98], ("x-frame-options", "sameorigin"));
    }

    #[test]
    fn indexed_lines_are_one_byte() {
        let mut out = Vec::new();
        fields(&[(":method", "CONNECT"), (":status", "200")]).encode(&mut out);
        assert_eq!(out, [0, 0, 0xc0 | 15, 0xc0 | 25]);
    }

    #[test]
    fn rfc9204_literal_with_name_reference() {
        // RFC 9204, appendix B.1: ":path" "/index.html" with a static name
        // reference, no Huffman.
        let wire = [
            0x00, 0x00, 0x51, 0x0b, b'/', b'i', b'n', b'd', b'e', b'x', b'.', b'h', b't', b'm',
            b'l',
        ];
        let f = Fields::decode(&wire).unwrap();
        assert_eq!(f, fields(&[(":path", "/index.html")]));
    }

    #[test]
    fn round_trip_with_huffman_and_literal_names() {
        let f = fields(&[
            (":method", "CONNECT"),
            (":scheme", "https"),
            (":authority", "draft-18.cloudflare.mediaoverquic.com"),
            (":path", "/some/long/path?with=query"),
            (":protocol", "webtransport"),
            ("wt-available-protocols", "\"moqt-18\""),
            ("x", ""),
        ]);
        let mut out = Vec::new();
        f.encode(&mut out);
        assert_eq!(Fields::decode(&out).unwrap(), f);
        assert_eq!(f.get(":protocol"), Some("webtransport"));
        assert_eq!(f.get("missing"), None);
    }

    #[test]
    fn long_index_and_length_use_continuation_bytes() {
        let value = "v".repeat(300);
        let f = fields(&[("content-type", &value), ("x-frame-options", "sameorigin")]);
        let mut out = Vec::new();
        f.encode(&mut out);
        assert_eq!(Fields::decode(&out).unwrap(), f);
    }

    #[test]
    fn errors() {
        assert_eq!(Fields::decode(&[]), Err(QpackError::Short));
        assert_eq!(Fields::decode(&[1, 0]), Err(QpackError::DynamicTable));
        // Indexed, dynamic (T=0).
        assert_eq!(Fields::decode(&[0, 0, 0x80]), Err(QpackError::DynamicTable));
        // Indexed static entry 99 does not exist: 0xff then 99-63=36.
        assert_eq!(
            Fields::decode(&[0, 0, 0xff, 36]),
            Err(QpackError::BadIndex(99))
        );
        // Post-base indexed.
        assert_eq!(Fields::decode(&[0, 0, 0x10]), Err(QpackError::DynamicTable));
        // Literal name, length 5 but only 1 byte.
        assert_eq!(Fields::decode(&[0, 0, 0x25, b'a']), Err(QpackError::Short));
        // Integer overflow.
        let mut big = vec![0, 0, 0xff];
        big.extend(std::iter::repeat_n(0xff, 12));
        assert_eq!(Fields::decode(&big), Err(QpackError::Overflow));
        // Not UTF-8.
        assert_eq!(
            Fields::decode(&[0, 0, 0x21, 0xff, 0x00]),
            Err(QpackError::NotUtf8)
        );
    }

    #[test]
    fn field_section_size_is_limited() {
        let f = Fields(
            (0..600)
                .map(|i| (format!("x-{i}"), "y".repeat(10)))
                .collect(),
        );
        let mut out = Vec::new();
        f.encode(&mut out);
        assert_eq!(Fields::decode(&out), Err(QpackError::TooLarge));
    }
}
