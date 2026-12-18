//! The HPACK Huffman code (RFC 7541, section 5.2 and appendix B), which
//! QPACK uses for string literals.

use super::tables::HUFFMAN;
use std::collections::HashMap;
use std::sync::OnceLock;

/// The Huffman string is malformed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HuffmanError;

fn decode_map() -> &'static HashMap<(u8, u32), u16> {
    static MAP: OnceLock<HashMap<(u8, u32), u16>> = OnceLock::new();
    MAP.get_or_init(|| {
        HUFFMAN
            .iter()
            .enumerate()
            .map(|(sym, &(len, code))| ((len, code), sym as u16))
            .collect()
    })
}

/// How many bytes `data` takes once encoded.
pub fn encoded_len(data: &[u8]) -> usize {
    let bits: usize = data.iter().map(|&b| HUFFMAN[b as usize].0 as usize).sum();
    bits.div_ceil(8)
}

/// Appends the Huffman encoding of `data`, padded with ones.
pub fn encode(data: &[u8], out: &mut Vec<u8>) {
    let mut acc: u64 = 0;
    let mut bits: u32 = 0;
    for &b in data {
        let (len, code) = HUFFMAN[b as usize];
        acc = (acc << len) | u64::from(code);
        bits += u32::from(len);
        while bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
        acc &= (1 << bits) - 1;
    }
    if bits > 0 {
        let pad = 8 - bits;
        out.push(((acc << pad) | ((1 << pad) - 1)) as u8);
    }
}

/// Decodes a Huffman string.
pub fn decode(data: &[u8]) -> Result<Vec<u8>, HuffmanError> {
    let map = decode_map();
    let mut out = Vec::with_capacity(data.len() * 8 / 5);
    let mut code: u32 = 0;
    let mut len: u8 = 0;
    for &byte in data {
        for i in (0..8).rev() {
            code = (code << 1) | u32::from((byte >> i) & 1);
            len += 1;
            if len >= 5 {
                if let Some(&sym) = map.get(&(len, code)) {
                    if sym == 256 {
                        // EOS must not appear in the string (section 5.2).
                        return Err(HuffmanError);
                    }
                    out.push(sym as u8);
                    code = 0;
                    len = 0;
                }
            }
            if len > 30 {
                return Err(HuffmanError);
            }
        }
    }
    // Padding: fewer than 8 bits, all ones (a prefix of EOS).
    if len > 7 || code != (1 << len) - 1 {
        return Err(HuffmanError);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(s: &str) -> Vec<u8> {
        let s: String = s.split_whitespace().collect();
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn rfc7541_examples() {
        // RFC 7541, appendix C.4 and C.6.
        let cases = [
            ("www.example.com", "f1e3 c2e5 f23a 6ba0 ab90 f4ff"),
            ("no-cache", "a8eb 1064 9cbf"),
            ("custom-key", "25a8 49e9 5ba9 7d7f"),
            ("custom-value", "25a8 49e9 5bb8 e8b4 bf"),
            ("302", "6402"),
            ("private", "aec3 771a 4b"),
            (
                "Mon, 21 Oct 2013 20:13:21 GMT",
                "d07a be94 1054 d444 a820 0595 040b 8166 e082 a62d 1bff",
            ),
            (
                "https://www.example.com",
                "9d29 ad17 1863 c78f 0b97 c8e9 ae82 ae43 d3",
            ),
        ];
        for (text, coded) in cases {
            let coded = hex(coded);
            let mut out = Vec::new();
            encode(text.as_bytes(), &mut out);
            assert_eq!(out, coded, "{text}");
            assert_eq!(encoded_len(text.as_bytes()), coded.len());
            assert_eq!(decode(&coded).unwrap(), text.as_bytes());
        }
    }

    #[test]
    fn every_byte_round_trips() {
        let all: Vec<u8> = (0..=255).collect();
        let mut out = Vec::new();
        encode(&all, &mut out);
        assert_eq!(decode(&out).unwrap(), all);
        assert_eq!(decode(&[]).unwrap(), b"");
    }

    #[test]
    fn bad_padding_and_eos_are_rejected() {
        // 'a' is 00011; padding with zeros is invalid.
        assert_eq!(decode(&[0b0001_1000]), Err(HuffmanError));
        // A full byte of ones is more than 7 bits of padding.
        assert_eq!(decode(&[0b0001_1111, 0xff]), Err(HuffmanError));
        // EOS itself (30 ones), padded.
        assert_eq!(decode(&[0xff, 0xff, 0xff, 0xff]), Err(HuffmanError));
    }
}
