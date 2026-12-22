//! The pieces of HTTP/3 (RFC 9114) that WebTransport needs: frames,
//! SETTINGS, stream types, the extended CONNECT (RFC 9220) request and
//! response, capsules (RFC 9297), and WebTransport error codes.

use super::qpack::{Fields, QpackError};
use super::varint;

/// Unidirectional stream types.
pub mod stream_type {
    pub const CONTROL: u64 = 0x00;
    pub const PUSH: u64 = 0x01;
    pub const QPACK_ENCODER: u64 = 0x02;
    pub const QPACK_DECODER: u64 = 0x03;
    pub const WEBTRANSPORT: u64 = 0x54;
}

/// Frame types.
pub mod frame {
    pub const DATA: u64 = 0x00;
    pub const HEADERS: u64 = 0x01;
    pub const SETTINGS: u64 = 0x04;
    pub const GOAWAY: u64 = 0x07;
    /// Starts a WebTransport bidirectional stream; not a real frame.
    pub const WEBTRANSPORT_STREAM: u64 = 0x41;
}

/// SETTINGS identifiers.
pub mod setting {
    pub const QPACK_MAX_TABLE_CAPACITY: u64 = 0x01;
    pub const MAX_FIELD_SECTION_SIZE: u64 = 0x06;
    pub const QPACK_BLOCKED_STREAMS: u64 = 0x07;
    pub const ENABLE_CONNECT_PROTOCOL: u64 = 0x08;
    pub const H3_DATAGRAM: u64 = 0x33;
    /// The pre-RFC datagram setting some clients still send.
    pub const H3_DATAGRAM_DRAFT04: u64 = 0xff_d277;
    pub const WT_MAX_SESSIONS: u64 = 0xc671_706a;
    /// Earlier WebTransport drafts' settings, sent for older peers.
    pub const WT_ENABLE_DRAFT02: u64 = 0x2b60_3742;
    pub const WT_MAX_SESSIONS_DRAFT07: u64 = 0x2b60_3743;
}

/// HTTP/3 error codes used here.
pub mod error {
    pub const NO_ERROR: u64 = 0x100;
    pub const GENERAL_PROTOCOL_ERROR: u64 = 0x101;
    pub const STREAM_CREATION_ERROR: u64 = 0x103;
    pub const CLOSED_CRITICAL_STREAM: u64 = 0x104;
    pub const FRAME_UNEXPECTED: u64 = 0x105;
    pub const FRAME_ERROR: u64 = 0x106;
    pub const SETTINGS_ERROR: u64 = 0x109;
    pub const MESSAGE_ERROR: u64 = 0x10e;
    pub const REQUEST_CANCELLED: u64 = 0x10c;
    /// The WebTransport session is gone (WT_SESSION_GONE).
    pub const WT_SESSION_GONE: u64 = 0x170d_7b68;
    /// The peer's buffer for streams of an unknown session is full.
    pub const WT_BUFFERED_STREAM_REJECTED: u64 = 0x3994_bd84;
}

/// The capsule that closes a WebTransport session.
pub const CLOSE_SESSION_CAPSULE: u64 = 0x2843;
/// The capsule that asks the peer to wind a session down.
pub const DRAIN_SESSION_CAPSULE: u64 = 0x78ae;

/// The largest frame payload this crate buffers.
pub const MAX_FRAME: u64 = 64 * 1024;

/// An HTTP/3 or WebTransport framing error. Most map to closing the
/// connection with the code from [`H3Error::code`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum H3Error {
    #[error("frame too large")]
    FrameTooLarge,
    #[error("malformed frame: {0}")]
    Frame(&'static str),
    #[error("unexpected frame {0:#x}")]
    UnexpectedFrame(u64),
    #[error("bad SETTINGS: {0}")]
    Settings(&'static str),
    #[error("bad header block: {0}")]
    Qpack(#[from] QpackError),
    #[error("bad request or response: {0}")]
    Message(String),
}

impl H3Error {
    /// The HTTP/3 error code to close the connection with.
    pub fn code(&self) -> u64 {
        match self {
            H3Error::FrameTooLarge | H3Error::Frame(_) => error::FRAME_ERROR,
            H3Error::UnexpectedFrame(_) => error::FRAME_UNEXPECTED,
            H3Error::Settings(_) => error::SETTINGS_ERROR,
            H3Error::Qpack(_) => 0x200, // QPACK_DECOMPRESSION_FAILED
            H3Error::Message(_) => error::MESSAGE_ERROR,
        }
    }
}

/// Reserved "grease" values (RFC 9114, section 7.2.8): 0x1f * N + 0x21.
pub fn is_grease(v: u64) -> bool {
    v >= 0x21 && (v - 0x21).is_multiple_of(0x1f)
}

/// Appends a frame: type, length, payload.
pub fn write_frame(out: &mut Vec<u8>, ty: u64, payload: &[u8]) {
    varint::encode(ty, out);
    varint::encode(payload.len() as u64, out);
    out.extend_from_slice(payload);
}

/// One frame split off a buffer: `(type, payload, total length)`.
pub type Frame<'a> = (u64, &'a [u8], usize);

/// Splits one frame off the front of `buf`. `None` means more bytes are
/// needed.
pub fn split_frame(buf: &[u8]) -> Result<Option<Frame<'_>>, H3Error> {
    let Some((ty, a)) = varint::decode(buf) else {
        return Ok(None);
    };
    let Some((len, b)) = varint::decode(&buf[a..]) else {
        return Ok(None);
    };
    if len > MAX_FRAME {
        return Err(H3Error::FrameTooLarge);
    }
    let start = a + b;
    let end = start + len as usize;
    if buf.len() < end {
        return Ok(None);
    }
    Ok(Some((ty, &buf[start..end], end)))
}

/// The SETTINGS a peer sent. Unknown and grease settings are dropped.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Settings(pub Vec<(u64, u64)>);

impl Settings {
    /// What moqqy sends: no dynamic table, extended CONNECT, datagrams and
    /// one WebTransport session, in both current and older spellings.
    pub fn webtransport() -> Settings {
        Settings(vec![
            (setting::QPACK_MAX_TABLE_CAPACITY, 0),
            (setting::QPACK_BLOCKED_STREAMS, 0),
            (setting::ENABLE_CONNECT_PROTOCOL, 1),
            (setting::H3_DATAGRAM, 1),
            (setting::H3_DATAGRAM_DRAFT04, 1),
            (setting::WT_MAX_SESSIONS, 1),
            (setting::WT_MAX_SESSIONS_DRAFT07, 1),
            (setting::WT_ENABLE_DRAFT02, 1),
        ])
    }

    pub fn get(&self, id: u64) -> Option<u64> {
        self.0.iter().find(|(i, _)| *i == id).map(|(_, v)| *v)
    }

    /// Whether the peer can carry a WebTransport session: datagrams on and
    /// at least one session allowed, in any of the spellings.
    pub fn supports_webtransport(&self) -> bool {
        let datagrams = self
            .get(setting::H3_DATAGRAM)
            .or(self.get(setting::H3_DATAGRAM_DRAFT04))
            == Some(1);
        let sessions = self
            .get(setting::WT_MAX_SESSIONS)
            .or(self.get(setting::WT_MAX_SESSIONS_DRAFT07))
            .is_some_and(|n| n > 0)
            || self.get(setting::WT_ENABLE_DRAFT02) == Some(1);
        datagrams && sessions
    }

    /// The SETTINGS frame payload.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for (id, v) in &self.0 {
            varint::encode(*id, &mut out);
            varint::encode(*v, &mut out);
        }
        out
    }

    /// Parses a SETTINGS frame payload.
    pub fn decode(mut buf: &[u8]) -> Result<Settings, H3Error> {
        let mut s = Settings::default();
        while !buf.is_empty() {
            let (id, a) = varint::decode(buf).ok_or(H3Error::Frame("SETTINGS"))?;
            let (v, b) = varint::decode(&buf[a..]).ok_or(H3Error::Frame("SETTINGS"))?;
            buf = &buf[a + b..];
            // HTTP/2 setting ids are reserved in HTTP/3 (RFC 9114, 7.2.4.1).
            if matches!(id, 0x02..=0x05) {
                return Err(H3Error::Settings("HTTP/2 setting"));
            }
            if s.get(id).is_some() {
                return Err(H3Error::Settings("duplicate setting"));
            }
            if !is_grease(id) {
                s.0.push((id, v));
            }
        }
        Ok(s)
    }
}

/// An extended CONNECT request for a WebTransport session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectRequest {
    pub authority: String,
    /// Path and query.
    pub path: String,
    /// Subprotocols the client offers, most preferred first.
    pub protocols: Vec<String>,
    /// Any other headers, in order.
    pub headers: Vec<(String, String)>,
}

/// Header that lists the offered subprotocols.
pub const AVAILABLE_PROTOCOLS: &str = "wt-available-protocols";
/// Header that names the chosen subprotocol.
pub const SELECTED_PROTOCOL: &str = "wt-protocol";

impl ConnectRequest {
    /// A request for `url`'s authority and path, offering `protocols`.
    pub fn new(url: &url::Url, protocols: Vec<String>) -> Result<ConnectRequest, H3Error> {
        let host = url
            .host_str()
            .ok_or_else(|| H3Error::Message("URL has no host".into()))?;
        let authority = match url.port() {
            Some(p) => format!("{host}:{p}"),
            None => host.to_string(),
        };
        let mut path = url.path().to_string();
        if let Some(q) = url.query() {
            path.push('?');
            path.push_str(q);
        }
        Ok(ConnectRequest {
            authority,
            path,
            protocols,
            headers: Vec::new(),
        })
    }

    /// The HEADERS frame.
    pub fn encode(&self) -> Result<Vec<u8>, H3Error> {
        let mut f = Fields::default();
        f.push(":method", "CONNECT");
        f.push(":scheme", "https");
        f.push(":authority", self.authority.clone());
        f.push(":path", self.path.clone());
        f.push(":protocol", "webtransport");
        if !self.protocols.is_empty() {
            f.push(AVAILABLE_PROTOCOLS, encode_sf_list(&self.protocols)?);
        }
        for (n, v) in &self.headers {
            f.push(n.clone(), v.clone());
        }
        Ok(headers_frame(&f))
    }

    /// Reads a request from a HEADERS frame payload.
    pub fn decode(payload: &[u8]) -> Result<ConnectRequest, H3Error> {
        let f = Fields::decode(payload)?;
        let need = |n: &str| {
            f.get(n)
                .map(str::to_string)
                .ok_or_else(|| H3Error::Message(format!("missing {n}")))
        };
        if need(":method")? != "CONNECT" {
            return Err(H3Error::Message("not a CONNECT request".into()));
        }
        if need(":protocol")? != "webtransport" {
            return Err(H3Error::Message("not a WebTransport request".into()));
        }
        if need(":scheme")? != "https" {
            return Err(H3Error::Message("scheme is not https".into()));
        }
        let protocols = match f.get(AVAILABLE_PROTOCOLS) {
            Some(v) => decode_sf_list(v)?,
            None => Vec::new(),
        };
        Ok(ConnectRequest {
            authority: need(":authority")?,
            path: need(":path")?,
            protocols,
            headers: f
                .0
                .iter()
                .filter(|(n, _)| !n.starts_with(':') && n != AVAILABLE_PROTOCOLS)
                .cloned()
                .collect(),
        })
    }
}

/// The server's answer to a CONNECT.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectResponse {
    pub status: u16,
    /// The subprotocol the server chose, if any.
    pub protocol: Option<String>,
}

impl ConnectResponse {
    pub fn encode(&self) -> Result<Vec<u8>, H3Error> {
        let mut f = Fields::default();
        f.push(":status", self.status.to_string());
        // Older clients look for this header.
        f.push("sec-webtransport-http3-draft", "draft02");
        if let Some(p) = &self.protocol {
            f.push(SELECTED_PROTOCOL, encode_sf_string(p)?);
        }
        Ok(headers_frame(&f))
    }

    pub fn decode(payload: &[u8]) -> Result<ConnectResponse, H3Error> {
        let f = Fields::decode(payload)?;
        let status = f
            .get(":status")
            .and_then(|s| s.parse::<u16>().ok())
            .filter(|s| (100..600).contains(s))
            .ok_or_else(|| H3Error::Message("bad :status".into()))?;
        let protocol = match f.get(SELECTED_PROTOCOL) {
            Some(v) => Some(decode_sf_string(v.trim())?.0),
            None => None,
        };
        Ok(ConnectResponse { status, protocol })
    }
}

/// Every field of a HEADERS payload, or none if it does not decode.
pub(crate) fn response_fields(payload: &[u8]) -> Vec<(String, String)> {
    Fields::decode(payload).map(|f| f.0).unwrap_or_default()
}

fn headers_frame(f: &Fields) -> Vec<u8> {
    let mut block = Vec::new();
    f.encode(&mut block);
    let mut out = Vec::new();
    write_frame(&mut out, frame::HEADERS, &block);
    out
}

/// Encodes a Structured Field string (RFC 9651, section 3.3.3).
pub fn encode_sf_string(s: &str) -> Result<String, H3Error> {
    if !s.bytes().all(|b| (0x20..0x7f).contains(&b)) {
        return Err(H3Error::Message(format!(
            "protocol {s:?} is not printable ASCII"
        )));
    }
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        if c == '"' || c == '\\' {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('"');
    Ok(out)
}

/// Encodes a Structured Field list of strings.
pub fn encode_sf_list(items: &[String]) -> Result<String, H3Error> {
    let parts: Result<Vec<_>, _> = items.iter().map(|s| encode_sf_string(s)).collect();
    Ok(parts?.join(", "))
}

/// Decodes one Structured Field string from the front of `s`, returning it
/// and the rest. Parameters after the string are skipped.
fn decode_sf_string(s: &str) -> Result<(String, &str), H3Error> {
    let bad = || H3Error::Message(format!("bad structured string in {s:?}"));
    let mut chars = s.strip_prefix('"').ok_or_else(bad)?.char_indices();
    let mut out = String::new();
    while let Some((i, c)) = chars.next() {
        match c {
            '\\' => match chars.next() {
                Some((_, e @ ('"' | '\\'))) => out.push(e),
                _ => return Err(bad()),
            },
            '"' => {
                let mut rest = &s[i + 2..];
                // Skip parameters such as `;q=1`.
                while let Some(r) = rest.strip_prefix(';') {
                    let end = r.find([',', ';']).unwrap_or(r.len());
                    rest = &r[end..];
                }
                return Ok((out, rest));
            }
            c if (' '..='~').contains(&c) => out.push(c),
            _ => return Err(bad()),
        }
    }
    Err(bad())
}

/// Decodes a Structured Field list of strings.
pub fn decode_sf_list(s: &str) -> Result<Vec<String>, H3Error> {
    let mut out = Vec::new();
    let mut rest = s.trim();
    while !rest.is_empty() {
        let (item, r) = decode_sf_string(rest)?;
        out.push(item);
        rest = r.trim_start();
        match rest.strip_prefix(',') {
            Some(r) => rest = r.trim_start(),
            None if rest.is_empty() => {}
            None => return Err(H3Error::Message(format!("bad structured list {s:?}"))),
        }
    }
    Ok(out)
}

/// A capsule on the CONNECT stream (RFC 9297).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Capsule {
    /// CLOSE_WEBTRANSPORT_SESSION: an application code and reason.
    Close { code: u32, reason: String },
    /// DRAIN_WEBTRANSPORT_SESSION.
    Drain,
    /// Anything else, which is ignored.
    Unknown(u64),
}

/// The longest reason a CLOSE capsule may carry.
pub const MAX_CLOSE_REASON: usize = 1024;

impl Capsule {
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Capsule::Close { code, reason } => {
                let mut p = code.to_be_bytes().to_vec();
                p.extend_from_slice(reason.as_bytes());
                write_frame(out, CLOSE_SESSION_CAPSULE, &p);
            }
            Capsule::Drain => write_frame(out, DRAIN_SESSION_CAPSULE, &[]),
            Capsule::Unknown(t) => write_frame(out, *t, &[]),
        }
    }

    /// Splits one capsule off the front of `buf`; `None` means more bytes
    /// are needed. Returns the capsule and the bytes it used.
    pub fn decode(buf: &[u8]) -> Result<Option<(Capsule, usize)>, H3Error> {
        // A capsule has the same type-length-value shape as a frame.
        let Some((ty, payload, used)) = split_frame(buf)? else {
            return Ok(None);
        };
        let c = match ty {
            CLOSE_SESSION_CAPSULE => {
                if payload.len() < 4 || payload.len() - 4 > MAX_CLOSE_REASON {
                    return Err(H3Error::Frame("CLOSE_WEBTRANSPORT_SESSION"));
                }
                let code = u32::from_be_bytes(payload[..4].try_into().unwrap());
                let reason = String::from_utf8(payload[4..].to_vec())
                    .map_err(|_| H3Error::Frame("CLOSE_WEBTRANSPORT_SESSION reason"))?;
                Capsule::Close { code, reason }
            }
            DRAIN_SESSION_CAPSULE => Capsule::Drain,
            other => Capsule::Unknown(other),
        };
        Ok(Some((c, used)))
    }
}

const WT_CODE_FIRST: u64 = 0x52e4_a40f_a8db;

/// Maps a 32-bit WebTransport application error code into the HTTP/3 code
/// space used on the wire for stream resets.
pub fn wt_to_h3_code(code: u32) -> u64 {
    let c = u64::from(code);
    WT_CODE_FIRST + c + c / 0x1e
}

/// The reverse of [`wt_to_h3_code`]. `None` for codes outside the range or
/// on a reserved (grease) slot.
pub fn h3_to_wt_code(h3: u64) -> Option<u32> {
    let last = wt_to_h3_code(u32::MAX);
    if !(WT_CODE_FIRST..=last).contains(&h3) || (h3 - 0x21).is_multiple_of(0x1f) {
        return None;
    }
    let shifted = h3 - WT_CODE_FIRST;
    Some((shifted - shifted / 0x1f) as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_split_and_wait_for_more() {
        let mut out = Vec::new();
        write_frame(&mut out, frame::SETTINGS, &[1, 2, 3]);
        assert_eq!(out, [0x04, 3, 1, 2, 3]);
        assert_eq!(split_frame(&out).unwrap(), Some((4, &[1u8, 2, 3][..], 5)));
        for n in 0..out.len() {
            assert_eq!(split_frame(&out[..n]).unwrap(), None);
        }
        // A frame larger than we buffer.
        let mut big = vec![0x00];
        varint::encode(MAX_FRAME + 1, &mut big);
        assert_eq!(split_frame(&big), Err(H3Error::FrameTooLarge));
    }

    #[test]
    fn settings_round_trip_and_checks() {
        let s = Settings::webtransport();
        assert!(s.supports_webtransport());
        assert_eq!(Settings::decode(&s.encode()).unwrap(), s);

        // Grease ids are dropped; HTTP/2 ids and duplicates are errors.
        let mut p = Vec::new();
        for (id, v) in [
            (0x21u64, 5u64),
            (setting::H3_DATAGRAM, 1),
            (setting::WT_MAX_SESSIONS, 4),
        ] {
            varint::encode(id, &mut p);
            varint::encode(v, &mut p);
        }
        let d = Settings::decode(&p).unwrap();
        assert_eq!(
            d.0,
            vec![(setting::H3_DATAGRAM, 1), (setting::WT_MAX_SESSIONS, 4)]
        );
        assert!(d.supports_webtransport());
        assert!(Settings::decode(&[0x02, 0x00]).is_err());
        assert!(Settings::decode(&[0x08, 0x01, 0x08, 0x01]).is_err());
        assert!(Settings::decode(&[0x08]).is_err());
        // No datagrams, no WebTransport.
        assert!(!Settings(vec![(setting::WT_MAX_SESSIONS, 1)]).supports_webtransport());
        // The draft-02 flag alone is enough with datagrams.
        assert!(Settings(vec![
            (setting::H3_DATAGRAM_DRAFT04, 1),
            (setting::WT_ENABLE_DRAFT02, 1)
        ])
        .supports_webtransport());
    }

    #[test]
    fn grease() {
        assert!(is_grease(0x21));
        assert!(is_grease(0x40));
        assert!(!is_grease(0x22));
        assert!(!is_grease(0x04));
    }

    #[test]
    fn connect_request_round_trip() {
        let url = url::Url::parse("https://relay.example:4443/abc?x=1").unwrap();
        let mut req = ConnectRequest::new(&url, vec!["moqt-18".into(), "moqt-16".into()]).unwrap();
        req.headers
            .push(("origin".into(), "https://moqqy.com".into()));
        assert_eq!(req.authority, "relay.example:4443");
        assert_eq!(req.path, "/abc?x=1");
        let wire = req.encode().unwrap();
        let (ty, payload, used) = split_frame(&wire).unwrap().unwrap();
        assert_eq!((ty, used), (frame::HEADERS, wire.len()));
        let fields = Fields::decode(payload).unwrap();
        assert_eq!(
            fields.get(AVAILABLE_PROTOCOLS),
            Some("\"moqt-18\", \"moqt-16\"")
        );
        assert_eq!(ConnectRequest::decode(payload).unwrap(), req);
    }

    #[test]
    fn connect_request_rejects_non_webtransport() {
        let mut f = Fields::default();
        f.push(":method", "GET");
        let mut b = Vec::new();
        f.encode(&mut b);
        assert!(ConnectRequest::decode(&b).is_err());
    }

    #[test]
    fn connect_response_round_trip() {
        for r in [
            ConnectResponse {
                status: 200,
                protocol: Some("moqt-18".into()),
            },
            ConnectResponse {
                status: 404,
                protocol: None,
            },
        ] {
            let wire = r.encode().unwrap();
            let (_, payload, _) = split_frame(&wire).unwrap().unwrap();
            assert_eq!(ConnectResponse::decode(payload).unwrap(), r);
        }
    }

    #[test]
    fn structured_strings() {
        assert_eq!(encode_sf_string("a\"b\\c").unwrap(), r#""a\"b\\c""#);
        assert_eq!(decode_sf_list(r#""a\"b\\c""#).unwrap(), ["a\"b\\c"]);
        assert_eq!(
            decode_sf_list(r#""moqt-18";q=1, "x""#).unwrap(),
            ["moqt-18", "x"]
        );
        assert_eq!(decode_sf_list("").unwrap(), Vec::<String>::new());
        assert!(decode_sf_list("moqt-18").is_err());
        assert!(decode_sf_list(r#""a" "b""#).is_err());
        assert!(decode_sf_list(r#""unterminated"#).is_err());
        assert!(encode_sf_string("caf\u{e9}").is_err());
    }

    #[test]
    fn capsules() {
        let mut out = Vec::new();
        Capsule::Close {
            code: 7,
            reason: "bye".into(),
        }
        .encode(&mut out);
        assert_eq!(out, [0x68, 0x43, 7, 0, 0, 0, 7, b'b', b'y', b'e']);
        assert_eq!(
            Capsule::decode(&out).unwrap(),
            Some((
                Capsule::Close {
                    code: 7,
                    reason: "bye".into()
                },
                out.len()
            ))
        );
        assert_eq!(Capsule::decode(&out[..5]).unwrap(), None);
        let mut d = Vec::new();
        Capsule::Drain.encode(&mut d);
        assert_eq!(
            Capsule::decode(&d).unwrap(),
            Some((Capsule::Drain, d.len()))
        );
        assert!(Capsule::decode(&[0x68, 0x43, 2, 0, 0]).is_err());
    }

    #[test]
    fn error_code_mapping() {
        assert_eq!(wt_to_h3_code(0), 0x52e4_a40f_a8db);
        for code in [0u32, 1, 0x1d, 0x1e, 0x1f, 1000, u32::MAX - 1, u32::MAX] {
            assert_eq!(h3_to_wt_code(wt_to_h3_code(code)), Some(code), "{code}");
        }
        // Every 0x1f-th value in the range is a grease slot.
        assert_eq!(h3_to_wt_code(wt_to_h3_code(0x1d) + 1), None);
        assert_eq!(h3_to_wt_code(0x100), None);
    }
}
