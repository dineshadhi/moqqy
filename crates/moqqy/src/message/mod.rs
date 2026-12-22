//! MoQ Transport draft-18 control messages.
//!
//! Draft-18 gives every request its own bidirectional stream. The request
//! message carries its Request ID; every later message on that stream
//! (responses and follow-ups) omits it, because the stream says which request
//! it belongs to. Only SETUP and GOAWAY use the unidirectional control stream.
//!
//! Each message is framed as `Type (varint) | Length (u16) | Payload`.
//! [`Message::parse`] and [`Setup::parse`] work on a byte slice and return
//! `Ok(None)` when the slice does not yet hold a whole frame, so a sans-io
//! stream reader can keep buffering without consuming anything.

mod filter;

pub use filter::*;

use crate::coding::{
    check_full_track_name, decode_bytes, decode_track_name, encode_bytes, encode_track_name,
    Decode, DecodeError, Encode, EncodeError, KvpKind, Kvps, Location, Reason, TrackNamespace,
    VarInt,
};
use bytes::{Buf, BufMut};

/// Message type of SETUP (draft-18 §9.3).
pub const SETUP_TYPE: u64 = 0x2F00;
/// Longest GOAWAY URI.
pub const MAX_GOAWAY_URI: usize = 8192;

/// Wire type ids of the control messages.
pub mod msg_type {
    pub const REQUEST_UPDATE: u64 = 0x02;
    pub const SUBSCRIBE: u64 = 0x03;
    pub const SUBSCRIBE_OK: u64 = 0x04;
    pub const REQUEST_ERROR: u64 = 0x05;
    pub const PUBLISH_NAMESPACE: u64 = 0x06;
    pub const REQUEST_OK: u64 = 0x07;
    pub const NAMESPACE: u64 = 0x08;
    /// Not in draft-18; still understood from older moqqy peers.
    pub const PUBLISH_NAMESPACE_DONE: u64 = 0x09;
    /// Not in draft-18; still understood from older moqqy peers.
    pub const UNSUBSCRIBE: u64 = 0x0a;
    pub const PUBLISH_DONE: u64 = 0x0b;
    pub const TRACK_STATUS: u64 = 0x0d;
    pub const NAMESPACE_DONE: u64 = 0x0e;
    pub const PUBLISH_BLOCKED: u64 = 0x0f;
    pub const GOAWAY: u64 = 0x10;
    pub const FETCH: u64 = 0x16;
    pub const FETCH_OK: u64 = 0x18;
    pub const PUBLISH: u64 = 0x1d;
    pub const PUBLISH_OK: u64 = 0x1e;
    pub const SUBSCRIBE_NAMESPACE: u64 = 0x50;
    pub const SUBSCRIBE_TRACKS: u64 = 0x51;
}

/// REQUEST_ERROR codes (draft-18 §13.1.2).
pub mod request_error {
    pub const INTERNAL_ERROR: u64 = 0x0;
    pub const UNAUTHORIZED: u64 = 0x1;
    pub const TIMEOUT: u64 = 0x2;
    pub const NOT_SUPPORTED: u64 = 0x3;
    pub const MALFORMED_AUTH_TOKEN: u64 = 0x4;
    pub const EXPIRED_AUTH_TOKEN: u64 = 0x5;
    pub const GOING_AWAY: u64 = 0x6;
    pub const EXCESSIVE_LOAD: u64 = 0x9;
    pub const DOES_NOT_EXIST: u64 = 0x10;
    pub const INVALID_RANGE: u64 = 0x11;
    pub const MALFORMED_TRACK: u64 = 0x12;
    pub const DUPLICATE_SUBSCRIPTION: u64 = 0x19;
    pub const UNINTERESTED: u64 = 0x20;
    pub const PREFIX_OVERLAP: u64 = 0x30;
    pub const NAMESPACE_TOO_LARGE: u64 = 0x31;
    pub const INVALID_JOINING_REQUEST_ID: u64 = 0x32;
    pub const UNSUPPORTED_EXTENSION: u64 = 0x33;
    pub const REDIRECT: u64 = 0x34;
}

/// Stream reset and STOP_SENDING error codes (draft-18 §3.3.3). Requests
/// are cancelled by resetting their stream with [`reset_code::CANCELLED`].
pub mod reset_code {
    pub const INTERNAL_ERROR: u64 = 0x0;
    pub const CANCELLED: u64 = 0x1;
    pub const DELIVERY_TIMEOUT: u64 = 0x2;
    pub const SESSION_CLOSED: u64 = 0x3;
    pub const GOING_AWAY: u64 = 0x4;
    pub const TOO_FAR_BEHIND: u64 = 0x5;
    pub const UNKNOWN_OBJECT_STATUS: u64 = 0x6;
}

/// PUBLISH_DONE status codes (draft-18 §13.1.3).
pub mod publish_done {
    pub const INTERNAL_ERROR: u64 = 0x0;
    pub const UNAUTHORIZED: u64 = 0x1;
    pub const TRACK_ENDED: u64 = 0x2;
    pub const SUBSCRIPTION_ENDED: u64 = 0x3;
    pub const GOING_AWAY: u64 = 0x4;
    pub const TOO_FAR_BEHIND: u64 = 0x5;
    pub const EXPIRED: u64 = 0x6;
    pub const UPDATE_FAILED: u64 = 0x8;
    pub const EXCESSIVE_LOAD: u64 = 0x9;
    pub const MALFORMED_TRACK: u64 = 0x12;
}

/// A complete frame: its type, its payload and how many bytes it used.
type Frame<'a> = (u64, &'a [u8], usize);

/// Reads `Type | Length` from the front of `data`.
/// Returns `None` until the whole frame is present.
fn split_frame(data: &[u8]) -> Result<Option<Frame<'_>>, DecodeError> {
    let mut buf = data;
    let ty = match VarInt::decode(&mut buf) {
        Ok(v) => v.0,
        Err(DecodeError::Short) => return Ok(None),
        Err(e) => return Err(e),
    };
    if buf.len() < 2 {
        return Ok(None);
    }
    let len = buf.get_u16() as usize;
    if buf.len() < len {
        return Ok(None);
    }
    let header = data.len() - buf.len();
    Ok(Some((ty, &buf[..len], header + len)))
}

fn write_frame<B: BufMut>(buf: &mut B, ty: u64, payload: &[u8]) -> Result<(), EncodeError> {
    let len = u16::try_from(payload.len()).map_err(|_| EncodeError::TooLarge("control message"))?;
    ty.encode(buf)?;
    len.encode(buf)?;
    buf.put_slice(payload);
    Ok(())
}

/// Turns a short read inside a complete payload into a malformed-message error.
///
/// Once split_frame has isolated the declared payload, later bytes belong
/// to the next message. Retrying a short field read here would stall the
/// stream even if the peer sent another complete message immediately.
fn in_payload<T>(r: Result<T, DecodeError>) -> Result<T, DecodeError> {
    r.map_err(|e| match e {
        DecodeError::Short => DecodeError::Invalid("message payload too short"),
        e => e,
    })
}

/// SETUP, the first message each side sends on its control stream.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Setup {
    /// Setup options (PATH, AUTHORITY, AUTHORIZATION_TOKEN, ...).
    pub options: Kvps,
}

impl Setup {
    pub fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        let mut payload = Vec::new();
        self.options.encode_pairs(KvpKind::Generic, &mut payload)?;
        write_frame(buf, SETUP_TYPE, &payload)
    }

    /// Parses a SETUP frame. Returns the message and the bytes it used.
    pub fn parse(data: &[u8]) -> Result<Option<(Self, usize)>, DecodeError> {
        let Some((ty, mut payload, used)) = split_frame(data)? else {
            return Ok(None);
        };
        if ty != SETUP_TYPE {
            return Err(DecodeError::UnknownMessage(ty));
        }
        let options = in_payload(Kvps::decode_to_end(&mut payload, KvpKind::Generic))?;
        Ok(Some((Self { options }, used)))
    }
}

/// SUBSCRIBE: ask for a track's live objects. Opens a request stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscribe {
    pub request_id: u64,
    pub namespace: TrackNamespace,
    pub name: Vec<u8>,
    pub params: Kvps,
}

/// SUBSCRIBE_OK: the publisher accepted a SUBSCRIBE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeOk {
    pub track_alias: u64,
    pub params: Kvps,
    pub track_properties: Kvps,
}

/// REQUEST_OK: success for requests that have no richer response.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RequestOk {
    pub params: Kvps,
    pub track_properties: Kvps,
}

/// REQUEST_ERROR: the request failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestError {
    pub error_code: u64,
    pub retry_interval: u64,
    pub reason: Reason,
}

/// PUBLISH_DONE: the publisher has finished sending a subscription.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishDone {
    pub status_code: u64,
    pub stream_count: u64,
    pub reason: Reason,
}

/// PUBLISH_NAMESPACE: offer every track under a namespace. Opens a request stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishNamespace {
    pub request_id: u64,
    pub namespace: TrackNamespace,
    pub params: Kvps,
}

/// TRACK_STATUS: ask about a track without subscribing. Opens a request stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackStatus {
    pub request_id: u64,
    pub namespace: TrackNamespace,
    pub name: Vec<u8>,
    pub params: Kvps,
}

/// PUBLISH: push a track to the peer without waiting for a SUBSCRIBE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publish {
    pub request_id: u64,
    pub namespace: TrackNamespace,
    pub name: Vec<u8>,
    pub track_alias: u64,
    pub params: Kvps,
    pub track_properties: Kvps,
}

/// PUBLISH_OK: the subscriber accepted a PUBLISH.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PublishOk {
    pub params: Kvps,
}

/// Which objects a FETCH asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FetchKind {
    /// Fetch type 0x1: a range of a named track.
    Standalone {
        namespace: TrackNamespace,
        name: Vec<u8>,
        start: Location,
        end: Location,
    },
    /// Fetch type 0x2: groups before the largest of a SUBSCRIBE, counted back.
    RelativeJoining {
        joining_request_id: u64,
        joining_start: u64,
    },
    /// Fetch type 0x3: groups from an absolute group up to a SUBSCRIBE.
    AbsoluteJoining {
        joining_request_id: u64,
        joining_start: u64,
    },
}

/// FETCH: ask for past objects. Opens a request stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fetch {
    pub request_id: u64,
    pub kind: FetchKind,
    pub params: Kvps,
}

/// FETCH_OK: the publisher accepted a FETCH.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchOk {
    pub end_of_track: bool,
    pub end_location: Location,
    pub params: Kvps,
    pub track_properties: Kvps,
}

/// SUBSCRIBE_NAMESPACE: learn about namespaces under a prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeNamespace {
    pub request_id: u64,
    pub prefix: TrackNamespace,
    pub params: Kvps,
}

/// SUBSCRIBE_TRACKS: receive PUBLISH for every track under a prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeTracks {
    pub request_id: u64,
    pub prefix: TrackNamespace,
    pub params: Kvps,
}

/// NAMESPACE: a namespace under a SUBSCRIBE_NAMESPACE prefix became available.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Namespace {
    pub suffix: TrackNamespace,
}

/// NAMESPACE_DONE: a namespace under the prefix went away.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespaceDone {
    pub suffix: TrackNamespace,
}

/// PUBLISH_BLOCKED: a track under a SUBSCRIBE_TRACKS prefix could not be published.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishBlocked {
    pub suffix: TrackNamespace,
    pub name: Vec<u8>,
}

/// REQUEST_UPDATE: change the parameters of an open request. Uses a new Request ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestUpdate {
    pub request_id: u64,
    pub params: Kvps,
}

/// GOAWAY: the peer wants this session to move elsewhere.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GoAway {
    pub uri: Vec<u8>,
}

/// Every control message except SETUP.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    Subscribe(Subscribe),
    SubscribeOk(SubscribeOk),
    RequestOk(RequestOk),
    RequestError(RequestError),
    PublishDone(PublishDone),
    /// Ends a SUBSCRIBE from the subscriber's side. Not in draft-18, which
    /// cancels the request stream instead; moqqy 0.2 and older sent it, so
    /// it is still understood but no longer sent.
    Unsubscribe,
    PublishNamespace(PublishNamespace),
    /// Withdraws a PUBLISH_NAMESPACE. Not in draft-18 (see
    /// [`Message::Unsubscribe`]); understood but no longer sent.
    PublishNamespaceDone,
    TrackStatus(TrackStatus),
    Publish(Publish),
    PublishOk(PublishOk),
    Fetch(Fetch),
    FetchOk(FetchOk),
    SubscribeNamespace(SubscribeNamespace),
    SubscribeTracks(SubscribeTracks),
    Namespace(Namespace),
    NamespaceDone(NamespaceDone),
    PublishBlocked(PublishBlocked),
    RequestUpdate(RequestUpdate),
    GoAway(GoAway),
}

impl Message {
    /// The wire type id.
    pub fn type_id(&self) -> u64 {
        use msg_type::*;
        match self {
            Self::Subscribe(_) => SUBSCRIBE,
            Self::SubscribeOk(_) => SUBSCRIBE_OK,
            Self::RequestOk(_) => REQUEST_OK,
            Self::RequestError(_) => REQUEST_ERROR,
            Self::PublishDone(_) => PUBLISH_DONE,
            Self::Unsubscribe => UNSUBSCRIBE,
            Self::PublishNamespace(_) => PUBLISH_NAMESPACE,
            Self::PublishNamespaceDone => PUBLISH_NAMESPACE_DONE,
            Self::TrackStatus(_) => TRACK_STATUS,
            Self::Publish(_) => PUBLISH,
            Self::PublishOk(_) => PUBLISH_OK,
            Self::Fetch(_) => FETCH,
            Self::FetchOk(_) => FETCH_OK,
            Self::SubscribeNamespace(_) => SUBSCRIBE_NAMESPACE,
            Self::SubscribeTracks(_) => SUBSCRIBE_TRACKS,
            Self::Namespace(_) => NAMESPACE,
            Self::NamespaceDone(_) => NAMESPACE_DONE,
            Self::PublishBlocked(_) => PUBLISH_BLOCKED,
            Self::RequestUpdate(_) => REQUEST_UPDATE,
            Self::GoAway(_) => GOAWAY,
        }
    }

    /// The message name as the draft writes it.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Subscribe(_) => "SUBSCRIBE",
            Self::SubscribeOk(_) => "SUBSCRIBE_OK",
            Self::RequestOk(_) => "REQUEST_OK",
            Self::RequestError(_) => "REQUEST_ERROR",
            Self::PublishDone(_) => "PUBLISH_DONE",
            Self::Unsubscribe => "UNSUBSCRIBE",
            Self::PublishNamespace(_) => "PUBLISH_NAMESPACE",
            Self::PublishNamespaceDone => "PUBLISH_NAMESPACE_DONE",
            Self::TrackStatus(_) => "TRACK_STATUS",
            Self::Publish(_) => "PUBLISH",
            Self::PublishOk(_) => "PUBLISH_OK",
            Self::Fetch(_) => "FETCH",
            Self::FetchOk(_) => "FETCH_OK",
            Self::SubscribeNamespace(_) => "SUBSCRIBE_NAMESPACE",
            Self::SubscribeTracks(_) => "SUBSCRIBE_TRACKS",
            Self::Namespace(_) => "NAMESPACE",
            Self::NamespaceDone(_) => "NAMESPACE_DONE",
            Self::PublishBlocked(_) => "PUBLISH_BLOCKED",
            Self::RequestUpdate(_) => "REQUEST_UPDATE",
            Self::GoAway(_) => "GOAWAY",
        }
    }

    /// The Request ID carried by a message that opens a request stream.
    pub fn request_id(&self) -> Option<u64> {
        match self {
            Self::Subscribe(m) => Some(m.request_id),
            Self::PublishNamespace(m) => Some(m.request_id),
            Self::TrackStatus(m) => Some(m.request_id),
            Self::Publish(m) => Some(m.request_id),
            Self::Fetch(m) => Some(m.request_id),
            Self::SubscribeNamespace(m) => Some(m.request_id),
            Self::SubscribeTracks(m) => Some(m.request_id),
            Self::RequestUpdate(m) => Some(m.request_id),
            _ => None,
        }
    }

    /// True for messages that start a new request stream.
    pub fn is_request(&self) -> bool {
        self.request_id().is_some() && !matches!(self, Self::RequestUpdate(_))
    }

    fn encode_payload(&self, p: &mut Vec<u8>) -> Result<(), EncodeError> {
        match self {
            Self::Subscribe(m) => {
                m.request_id.encode(p)?;
                m.namespace.encode(p)?;
                encode_track_name(p, &m.name)?;
                m.params.encode_params(p)?;
            }
            Self::SubscribeOk(m) => {
                m.track_alias.encode(p)?;
                m.params.encode_params(p)?;
                m.track_properties.encode_pairs(KvpKind::Generic, p)?;
            }
            Self::RequestOk(m) => {
                m.params.encode_params(p)?;
                m.track_properties.encode_pairs(KvpKind::Generic, p)?;
            }
            Self::RequestError(m) => {
                m.error_code.encode(p)?;
                m.retry_interval.encode(p)?;
                m.reason.encode(p)?;
            }
            Self::PublishDone(m) => {
                m.status_code.encode(p)?;
                m.stream_count.encode(p)?;
                m.reason.encode(p)?;
            }
            Self::Unsubscribe | Self::PublishNamespaceDone => {}
            Self::PublishNamespace(m) => {
                m.request_id.encode(p)?;
                m.namespace.encode(p)?;
                m.params.encode_params(p)?;
            }
            Self::TrackStatus(m) => {
                m.request_id.encode(p)?;
                m.namespace.encode(p)?;
                encode_track_name(p, &m.name)?;
                m.params.encode_params(p)?;
            }
            Self::Publish(m) => {
                m.request_id.encode(p)?;
                m.namespace.encode(p)?;
                encode_track_name(p, &m.name)?;
                m.track_alias.encode(p)?;
                m.params.encode_params(p)?;
                m.track_properties.encode_pairs(KvpKind::Generic, p)?;
            }
            Self::PublishOk(m) => m.params.encode_params(p)?,
            Self::Fetch(m) => {
                m.request_id.encode(p)?;
                match &m.kind {
                    FetchKind::Standalone {
                        namespace,
                        name,
                        start,
                        end,
                    } => {
                        1u64.encode(p)?;
                        namespace.encode(p)?;
                        encode_track_name(p, name)?;
                        start.encode(p)?;
                        end.encode(p)?;
                    }
                    FetchKind::RelativeJoining {
                        joining_request_id,
                        joining_start,
                    } => {
                        2u64.encode(p)?;
                        joining_request_id.encode(p)?;
                        joining_start.encode(p)?;
                    }
                    FetchKind::AbsoluteJoining {
                        joining_request_id,
                        joining_start,
                    } => {
                        3u64.encode(p)?;
                        joining_request_id.encode(p)?;
                        joining_start.encode(p)?;
                    }
                }
                m.params.encode_params(p)?;
            }
            Self::FetchOk(m) => {
                (m.end_of_track as u8).encode(p)?;
                m.end_location.encode(p)?;
                m.params.encode_params(p)?;
                m.track_properties.encode_pairs(KvpKind::Generic, p)?;
            }
            Self::SubscribeNamespace(m) => {
                m.request_id.encode(p)?;
                m.prefix.encode(p)?;
                m.params.encode_params(p)?;
            }
            Self::SubscribeTracks(m) => {
                m.request_id.encode(p)?;
                m.prefix.encode(p)?;
                m.params.encode_params(p)?;
            }
            Self::Namespace(m) => m.suffix.encode(p)?,
            Self::NamespaceDone(m) => m.suffix.encode(p)?,
            Self::PublishBlocked(m) => {
                m.suffix.encode(p)?;
                encode_track_name(p, &m.name)?;
            }
            Self::RequestUpdate(m) => {
                m.request_id.encode(p)?;
                m.params.encode_params(p)?;
            }
            Self::GoAway(m) => encode_bytes(p, &m.uri, MAX_GOAWAY_URI)?,
        }
        Ok(())
    }

    /// Writes the framed message.
    pub fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        let mut payload = Vec::new();
        self.encode_payload(&mut payload)?;
        write_frame(buf, self.type_id(), &payload)
    }

    /// Convenience: the framed message as bytes.
    pub fn to_vec(&self) -> Result<Vec<u8>, EncodeError> {
        let mut v = Vec::new();
        self.encode(&mut v)?;
        Ok(v)
    }

    /// Parses one framed message from the front of `data`.
    ///
    /// Returns `Ok(None)` if more bytes are needed, otherwise the message and
    /// how many bytes it used. The payload must be used exactly.
    pub fn parse(data: &[u8]) -> Result<Option<(Self, usize)>, DecodeError> {
        let Some((ty, payload, used)) = split_frame(data)? else {
            return Ok(None);
        };
        let msg = in_payload(Self::decode_payload(ty, payload))?;
        Ok(Some((msg, used)))
    }

    fn decode_payload(ty: u64, mut p: &[u8]) -> Result<Self, DecodeError> {
        use msg_type::*;
        let p = &mut p;
        let msg = match ty {
            SUBSCRIBE => Self::Subscribe(Subscribe {
                request_id: u64::decode(p)?,
                namespace: TrackNamespace::decode(p)?,
                name: decode_track_name(p)?,
                params: Kvps::decode_params(p)?,
            }),
            SUBSCRIBE_OK => Self::SubscribeOk(SubscribeOk {
                track_alias: u64::decode(p)?,
                params: Kvps::decode_params(p)?,
                track_properties: Kvps::decode_to_end(p, KvpKind::Generic)?,
            }),
            REQUEST_OK => Self::RequestOk(RequestOk {
                params: Kvps::decode_params(p)?,
                track_properties: Kvps::decode_to_end(p, KvpKind::Generic)?,
            }),
            REQUEST_ERROR => Self::RequestError(RequestError {
                error_code: u64::decode(p)?,
                retry_interval: u64::decode(p)?,
                reason: Reason::decode(p)?,
            }),
            PUBLISH_DONE => Self::PublishDone(PublishDone {
                status_code: u64::decode(p)?,
                stream_count: u64::decode(p)?,
                reason: Reason::decode(p)?,
            }),
            UNSUBSCRIBE => Self::Unsubscribe,
            PUBLISH_NAMESPACE_DONE => Self::PublishNamespaceDone,
            PUBLISH_NAMESPACE => Self::PublishNamespace(PublishNamespace {
                request_id: u64::decode(p)?,
                namespace: TrackNamespace::decode(p)?,
                params: Kvps::decode_params(p)?,
            }),
            TRACK_STATUS => Self::TrackStatus(TrackStatus {
                request_id: u64::decode(p)?,
                namespace: TrackNamespace::decode(p)?,
                name: decode_track_name(p)?,
                params: Kvps::decode_params(p)?,
            }),
            PUBLISH => Self::Publish(Publish {
                request_id: u64::decode(p)?,
                namespace: TrackNamespace::decode(p)?,
                name: decode_track_name(p)?,
                track_alias: u64::decode(p)?,
                params: Kvps::decode_params(p)?,
                track_properties: Kvps::decode_to_end(p, KvpKind::Generic)?,
            }),
            PUBLISH_OK => Self::PublishOk(PublishOk {
                params: Kvps::decode_params(p)?,
            }),
            FETCH => {
                let request_id = u64::decode(p)?;
                let kind = match u64::decode(p)? {
                    1 => FetchKind::Standalone {
                        namespace: TrackNamespace::decode(p)?,
                        name: decode_track_name(p)?,
                        start: Location::decode(p)?,
                        end: Location::decode(p)?,
                    },
                    2 => FetchKind::RelativeJoining {
                        joining_request_id: u64::decode(p)?,
                        joining_start: u64::decode(p)?,
                    },
                    3 => FetchKind::AbsoluteJoining {
                        joining_request_id: u64::decode(p)?,
                        joining_start: u64::decode(p)?,
                    },
                    _ => return Err(DecodeError::Invalid("fetch type")),
                };
                Self::Fetch(Fetch {
                    request_id,
                    kind,
                    params: Kvps::decode_params(p)?,
                })
            }
            FETCH_OK => Self::FetchOk(FetchOk {
                end_of_track: match u8::decode(p)? {
                    0 => false,
                    1 => true,
                    _ => return Err(DecodeError::Invalid("end of track flag")),
                },
                end_location: Location::decode(p)?,
                params: Kvps::decode_params(p)?,
                track_properties: Kvps::decode_to_end(p, KvpKind::Generic)?,
            }),
            SUBSCRIBE_NAMESPACE => Self::SubscribeNamespace(SubscribeNamespace {
                request_id: u64::decode(p)?,
                prefix: TrackNamespace::decode_with_min(p, 0)?,
                params: Kvps::decode_params(p)?,
            }),
            SUBSCRIBE_TRACKS => Self::SubscribeTracks(SubscribeTracks {
                request_id: u64::decode(p)?,
                prefix: TrackNamespace::decode_with_min(p, 0)?,
                params: Kvps::decode_params(p)?,
            }),
            NAMESPACE => Self::Namespace(Namespace {
                suffix: TrackNamespace::decode_with_min(p, 0)?,
            }),
            NAMESPACE_DONE => Self::NamespaceDone(NamespaceDone {
                suffix: TrackNamespace::decode_with_min(p, 0)?,
            }),
            PUBLISH_BLOCKED => Self::PublishBlocked(PublishBlocked {
                suffix: TrackNamespace::decode_with_min(p, 0)?,
                name: decode_track_name(p)?,
            }),
            REQUEST_UPDATE => Self::RequestUpdate(RequestUpdate {
                request_id: u64::decode(p)?,
                params: Kvps::decode_params(p)?,
            }),
            GOAWAY => Self::GoAway(GoAway {
                uri: decode_bytes(p, MAX_GOAWAY_URI)?,
            }),
            other => return Err(DecodeError::UnknownMessage(other)),
        };
        if p.has_remaining() {
            return Err(DecodeError::Invalid("trailing bytes in message"));
        }
        match &msg {
            Self::Subscribe(Subscribe {
                namespace, name, ..
            })
            | Self::TrackStatus(TrackStatus {
                namespace, name, ..
            })
            | Self::Publish(Publish {
                namespace, name, ..
            })
            | Self::Fetch(Fetch {
                kind:
                    FetchKind::Standalone {
                        namespace, name, ..
                    },
                ..
            }) => check_full_track_name(namespace, name)?,
            _ => {}
        }
        Ok(msg)
    }
}

#[cfg(test)]
mod tests;
