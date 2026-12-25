//! MoQ Transport draft-18 data plane: subgroup streams, fetch streams and
//! datagrams.
//!
//! Encoding is a handful of pure functions. Decoding a stream is done by
//! [`DataStreamDecoder`], a sans-io state machine: push bytes in as they
//! arrive and poll for [`DataEvent`]s. Payloads are handed out in chunks as
//! they arrive, so a large object never has to be buffered whole.

mod fetch;

pub use fetch::*;

use crate::coding::{Decode, DecodeError, Encode, EncodeError, Kvps};
use crate::message::GroupOrder;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::collections::VecDeque;

/// Stream type of a FETCH response stream.
pub const FETCH_HEADER: u64 = 0x05;
/// Default publisher priority when a header leaves it out.
pub const DEFAULT_PRIORITY: u8 = 128;

/// Status of an object with no payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectStatus {
    Normal = 0x0,
    EndOfGroup = 0x3,
    EndOfTrack = 0x4,
}

impl ObjectStatus {
    pub fn from_u64(v: u64) -> Result<Self, DecodeError> {
        match v {
            0x0 => Ok(Self::Normal),
            0x3 => Ok(Self::EndOfGroup),
            0x4 => Ok(Self::EndOfTrack),
            _ => Err(DecodeError::Invalid("object status")),
        }
    }
}

/// How a subgroup header gives its Subgroup ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubgroupId {
    /// Subgroup 0, not on the wire.
    Zero,
    /// The ID of the first object on the stream, not on the wire.
    FirstObject,
    /// Written in the header.
    Explicit(u64),
}

/// Header of a subgroup stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubgroupHeader {
    pub track_alias: u64,
    pub group_id: u64,
    pub subgroup_id: SubgroupId,
    /// `None` means the track's default priority applies.
    pub publisher_priority: Option<u8>,
    /// Every object on the stream carries a properties field.
    pub has_properties: bool,
    /// The stream ends with the last object of the group.
    pub end_of_group: bool,
    /// The stream starts with the group's first object.
    pub first_object: bool,
}

impl SubgroupHeader {
    /// A plain header: explicit subgroup, explicit priority, no properties.
    pub fn new(track_alias: u64, group_id: u64, subgroup_id: u64, priority: u8) -> Self {
        Self {
            track_alias,
            group_id,
            subgroup_id: SubgroupId::Explicit(subgroup_id),
            publisher_priority: Some(priority),
            has_properties: false,
            end_of_group: false,
            first_object: false,
        }
    }

    /// The stream type byte for this header.
    pub fn stream_type(&self) -> u64 {
        let mut t = 0x10;
        if self.has_properties {
            t |= 0x01;
        }
        t |= match self.subgroup_id {
            SubgroupId::Zero => 0x00,
            SubgroupId::FirstObject => 0x02,
            SubgroupId::Explicit(_) => 0x04,
        };
        if self.end_of_group {
            t |= 0x08;
        }
        if self.publisher_priority.is_none() {
            t |= 0x20;
        }
        if self.first_object {
            t |= 0x40;
        }
        t
    }

    /// True if `t` is a valid subgroup stream type.
    pub fn is_subgroup_type(t: u64) -> bool {
        t < 0x80 && t & 0x10 != 0 && t & 0x06 != 0x06
    }

    pub fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        self.stream_type().encode(buf)?;
        self.track_alias.encode(buf)?;
        self.group_id.encode(buf)?;
        if let SubgroupId::Explicit(id) = self.subgroup_id {
            id.encode(buf)?;
        }
        if let Some(p) = self.publisher_priority {
            p.encode(buf)?;
        }
        Ok(())
    }

    fn decode_after_type<B: Buf>(t: u64, buf: &mut B) -> Result<Self, DecodeError> {
        let track_alias = u64::decode(buf)?;
        let group_id = u64::decode(buf)?;
        let subgroup_id = match t & 0x06 {
            0x00 => SubgroupId::Zero,
            0x02 => SubgroupId::FirstObject,
            _ => SubgroupId::Explicit(u64::decode(buf)?),
        };
        let publisher_priority = if t & 0x20 != 0 {
            None
        } else {
            Some(u8::decode(buf)?)
        };
        Ok(Self {
            track_alias,
            group_id,
            subgroup_id,
            publisher_priority,
            has_properties: t & 0x01 != 0,
            end_of_group: t & 0x08 != 0,
            first_object: t & 0x40 != 0,
        })
    }
}

/// The part of an object that comes before its payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectHeader {
    pub object_id: u64,
    pub properties: Kvps,
    pub payload_len: u64,
    /// Present when `payload_len` is zero.
    pub status: Option<ObjectStatus>,
}

/// Writes objects on a subgroup stream, tracking the Object ID deltas.
#[derive(Debug, Clone)]
pub struct SubgroupEncoder {
    has_properties: bool,
    prev: Option<u64>,
}

impl SubgroupEncoder {
    /// Writes the stream header and returns the encoder for its objects.
    pub fn new<B: BufMut>(header: &SubgroupHeader, buf: &mut B) -> Result<Self, EncodeError> {
        header.encode(buf)?;
        Ok(Self {
            has_properties: header.has_properties,
            prev: None,
        })
    }

    fn delta(&mut self, object_id: u64) -> Result<u64, EncodeError> {
        let delta = match self.prev {
            None => object_id,
            Some(p) => object_id
                .checked_sub(p)
                .and_then(|d| d.checked_sub(1))
                .ok_or(EncodeError::Invalid("object ids must increase"))?,
        };
        self.prev = Some(object_id);
        Ok(delta)
    }

    fn properties<B: BufMut>(&self, props: &Kvps, buf: &mut B) -> Result<(), EncodeError> {
        if self.has_properties {
            props.encode_length_prefixed(buf)
        } else if props.is_empty() {
            Ok(())
        } else {
            Err(EncodeError::Invalid("stream header has no properties flag"))
        }
    }

    /// Writes an object's header. The caller writes `payload_len` bytes next.
    pub fn object<B: BufMut>(
        &mut self,
        object_id: u64,
        properties: &Kvps,
        payload_len: u64,
        buf: &mut B,
    ) -> Result<(), EncodeError> {
        if payload_len == 0 {
            return self.status(object_id, properties, ObjectStatus::Normal, buf);
        }
        let d = self.delta(object_id)?;
        d.encode(buf)?;
        self.properties(properties, buf)?;
        payload_len.encode(buf)
    }

    /// Writes an object with no payload, carrying a status.
    pub fn status<B: BufMut>(
        &mut self,
        object_id: u64,
        properties: &Kvps,
        status: ObjectStatus,
        buf: &mut B,
    ) -> Result<(), EncodeError> {
        let d = self.delta(object_id)?;
        d.encode(buf)?;
        self.properties(properties, buf)?;
        0u64.encode(buf)?;
        (status as u64).encode(buf)
    }
}

/// What a data stream turned out to be, and what is on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DataEvent {
    /// A subgroup stream started.
    Subgroup(SubgroupHeader),
    /// A FETCH response stream started. Call
    /// [`DataStreamDecoder::set_fetch_order`] before polling again if the
    /// FETCH asked for descending groups.
    Fetch { request_id: u64 },
    /// An object on a subgroup stream. Its payload follows as [`DataEvent::Payload`].
    Object(ObjectHeader),
    /// An object or range record on a fetch stream.
    FetchRecord(FetchRecord),
    /// Part of the current object's payload.
    Payload(Bytes),
    /// The current object's payload is complete.
    ObjectEnd,
}

#[derive(Debug)]
enum State {
    Type,
    Subgroup {
        has_properties: bool,
        prev: Option<u64>,
    },
    Fetch(FetchRecordDecoder),
    Payload {
        remaining: u64,
        then: Box<State>,
    },
    Failed,
}

/// The bytes a [`DataStreamDecoder`] holds: the chunks as they arrived.
///
/// Payloads are cut straight out of the chunks, so an object's bytes are
/// not copied on their way through. Only a header that straddles two
/// chunks is joined into one, growing geometrically so a long header is
/// copied a bounded number of times.
#[derive(Debug, Default)]
struct Chunks {
    queue: VecDeque<Bytes>,
    len: usize,
}

impl Chunks {
    fn push(&mut self, b: Bytes) {
        if !b.is_empty() {
            self.len += b.len();
            self.queue.push_back(b);
        }
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Runs `f` on the buffered bytes from the front. On success the bytes
    /// it read are consumed. A short read with more chunks waiting joins
    /// the front chunks and tries again; with none, it is `Ok(None)`.
    fn parse<T>(
        &mut self,
        mut f: impl FnMut(&mut &[u8]) -> Result<T, DecodeError>,
    ) -> Result<Option<T>, DecodeError> {
        loop {
            let Some(front) = self.queue.front() else {
                return Ok(None);
            };
            let mut view = &front[..];
            match f(&mut view) {
                Ok(v) => {
                    let used = front.len() - view.len();
                    self.advance(used);
                    return Ok(Some(v));
                }
                Err(DecodeError::Short) if self.queue.len() > 1 => self.join_front(),
                Err(DecodeError::Short) => return Ok(None),
                Err(e) => return Err(e),
            }
        }
    }

    /// Joins the front chunk with those after it until it has at least
    /// doubled, or every chunk is in it.
    fn join_front(&mut self) {
        let first = self.queue.pop_front().expect("a front chunk");
        let target = first.len().saturating_mul(2);
        let mut joined = BytesMut::from(&first[..]);
        while joined.len() < target || joined.len() == first.len() {
            let Some(next) = self.queue.pop_front() else {
                break;
            };
            joined.extend_from_slice(&next);
        }
        self.queue.push_front(joined.freeze());
    }

    fn advance(&mut self, mut n: usize) {
        self.len -= n;
        while n > 0 {
            let front = self.queue.front_mut().expect("advance within the buffer");
            if front.len() <= n {
                n -= front.len();
                self.queue.pop_front();
            } else {
                front.advance(n);
                n = 0;
            }
        }
    }

    /// Up to `max` bytes from the front chunk, without copying.
    fn take(&mut self, max: usize) -> Option<Bytes> {
        let front = self.queue.front_mut()?;
        let b = if front.len() <= max {
            self.queue.pop_front().expect("front chunk")
        } else {
            front.split_to(max)
        };
        self.len -= b.len();
        Some(b)
    }
}

/// Sans-io decoder for one incoming unidirectional data stream.
#[derive(Debug)]
pub struct DataStreamDecoder {
    buf: Chunks,
    state: State,
    fin: bool,
}

impl Default for DataStreamDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl DataStreamDecoder {
    pub fn new() -> Self {
        Self {
            buf: Chunks::default(),
            state: State::Type,
            fin: false,
        }
    }

    /// Adds bytes read from the stream (copied; see
    /// [`DataStreamDecoder::push_bytes`]).
    pub fn push(&mut self, data: &[u8]) {
        self.buf.push(Bytes::copy_from_slice(data));
    }

    /// Adds bytes read from the stream without copying them. Payloads
    /// handed out as [`DataEvent::Payload`] are slices of these.
    pub fn push_bytes(&mut self, data: Bytes) {
        self.buf.push(data);
    }

    /// Marks the end of the stream.
    pub fn finish(&mut self) {
        self.fin = true;
    }

    /// Sets the group order a FETCH response uses (ascending unless told).
    pub fn set_fetch_order(&mut self, order: GroupOrder) {
        if let State::Fetch(d) = &mut self.state {
            d.set_order(order);
        }
    }

    /// True when the stream ended cleanly at an object boundary.
    pub fn is_done(&self) -> bool {
        self.fin
            && self.buf.is_empty()
            && matches!(self.state, State::Subgroup { .. } | State::Fetch(_))
    }

    /// Returns the next event, `Ok(None)` when more bytes are needed.
    pub fn poll(&mut self) -> Result<Option<DataEvent>, DecodeError> {
        let r = self.step();
        if r.is_err() {
            self.state = State::Failed;
        }
        match r {
            Ok(None) if self.fin && !self.is_done() && !matches!(self.state, State::Failed) => {
                self.state = State::Failed;
                Err(DecodeError::Invalid("data stream ended mid-object"))
            }
            r => r,
        }
    }

    // A header is parsed from a view of the buffered bytes, and consumed
    // only once all of it decodes, so a short read retries from the same
    // byte. Payloads are different: once the header gives their length,
    // each chunk that arrives can be handed out.
    fn step(&mut self) -> Result<Option<DataEvent>, DecodeError> {
        match &mut self.state {
            State::Failed => Err(DecodeError::Invalid("data stream already failed")),
            State::Type => {
                let header = self.buf.parse(|view| {
                    let t = u64::decode(view)?;
                    if t == FETCH_HEADER {
                        Ok(Err(u64::decode(view)?))
                    } else if SubgroupHeader::is_subgroup_type(t) {
                        Ok(Ok(SubgroupHeader::decode_after_type(t, view)?))
                    } else {
                        Err(DecodeError::UnknownStreamType(t))
                    }
                })?;
                Ok(header.map(|h| match h {
                    Err(request_id) => {
                        self.state = State::Fetch(FetchRecordDecoder::new(GroupOrder::Ascending));
                        DataEvent::Fetch { request_id }
                    }
                    Ok(h) => {
                        self.state = State::Subgroup {
                            has_properties: h.has_properties,
                            prev: None,
                        };
                        DataEvent::Subgroup(h)
                    }
                }))
            }
            State::Subgroup {
                has_properties,
                prev,
            } => {
                let has_properties = *has_properties;
                let Some((delta, properties, payload_len, status)) = self.buf.parse(|view| {
                    let delta = u64::decode(view)?;
                    let properties = if has_properties {
                        Kvps::decode_length_prefixed(view)?
                    } else {
                        Kvps::new()
                    };
                    let payload_len = u64::decode(view)?;
                    let status = if payload_len == 0 {
                        Some(ObjectStatus::from_u64(u64::decode(view)?)?)
                    } else {
                        None
                    };
                    Ok((delta, properties, payload_len, status))
                })?
                else {
                    return Ok(None);
                };
                let object_id = match *prev {
                    None => delta,
                    Some(p) => p
                        .checked_add(delta)
                        .and_then(|v| v.checked_add(1))
                        .ok_or(DecodeError::Invalid("object id overflow"))?,
                };
                *prev = Some(object_id);
                self.start_payload(payload_len);
                Ok(Some(DataEvent::Object(ObjectHeader {
                    object_id,
                    properties,
                    payload_len,
                    status,
                })))
            }
            State::Fetch(dec) => {
                let Some(rec) = self.buf.parse(|view| dec.decode(view))? else {
                    return Ok(None);
                };
                if let FetchRecord::Object(o) = &rec {
                    self.start_payload(o.payload_len);
                }
                Ok(Some(DataEvent::FetchRecord(rec)))
            }
            State::Payload { remaining, .. } => {
                if *remaining == 0 {
                    let State::Payload { then, .. } =
                        std::mem::replace(&mut self.state, State::Failed)
                    else {
                        unreachable!()
                    };
                    self.state = *then;
                    return Ok(Some(DataEvent::ObjectEnd));
                }
                let max = usize::try_from(*remaining).unwrap_or(usize::MAX);
                let Some(chunk) = self.buf.take(max) else {
                    return Ok(None);
                };
                *remaining -= chunk.len() as u64;
                Ok(Some(DataEvent::Payload(chunk)))
            }
        }
    }

    /// After an object header: its payload comes next, if it has one.
    fn start_payload(&mut self, len: u64) {
        if len > 0 {
            let then = std::mem::replace(&mut self.state, State::Failed);
            self.state = State::Payload {
                remaining: len,
                then: Box::new(then),
            };
        }
    }
}

/// An object sent as a QUIC datagram.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Datagram {
    pub track_alias: u64,
    pub group_id: u64,
    pub object_id: u64,
    /// `None` means the track's default priority.
    pub publisher_priority: Option<u8>,
    pub properties: Kvps,
    /// The last object of its group. Only for payload datagrams.
    pub end_of_group: bool,
    pub content: DatagramContent,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatagramContent {
    Payload(Bytes),
    Status(ObjectStatus),
}

impl Datagram {
    pub fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        let mut t = 0u64;
        if !self.properties.is_empty() {
            t |= 0x01;
        }
        let is_status = matches!(self.content, DatagramContent::Status(_));
        if self.end_of_group {
            if is_status {
                return Err(EncodeError::Invalid("status datagram cannot end a group"));
            }
            t |= 0x02;
        }
        if self.object_id == 0 {
            t |= 0x04;
        }
        if self.publisher_priority.is_none() {
            t |= 0x08;
        }
        if is_status {
            t |= 0x20;
        }
        t.encode(buf)?;
        self.track_alias.encode(buf)?;
        self.group_id.encode(buf)?;
        if self.object_id != 0 {
            self.object_id.encode(buf)?;
        }
        if let Some(p) = self.publisher_priority {
            p.encode(buf)?;
        }
        if !self.properties.is_empty() {
            self.properties.encode_length_prefixed(buf)?;
        }
        match &self.content {
            DatagramContent::Payload(p) => buf.put_slice(p),
            DatagramContent::Status(s) => (*s as u64).encode(buf)?,
        }
        Ok(())
    }

    pub fn to_vec(&self) -> Result<Vec<u8>, EncodeError> {
        let mut v = Vec::new();
        self.encode(&mut v)?;
        Ok(v)
    }

    /// Decodes a whole datagram, copying its payload.
    pub fn decode(data: &[u8]) -> Result<Self, DecodeError> {
        Self::decode_bytes(Bytes::copy_from_slice(data))
    }

    /// Decodes a whole datagram; the payload is a slice of `data`, with no
    /// copy.
    pub fn decode_bytes(data: Bytes) -> Result<Self, DecodeError> {
        let mut b = &data[..];
        let r = Self::decode_inner(&mut b).map(|(mut d, rest)| {
            if let DatagramContent::Payload(p) = &mut d.content {
                *p = data.slice(data.len() - rest..);
            }
            d
        });
        r.map_err(|e| match e {
            DecodeError::Short => DecodeError::Invalid("datagram too short"),
            e => e,
        })
    }

    /// The datagram with an empty payload, and how many bytes the payload
    /// takes at the end.
    fn decode_inner(b: &mut &[u8]) -> Result<(Self, usize), DecodeError> {
        let t = u64::decode(b)?;
        let valid = t <= 0x0f || matches!(t, 0x20 | 0x21 | 0x24 | 0x25 | 0x28 | 0x29 | 0x2c | 0x2d);
        if !valid {
            return Err(DecodeError::Invalid("datagram type"));
        }
        let track_alias = u64::decode(b)?;
        let group_id = u64::decode(b)?;
        let object_id = if t & 0x04 != 0 { 0 } else { u64::decode(b)? };
        let publisher_priority = if t & 0x08 != 0 {
            None
        } else {
            Some(u8::decode(b)?)
        };
        let properties = if t & 0x01 != 0 {
            let p = Kvps::decode_length_prefixed(b)?;
            if p.is_empty() {
                return Err(DecodeError::Invalid("empty datagram properties"));
            }
            p
        } else {
            Kvps::new()
        };
        let content = if t & 0x20 != 0 {
            let s = ObjectStatus::from_u64(u64::decode(b)?)?;
            if b.has_remaining() {
                return Err(DecodeError::Invalid("trailing bytes after datagram status"));
            }
            DatagramContent::Status(s)
        } else {
            DatagramContent::Payload(Bytes::new())
        };
        let payload_len = b.len();
        let d = Self {
            track_alias,
            group_id,
            object_id,
            publisher_priority,
            properties,
            end_of_group: t & 0x02 != 0,
            content,
        };
        Ok((d, payload_len))
    }
}

#[cfg(test)]
mod tests;
