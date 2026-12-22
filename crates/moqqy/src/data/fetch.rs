//! FETCH response records (draft-18 §11.4.4).
//!
//! Each record starts with a flags varint. Group, subgroup, object and
//! priority fields can be left out when they follow from the record before,
//! so both sides keep a little "prior record" state.

use crate::coding::{Decode, DecodeError, Encode, EncodeError, Kvps, Location};
use crate::message::GroupOrder;
use bytes::{Buf, BufMut};

const SUBGROUP_MASK: u64 = 0x03;
const OBJECT_ID_PRESENT: u64 = 0x04;
const GROUP_ID_PRESENT: u64 = 0x08;
const PRIORITY_PRESENT: u64 = 0x10;
const PROPERTIES_PRESENT: u64 = 0x20;
const DATAGRAM: u64 = 0x40;
const END_NOT_EXIST: u64 = 0x8c;
const END_UNKNOWN: u64 = 0x10c;

/// One object on a FETCH stream. Its payload follows the record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchObject {
    pub group_id: u64,
    /// `None` when the object was published as a datagram.
    pub subgroup_id: Option<u64>,
    pub object_id: u64,
    pub publisher_priority: u8,
    pub properties: Kvps,
    pub payload_len: u64,
}

impl FetchObject {
    pub fn location(&self) -> Location {
        Location::new(self.group_id, self.object_id)
    }
}

/// A record on a FETCH stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FetchRecord {
    Object(FetchObject),
    /// Objects up to and including `end` do not exist.
    NotExist {
        end: Location,
    },
    /// The status of objects up to and including `end` is unknown.
    Unknown {
        end: Location,
    },
}

impl FetchRecord {
    pub fn location(&self) -> Location {
        match self {
            Self::Object(o) => o.location(),
            Self::NotExist { end } | Self::Unknown { end } => *end,
        }
    }
}

// Delta fields have two different baselines. A skipped range advances
// the location for the next group/object delta, but carries no priority
// or subgroup. Those come from the last actual object. A datagram does
// update priority and clears the previous stream's subgroup.
#[derive(Debug, Clone, Copy, Default)]
struct Prior {
    location: Option<Location>,
    /// The last object supplies a subgroup only if it was sent on a stream.
    subgroup: Option<u64>,
    priority: Option<u8>,
}

impl Prior {
    fn observe(&mut self, r: &FetchRecord) {
        match r {
            FetchRecord::Object(o) => {
                self.location = Some(o.location());
                self.subgroup = o.subgroup_id;
                self.priority = Some(o.publisher_priority);
            }
            FetchRecord::NotExist { end } | FetchRecord::Unknown { end } => {
                self.location = Some(*end)
            }
        }
    }

    fn subgroup(&self) -> Result<u64, DecodeError> {
        self.subgroup
            .ok_or(DecodeError::Invalid("no prior subgroup"))
    }
}

fn bad(what: &'static str) -> DecodeError {
    DecodeError::Invalid(what)
}

/// Decodes consecutive records of one FETCH stream.
#[derive(Debug, Clone)]
pub struct FetchRecordDecoder {
    order: GroupOrder,
    prior: Prior,
}

impl FetchRecordDecoder {
    pub fn new(order: GroupOrder) -> Self {
        Self {
            order,
            prior: Prior::default(),
        }
    }

    pub fn set_order(&mut self, order: GroupOrder) {
        self.order = order;
    }

    /// Decodes one record. On error (including a short read) the state is
    /// unchanged, so the caller can retry with more bytes.
    pub fn decode<B: Buf>(&mut self, buf: &mut B) -> Result<FetchRecord, DecodeError> {
        let flags = u64::decode(buf)?;
        let rec = match flags {
            END_NOT_EXIST => FetchRecord::NotExist {
                end: Location::decode(buf)?,
            },
            END_UNKNOWN => FetchRecord::Unknown {
                end: Location::decode(buf)?,
            },
            0x80.. => return Err(bad("fetch record flags")),
            _ => FetchRecord::Object(self.object(flags, buf)?),
        };
        self.prior.observe(&rec);
        Ok(rec)
    }

    fn object<B: Buf>(&self, flags: u64, buf: &mut B) -> Result<FetchObject, DecodeError> {
        let prior = self.prior;
        let group_present = flags & GROUP_ID_PRESENT != 0;
        let group_id = match (group_present, prior.location) {
            (true, None) => u64::decode(buf)?,
            (true, Some(p)) => {
                let step = u64::decode(buf)?.checked_add(1).ok_or(bad("group delta"))?;
                match self.order {
                    GroupOrder::Descending => p.group.checked_sub(step),
                    GroupOrder::Ascending => p.group.checked_add(step),
                }
                .ok_or(bad("group delta"))?
            }
            (false, Some(p)) => p.group,
            (false, None) => return Err(bad("first fetch record needs a group")),
        };
        let subgroup_id = if flags & DATAGRAM != 0 {
            if flags & SUBGROUP_MASK != 0 {
                return Err(bad("datagram record with subgroup"));
            }
            None
        } else {
            Some(match flags & SUBGROUP_MASK {
                0 => 0,
                1 => prior.subgroup()?,
                2 => prior
                    .subgroup()?
                    .checked_add(1)
                    .ok_or(bad("subgroup overflow"))?,
                _ => u64::decode(buf)?,
            })
        };
        let object_id = match (flags & OBJECT_ID_PRESENT != 0, prior.location) {
            (true, None) => u64::decode(buf)?,
            (true, Some(_)) if group_present => u64::decode(buf)?,
            (true, Some(p)) => p
                .object
                .checked_add(u64::decode(buf)?)
                .ok_or(bad("object delta"))?,
            (false, Some(p)) => p.object.checked_add(1).ok_or(bad("object delta"))?,
            (false, None) => return Err(bad("first fetch record needs an object")),
        };
        let publisher_priority = if flags & PRIORITY_PRESENT != 0 {
            u8::decode(buf)?
        } else {
            prior.priority.ok_or(bad("no prior priority"))?
        };
        let properties = if flags & PROPERTIES_PRESENT != 0 {
            Kvps::decode_length_prefixed(buf)?
        } else {
            Kvps::new()
        };
        let payload_len = u64::decode(buf)?;
        Ok(FetchObject {
            group_id,
            subgroup_id,
            object_id,
            publisher_priority,
            properties,
            payload_len,
        })
    }
}

/// Encodes consecutive records of one FETCH stream as compactly as allowed.
#[derive(Debug, Clone)]
pub struct FetchRecordEncoder {
    order: GroupOrder,
    prior: Prior,
}

impl FetchRecordEncoder {
    pub fn new(order: GroupOrder) -> Self {
        Self {
            order,
            prior: Prior::default(),
        }
    }

    /// Writes the FETCH_HEADER that starts a fetch response stream.
    pub fn header<B: BufMut>(request_id: u64, buf: &mut B) -> Result<(), EncodeError> {
        super::FETCH_HEADER.encode(buf)?;
        request_id.encode(buf)
    }

    /// Writes one record. For an object, the caller writes the payload next.
    pub fn encode<B: BufMut>(&mut self, rec: &FetchRecord, buf: &mut B) -> Result<(), EncodeError> {
        // Stage the record before updating either the caller's bytes or
        // the delta baseline. A rejected record must leave both aligned
        // with the last record the peer can actually decode.
        let mut out = Vec::new();
        match rec {
            FetchRecord::Object(o) => self.object(o, &mut out)?,
            FetchRecord::NotExist { end } => {
                END_NOT_EXIST.encode(&mut out)?;
                end.encode(&mut out)?;
            }
            FetchRecord::Unknown { end } => {
                END_UNKNOWN.encode(&mut out)?;
                end.encode(&mut out)?;
            }
        }
        buf.put_slice(&out);
        self.prior.observe(rec);
        Ok(())
    }

    fn object(&self, o: &FetchObject, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        let prior = self.prior;
        let mut flags = 0;
        let mut group_field = None;
        let mut object_field = None;
        match prior.location {
            None => {
                flags |= GROUP_ID_PRESENT | OBJECT_ID_PRESENT;
                group_field = Some(o.group_id);
                object_field = Some(o.object_id);
            }
            Some(p) if p.group == o.group_id => {
                if p.object.checked_add(1) != Some(o.object_id) {
                    let d = o
                        .object_id
                        .checked_sub(p.object)
                        .ok_or(EncodeError::Invalid("object ids must not go back"))?;
                    flags |= OBJECT_ID_PRESENT;
                    object_field = Some(d);
                }
            }
            Some(p) => {
                let distance = match self.order {
                    GroupOrder::Descending => p.group.checked_sub(o.group_id),
                    GroupOrder::Ascending => o.group_id.checked_sub(p.group),
                }
                .ok_or(EncodeError::Invalid("group goes against the fetch order"))?;
                flags |= GROUP_ID_PRESENT;
                group_field = Some(distance - 1);
                if p.object.checked_add(1) != Some(o.object_id) {
                    flags |= OBJECT_ID_PRESENT;
                    object_field = Some(o.object_id);
                }
            }
        }
        let mut subgroup_field = None;
        match o.subgroup_id {
            None => flags |= DATAGRAM,
            Some(0) => {}
            Some(s) => {
                let prev = prior.subgroup;
                if prev == Some(s) {
                    flags |= 1;
                } else if prev.and_then(|p| p.checked_add(1)) == Some(s) {
                    flags |= 2;
                } else {
                    flags |= 3;
                    subgroup_field = Some(s);
                }
            }
        }
        if prior.priority != Some(o.publisher_priority) {
            flags |= PRIORITY_PRESENT;
        }
        if !o.properties.is_empty() {
            flags |= PROPERTIES_PRESENT;
        }
        flags.encode(out)?;
        if let Some(g) = group_field {
            g.encode(out)?;
        }
        if let Some(s) = subgroup_field {
            s.encode(out)?;
        }
        if let Some(ob) = object_field {
            ob.encode(out)?;
        }
        if flags & PRIORITY_PRESENT != 0 {
            o.publisher_priority.encode(out)?;
        }
        if flags & PROPERTIES_PRESENT != 0 {
            o.properties.encode_length_prefixed(out)?;
        }
        o.payload_len.encode(out)
    }
}
