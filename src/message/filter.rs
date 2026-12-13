//! Typed helpers for the message parameters the session uses most.

use crate::coding::{param, Decode, DecodeError, Encode, Kvps, Location, Value};

/// SUBSCRIPTION_FILTER parameter (0x21): where a subscription starts and ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriptionFilter {
    /// Start at the next group to begin.
    NextGroupStart,
    /// Start at the largest object the publisher has.
    LargestObject,
    /// Start at a location and keep going.
    AbsoluteStart(Location),
    /// Start at a location and stop after `end_group`.
    AbsoluteRange { start: Location, end_group: u64 },
}

impl SubscriptionFilter {
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut v = Vec::new();
        // Encoding into a Vec cannot fail for these values.
        match self {
            Self::NextGroupStart => 1u64.encode(&mut v).unwrap(),
            Self::LargestObject => 2u64.encode(&mut v).unwrap(),
            Self::AbsoluteStart(l) => {
                3u64.encode(&mut v).unwrap();
                l.encode(&mut v).unwrap();
            }
            Self::AbsoluteRange { start, end_group } => {
                4u64.encode(&mut v).unwrap();
                start.encode(&mut v).unwrap();
                end_group.encode(&mut v).unwrap();
            }
        }
        v
    }

    pub fn from_bytes(mut b: &[u8]) -> Result<Self, DecodeError> {
        let b = &mut b;
        let f = match u64::decode(b)? {
            1 => Self::NextGroupStart,
            2 => Self::LargestObject,
            3 => Self::AbsoluteStart(Location::decode(b)?),
            4 => {
                let start = Location::decode(b)?;
                let end_group = u64::decode(b)?;
                if end_group < start.group {
                    return Err(DecodeError::Invalid("filter end before start"));
                }
                Self::AbsoluteRange { start, end_group }
            }
            _ => return Err(DecodeError::Invalid("filter type")),
        };
        if !b.is_empty() {
            return Err(DecodeError::Invalid("trailing bytes in filter"));
        }
        Ok(f)
    }
}

/// Group order values for the GROUP_ORDER parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupOrder {
    Ascending = 1,
    Descending = 2,
}

/// Typed access to well-known message parameters.
pub trait ParamsExt {
    fn subscription_filter(&self) -> Result<Option<SubscriptionFilter>, DecodeError>;
    fn set_subscription_filter(&mut self, f: SubscriptionFilter);
    fn largest_object(&self) -> Result<Option<Location>, DecodeError>;
    fn set_largest_object(&mut self, l: Location);
    fn authorization_tokens(&self) -> Vec<&[u8]>;
}

impl ParamsExt for Kvps {
    fn subscription_filter(&self) -> Result<Option<SubscriptionFilter>, DecodeError> {
        self.get_bytes(param::SUBSCRIPTION_FILTER)
            .map(SubscriptionFilter::from_bytes)
            .transpose()
    }

    fn set_subscription_filter(&mut self, f: SubscriptionFilter) {
        self.set_bytes(param::SUBSCRIPTION_FILTER, f.to_bytes());
    }

    fn largest_object(&self) -> Result<Option<Location>, DecodeError> {
        match self.get_bytes(param::LARGEST_OBJECT) {
            Some(mut b) => {
                let l = Location::decode(&mut b)?;
                if !b.is_empty() {
                    return Err(DecodeError::Invalid("largest object"));
                }
                Ok(Some(l))
            }
            None => Ok(None),
        }
    }

    fn set_largest_object(&mut self, l: Location) {
        let mut v = Vec::new();
        l.encode(&mut v).unwrap();
        self.set_bytes(param::LARGEST_OBJECT, v);
    }

    fn authorization_tokens(&self) -> Vec<&[u8]> {
        self.get_all(param::AUTHORIZATION_TOKEN)
            .filter_map(|v| match v {
                Value::Bytes(b) => Some(b.as_slice()),
                Value::Int(_) => None,
            })
            .collect()
    }
}
