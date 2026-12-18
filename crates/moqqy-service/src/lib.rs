#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

pub mod pubsub;
pub mod relay;

pub use pubsub::{Publisher, Subscriber};
pub use relay::Relay;
