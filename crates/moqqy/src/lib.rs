#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

#[cfg(not(any(feature = "quinn", feature = "quiche")))]
compile_error!("enable at least one QUIC backend: the `quinn` or `quiche` feature");

pub mod coding;
pub mod data;
pub mod io;
pub mod message;
pub mod pubsub;
pub mod quic;
pub mod relay;
pub mod session;
#[cfg(feature = "tokio")]
pub mod tokio;
pub mod wt;
