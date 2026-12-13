#![doc = include_str!("../README.md")]

#[cfg(not(any(feature = "quinn", feature = "quiche")))]
compile_error!("enable at least one QUIC backend: the `quinn` or `quiche` feature");

pub mod coding;
pub mod data;
pub mod io;
pub mod message;
pub mod quic;
pub mod session;
pub mod wt;
