//! WebTransport over HTTP/3, sans-io, on top of [`crate::quic`].
//!
//! The parts:
//!
//! * [`varint`]: QUIC variable-length integers.
//! * [`qpack`] and [`huffman`]: header compression with the static table only.
//! * [`h3`]: HTTP/3 frames, SETTINGS, the extended CONNECT request and
//!   response, capsules and error codes.
//! * [`WtConnection`]: the session state machine for one connection.
//!
//! WebTransport is draft-ietf-webtrans-http3; the subprotocol is offered with
//! `wt-available-protocols` and chosen with `wt-protocol`, which is how MoQ
//! Transport negotiates its version.

pub mod h3;
pub mod huffman;
pub mod qpack;
mod session;
mod tables;
pub mod varint;

pub use session::{WtConnection, WtError, WtEvent};
