#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

//!
//! # Reading the implementation
//!
//! To trace a subscription, start at [`io::Client::poll`] or
//! [`io::Server::poll`]. The socket driver passes UDP packets to a
//! [`quic::Endpoint`]. A connection handle selects the [`session::Session`]
//! that consumes each QUIC event. [`session::Transport`] takes care of
//! HTTP/3 and WebTransport framing when the URL uses HTTPS.
//!
//! At the MoQ layer, [`message`] handles requests and replies, [`data`]
//! handles objects, and [`coding`] supplies the wire primitives shared by
//! both. Follow [`session::SessionEvent::SubscribeRequested`] into
//! [`pubsub::Publisher::handle`] to see how a single track is served, or
//! [`relay::Relay::handle`] to follow a subscription across connections.
//!
//! For an executable trace without a UDP socket, the session integration
//! tests drive both endpoints with [`quic::loopback::Loopback`]. Advancing
//! its clock makes it possible to test deadlines without sleeping.

pub use moqqy_proto::{coding, data, message, quic, session, wt};
pub use moqqy_service::{pubsub, relay};

pub mod io;
#[cfg(feature = "tokio")]
pub mod tokio;
