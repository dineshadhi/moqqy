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
//!
//! # Driving the protocol yourself
//!
//! Everything except [`io`] and the `tokio` module is sans-I/O, so an application
//! that owns its UDP socket and event loop can use the protocol modules
//! directly:
//!
//! 1. Deliver incoming UDP datagrams to [`quic::Endpoint::handle_datagram`].
//! 2. Drain [`quic::Endpoint::poll_event`] and route events by connection
//!    handle to [`session::Session::handle`].
//! 3. Drain [`session::Session::poll_event`] and handle application
//!    requests, or pass the events to [`pubsub`] or [`relay`] for track
//!    fan-out, subscription management and relay routing.
//! 4. Send each packet returned by [`quic::Endpoint::poll_transmit`].
//! 5. Wake for UDP input or the earliest endpoint, session or relay
//!    deadline. Call the corresponding `handle_timeout` methods and resume
//!    draining events.
//!
//! Use the same monotonic clock throughout.

#[cfg(not(any(feature = "quinn", feature = "quiche")))]
compile_error!("enable at least one QUIC backend: the `quinn` or `quiche` feature");

pub mod coding;
pub mod data;
pub mod message;
pub mod quic;
pub mod session;
pub mod wt;

pub mod pubsub;
pub mod relay;

pub mod io;
#[cfg(feature = "tokio")]
pub mod tokio;
