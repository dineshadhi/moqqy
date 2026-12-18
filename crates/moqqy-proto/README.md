# moqqy-proto

Sans-I/O Media over QUIC Transport (draft 18) over raw QUIC or WebTransport.
Use this crate when your application owns the UDP socket and event loop.
For blocking and Tokio drivers, use `moqqy-rs`, which re-exports these modules.

The default `quinn` feature uses quinn-proto. For Quiche alone, disable default
features and enable `quiche`. Both backends can be enabled together.

## Driving the protocol

1. Deliver incoming UDP datagrams to [`quic::Endpoint::handle_datagram`].
2. Drain [`quic::Endpoint::poll_event`] and route events by connection handle
   to [`session::Session::handle`].
3. Drain [`session::Session::poll_event`] and handle application requests.
   For track fan-out, subscription management and relay routing, use
   `moqqy-service` on top of these events.
4. Send each packet returned by [`quic::Endpoint::poll_transmit`].
5. Wake for UDP input or the earliest endpoint, session or relay deadline.
   Call the corresponding `handle_timeout` methods and resume draining events.

Use the same monotonic clock throughout. See [`quic::loopback::Loopback`]
for an in-memory transport that can advance time without sleeping.
