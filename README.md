# moqqy

[![crates.io](https://img.shields.io/crates/v/moqqy-rs.svg)](https://crates.io/crates/moqqy-rs)
[![docs.rs](https://img.shields.io/docsrs/moqqy-rs)](https://docs.rs/moqqy-rs)
[![CI](https://github.com/dineshadhi/moqqy/actions/workflows/ci.yml/badge.svg)](https://github.com/dineshadhi/moqqy/actions/workflows/ci.yml)
[![Live relay](https://github.com/dineshadhi/moqqy/actions/workflows/relay.yml/badge.svg)](https://github.com/dineshadhi/moqqy/actions/workflows/relay.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![MSRV 1.88](https://img.shields.io/badge/rustc-1.88+-orange.svg)](https://github.com/dineshadhi/moqqy/blob/main/Cargo.toml)

Media over QUIC Transport (MoQT) for Rust, built sans-io, running on either
[quinn](https://github.com/quinn-rs/quinn) or
[quiche](https://github.com/cloudflare/quiche).

moqqy speaks **draft-ietf-moq-transport-18**, the version Cloudflare's MoQ
relay supports. It works over raw QUIC (`moqt://`, ALPN `moqt-18`) and over
WebTransport on HTTP/3 (`https://`).

Website and live video and audio demo: **[moqqy.com](https://moqqy.com)**

## Design

* **Sans-io all the way down.** The MoQT session, the WebTransport layer and
  the QUIC backends are state machines. You hand them bytes, datagrams and
  the current time; they hand back packets to send, timers and events. No
  async runtime is required, and every layer is tested without sockets. The
  `io` module drives it with blocking sockets, and the `tokio` feature adds
  async drivers.
* **One API, two QUIC stacks.** The `quinn` and `quiche` features select the
  backend. Code written against moqqy's QUIC API runs unchanged on either.
  Both can be enabled at once and chosen at run time.
* **Each backend keeps its own TLS.** quinn uses rustls with the aws-lc-rs
  provider; quiche uses its built-in BoringSSL. Certificates and keys are
  passed in once, as `rustls-pki-types` values, and each backend converts them.

## Choosing a Rust crate

Use `moqqy-rs` for blocking or Tokio sockets. Its library name is `moqqy`
and it re-exports the protocol modules, so the examples below use
`moqqy::io` and `moqqy::session` together. For an application that already
owns the socket and event loop, depend directly on `moqqy-proto` and import
`moqqy_proto::quic` and `moqqy_proto::session`. The `moqqy-rs` library exposes
`Publisher`, `Subscriber` and `Relay` under `moqqy::pubsub` and
`moqqy::relay`.

For a command-line sender and receiver, see the [FFmpeg pipe examples](https://github.com/dineshadhi/moqqy/tree/main/crates/moqqy-cli).

## Quick start

The `io` module has a small blocking client and server on a UDP socket,
enough for tools, tests and small deployments. Applications with their own event loop drive
`quic::Endpoint` and `session::Session` directly.

```rust,no_run
use moqqy::coding::{Kvps, TrackNamespace};
use moqqy::io::{Client, ClientOptions};
use moqqy::session::SessionEvent;
use std::time::Duration;

let mut client = Client::connect(
    "https://draft-18.cloudflare.mediaoverquic.com/<token>",
    ClientOptions::default(),
    Duration::from_secs(10),
)?;
let (session, ep) = client.session();
session.subscribe(ep, TrackNamespace::from_path("moqqy/clock"), "now", Kvps::new())?;
while let Some(event) = client.poll(Duration::from_secs(5))? {
    if let SessionEvent::Object(o) = event {
        println!("{}", String::from_utf8_lossy(&o.payload));
    }
}
# Ok::<(), Box<dyn std::error::Error>>(())
```

`examples/client.rs` publishes the time every second and subscribes to it:

```text
cargo run --example client -- pub https://draft-18.cloudflare.mediaoverquic.com/<token>
cargo run --example client -- sub https://draft-18.cloudflare.mediaoverquic.com/<token>
```

The examples come in pairs, blocking and on tokio:

| Example | What it does |
|---------|--------------|
| `client` | Publishes the time (`pub`) or subscribes to it (`sub`), on `io::Client` |
| `server` | Serves the time straight to subscribers, on `io::Server` |
| `tokio_client` | `client` on `moqqy::tokio::Client` (needs `--features tokio`) |
| `tokio_server` | `server` on `moqqy::tokio::Server` (needs `--features tokio`) |

### Publishing and subscribing

`pubsub::Publisher` and `pubsub::Subscriber` do the bookkeeping that bare
sessions leave to you: answering SUBSCRIBE, picking track aliases, opening a
stream per group per subscriber, fanning each object out, and starting late
joiners at the group in progress. They are sans-io too, and work with
`io::Client`, `io::Server` or a session you drive yourself.

```rust,no_run
use moqqy::coding::{Kvps, TrackNamespace};
use moqqy::io::{Client, ClientOptions};
use moqqy::message::SubscriptionFilter;
use moqqy::pubsub::{Subscriber, SubscriberEvent};
use std::time::Duration;

let mut client = Client::connect(
    "https://draft-18.cloudflare.mediaoverquic.com/<token>",
    ClientOptions::default(),
    Duration::from_secs(10),
)?;
let mut subs = Subscriber::new();
let (session, ep) = client.session();
subs.subscribe(session, ep, TrackNamespace::from_path("moqqy/clock"), "now", SubscriptionFilter::LargestObject)?;
loop {
    let Some(event) = client.poll(Duration::from_secs(1))? else { continue };
    if let Some(SubscriberEvent::Object { group, object, payload, .. }) = subs.handle(client.id(), &event) {
        println!("{group}/{object}: {}", String::from_utf8_lossy(&payload));
    }
}
# Ok::<(), Box<dyn std::error::Error>>(())
```

### Running a server

`io::Server` accepts many clients on one UDP port, over raw QUIC and
WebTransport alike, and hands back each session's events. With a
`Publisher` on top, serving a track takes a few lines:

```rust,no_run
use moqqy::coding::{Kvps, TrackNamespace};
use moqqy::io::{Server, ServerOptions};
use moqqy::pubsub::Publisher;
use moqqy::session::SessionEvent;
use std::time::Duration;
# let (cert_chain, key) = todo!();

let mut server = Server::bind("0.0.0.0:4443".parse()?, ServerOptions::new(cert_chain, key))?;
let mut publisher = Publisher::new(TrackNamespace::from_path("moqqy/clock"));
publisher.add_track("now", 0);
loop {
    if let Some((id, event)) = server.poll(Duration::from_millis(100))? {
        // The publisher answers SUBSCRIBEs for its namespace.
        if publisher.handle(&mut server, id, &event).is_none() {
            // WebTransport clients ask for a path first.
            if let (SessionEvent::Requested { .. }, Some((session, ep))) = (&event, server.session(id)) {
                session.accept(ep)?;
            }
        }
    }
    // Each write goes to every subscriber; `true` starts a new group.
    publisher.write(&mut server, b"now", true, Kvps::new(), "tick")?;
}
# Ok::<(), Box<dyn std::error::Error>>(())
```

`examples/server.rs` serves the time this way, with no relay in between:

```text
cargo run --example server -- --listen 127.0.0.1:4443
cargo run --example client -- sub moqt://localhost:4443/ --ca moqqy-server-ca.pem
```

### Async with tokio

With the `tokio` feature, `moqqy::tokio::Client` and `moqqy::tokio::Server`
do the same as the `io` ones on a tokio UDP socket. `next_event().await`
replaces `poll(timeout)`; it is cancel-safe, so it sits in a
`tokio::select!` next to your own timers and channels without losing
anything. Nothing is spawned, and any runtime flavour works.

```toml
moqqy = { package = "moqqy-rs", version = "0.2", features = ["tokio"] }
```

```rust,ignore
use moqqy::tokio::Server;

let mut server = Server::bind("0.0.0.0:4443".parse()?, ServerOptions::new(cert_chain, key)).await?;
let mut tick = tokio::time::interval(Duration::from_secs(1));
loop {
    tokio::select! {
        event = server.next_event() => {
            let (id, event) = event?;
            if publisher.handle(&mut server, id, &event).is_none() {
                if let (SessionEvent::Requested { .. }, Some((session, ep))) = (&event, server.session(id)) {
                    session.accept(ep)?;
                }
            }
        }
        _ = tick.tick() => {
            publisher.write(&mut server, b"now", true, Kvps::new(), "tick")?;
            server.flush().await?;
        }
    }
}
```

`examples/tokio_server.rs` is the server written this way, and
`examples/tokio_client.rs` is the client:

```text
cargo run --example tokio_server --features tokio -- --listen 127.0.0.1:4443
cargo run --example tokio_client --features tokio -- sub https://localhost:4443/ --ca moqqy-server-ca.pem
```

### Running a relay

`moqqy-relay` is a relay program in this repository, built on
`moqqy::relay`. Publishers announce a namespace (PUBLISH_NAMESPACE) and
subscribers subscribe to its tracks, over raw QUIC or WebTransport on one
port. The relay holds one subscription to the publisher per track, however
many subscribers it has, and starts late subscribers at the group in
progress.

```text
cargo run --release -p moqqy-service -- --listen 0.0.0.0:4443 --cert cert.pem --key key.pem
```

Without `--cert` and `--key` it makes a throwaway certificate for
`localhost` and writes its CA to `moqqy-relay-ca.pem`, which is handy for
trying it out:

```text
cargo run -p moqqy-service -- --listen 127.0.0.1:4443
cargo run --example client -- pub moqt://localhost:4443/ --ca moqqy-relay-ca.pem
cargo run --example client -- sub https://localhost:4443/ --ca moqqy-relay-ca.pem
```

It accepts every client, so keep it private or put access control in front
of it. TRACK_STATUS is refused for now.

## Status

| Area | State |
|------|-------|
| Wire format (control messages, subgroup and FETCH streams, datagrams) | Done, draft-18 |
| SUBSCRIBE, PUBLISH, PUBLISH_NAMESPACE, SUBSCRIBE_NAMESPACE, TRACK_STATUS | Done |
| WebTransport over HTTP/3, raw QUIC | Done, both backends |
| Live interop with Cloudflare's draft-18 relay | Passing in CI on every backend pair |
| Blocking client and server (`io::Client`, `io::Server`) | Done; the server takes both transports on one port |
| Publisher and subscriber helpers (`pubsub`) | Done; fan-out, late joiners at the group in progress |
| Relay (`relay`, `moqqy-relay`) | Done for SUBSCRIBE, PUBLISH, PUBLISH_NAMESPACE, SUBSCRIBE_NAMESPACE, SUBSCRIBE_TRACKS, FETCH (passed to the publisher, joining included) and RENDEZVOUS_TIMEOUT; no auth |
| [MoQ interop runner](https://github.com/englishm/moq-interop-runner) | 16 other clients pass every case they run through `moqqy-relay`; see [Interoperability](#interoperability) |
| REQUEST_UPDATE | Session APIs correlate replies in stream order. Publisher and relay support subscription forward state, filters and dynamic-group feedback. |
| TRACK_STATUS | Publisher answers without creating a subscription. Relay answers from live state or queries the upstream publisher. |
| SUBSCRIBE_TRACKS | `Session::subscribe_tracks` and `publish_blocked`; served by the relay |
| FETCH | Standalone and joining: `Session::fetch`, and `accept_fetch`, `open_fetch`, `write_fetch` and `finish_fetch` to answer one; `Publisher` answers from the group it keeps |
| Async drivers (`tokio` feature) | Done for tokio: `moqqy::tokio::Client` and `Server`, cancel-safe |

The API may change before 1.0, and MoQT itself is still an IETF draft. See
[docs/design.md](https://github.com/dineshadhi/moqqy/blob/main/docs/design.md) for how the layers fit together and
[CHANGELOG.md](https://github.com/dineshadhi/moqqy/blob/main/CHANGELOG.md) for what changed.

## Interoperability

The [Interop workflow](https://github.com/dineshadhi/moqqy/actions/workflows/interop.yml)
runs the [MoQ interop runner](https://github.com/englishm/moq-interop-runner)
at draft-18 on every pull request that changes the code, and weekly. It runs
both directions, over raw QUIC and WebTransport, and moqqy's client in both
its quinn and quiche builds. moqqy against itself passes every case. These are the results of the run on December 15, 2026.

**Other clients through `moqqy-relay`.** Every client passes every case it
runs on each transport it supports.

| Client | Raw QUIC | WebTransport |
|--------|----------|--------------|
| aiomoqt | 37/37 | 37/37 |
| imquic | 7/7 | 7/7 |
| moq-dev-js | not supported by its client | 8/8 |
| moq-dev-rs | 8/8 | 8/8 |
| moq-net-media-ts | 21/21 | 21/21 |
| moq-playa | 6/6 | 6/6 |
| moq-rs (Cloudflare, draft-18) | 18/18 | 18/18 |
| moq-wasm | 9/9 | 9/9 |
| moq5 | 6/6 | 6/6 |
| moqlivemock | 6/6 | 6/6 |
| moqtopus | 6/6 | not supported by its client |
| moqx | 7/7 | 7/7 |
| moxygen | 7/7 | 7/7 |
| quic-zig | 18/18 | 18/18 |
| stitcher-moq | 7/7 | 7/7 |
| stitcher-moq-media | 11/11 | 11/11 |

**`moqqy-test-client` against other relays.** Out of the runner's 9 cases.
Apart from moq-dev-rs, each failure is the relay's own behaviour; the same
case passes against `moqqy-relay` and against the relays with a full score.

| Relay | Passed | What the relay does |
|-------|--------|---------------------|
| aiomoqt-relay | 9/9 | |
| moq-ng (Cloudflare) | 9/9 | |
| moq-wasm | 9/9 | |
| moqlivemock | 9/9 | |
| Oracle relay | 9/9 | |
| quic-zig | 9/9 | |
| moq-dev-rs (cdn.moq.dev) | 7/9 to 9/9 | The quinn build passes 9/9; the quiche build timed out waiting for 2 subscribe answers in the latest run, after 9/9 the run before. Not yet explained, and not yet known to be the relay's |
| moq-rs (Cloudflare, draft-18) | 8/9 | Refuses a second publisher of the same namespace; the hosted relay also ends a raw QUIC session when a namespace is withdrawn (7/9 there with the quinn build) |
| moqx | 8/9 | Doesn't announce a namespace that another publisher still holds to new subscribers |
| moxygen | 8/9 | Same as moqx |
| quiche-moq | 8/9 | Answers a rendezvous timeout with error 0x10 instead of TIMEOUT (0x2); the hosted relay wasn't reachable from CI |
| stitcher-moq | 8/9 | Same rendezvous error code as quiche-moq |
| imquic | 6/9 to 8/9 | Refuses the runner's shared `moq-test/interop` namespace as already published |
| libquicr | 6/9 to 7/9 | Answers SUBSCRIBE_OK where the cases expect SUBSCRIBE_ERROR |

## Repository layout

The repository holds the Rust crates, the interop setup, the browser library
and moqqy.com, each in its own top-level folder:

| Folder | What it is |
|--------|------------|
| [`crates/moqqy-proto`](https://github.com/dineshadhi/moqqy/tree/main/crates/moqqy-proto) | Sans-I/O core, both QUIC backends, WebTransport and sessions |
| [`crates/moqqy-service`](https://github.com/dineshadhi/moqqy/tree/main/crates/moqqy-service) | Relay application built on moqqy-rs |
| [`crates/moqqy-cli`](https://github.com/dineshadhi/moqqy/tree/main/crates/moqqy-cli) | File and FFmpeg pipe client |
| [`crates/moqqy-rs`](https://github.com/dineshadhi/moqqy/tree/main/crates/moqqy-rs) | Blocking and Tokio drivers, protocol re-exports, integration tests and examples |
| [`interop`](https://github.com/dineshadhi/moqqy/tree/main/interop) | Everything for the MoQ interop runner: the test client it drives, the Docker images and the report script |
| [`web`](https://github.com/dineshadhi/moqqy/tree/main/web) | moqqy in the browser: the JavaScript MoQ client over WebTransport and the WebCodecs video and audio publishers and players |
| [`site`](https://github.com/dineshadhi/moqqy/tree/main/site) | moqqy.com and its live demo, as one Cloudflare Worker built on `web`; Meet is at meet.moqqy.com, from [moqqy-meet](https://github.com/dineshadhi/moqqy-meet) |
| [`docs`](https://github.com/dineshadhi/moqqy/tree/main/docs) | Design notes |

The Rust crates share one Cargo workspace (the `Cargo.toml` at the root), so
`cargo build`, `cargo test` and `cargo run --example client` all work from
the root.

## Contributing

Issues and pull requests are welcome; see
[CONTRIBUTING.md](https://github.com/dineshadhi/moqqy/blob/main/CONTRIBUTING.md). Report security problems privately as
described in [SECURITY.md](https://github.com/dineshadhi/moqqy/blob/main/SECURITY.md).

## License

Dual-licensed under MIT or Apache-2.0, at your option. See [NOTICE](https://github.com/dineshadhi/moqqy/blob/main/NOTICE)
for the projects moqqy learned from.
