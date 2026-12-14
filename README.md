# moqqy

[![crates.io](https://img.shields.io/crates/v/moqqy.svg)](https://crates.io/crates/moqqy)
[![docs.rs](https://img.shields.io/docsrs/moqqy)](https://docs.rs/moqqy)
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
  async runtime is required, and every layer is tested without sockets.
* **One API, two QUIC stacks.** The `quinn` and `quiche` features select the
  backend. Code written against moqqy's QUIC API runs unchanged on either.
  Both can be enabled at once and chosen at run time.
* **Each backend keeps its own TLS.** quinn uses rustls with the aws-lc-rs
  provider; quiche uses its built-in BoringSSL. Certificates and keys are
  passed in once, as `rustls-pki-types` values, and each backend converts them.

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

`examples/clock.rs` publishes the time every second and subscribes to it:

```text
cargo run --example clock -- pub https://draft-18.cloudflare.mediaoverquic.com/<token>
cargo run --example clock -- sub https://draft-18.cloudflare.mediaoverquic.com/<token>
```

### Running a server

`io::Server` accepts many clients on one UDP port, over raw QUIC and
WebTransport alike, and hands back each session's events:

```rust,no_run
use moqqy::coding::Kvps;
use moqqy::io::{Server, ServerOptions};
use moqqy::session::SessionEvent;
use std::time::Duration;
# let (cert_chain, key) = todo!();

let mut server = Server::bind("0.0.0.0:4443".parse()?, ServerOptions::new(cert_chain, key))?;
loop {
    let Some((id, event)) = server.poll(Duration::from_secs(1))? else { continue };
    let Some((session, ep)) = server.session(id) else { continue };
    match event {
        // WebTransport clients ask for a path first.
        SessionEvent::Requested { .. } => session.accept(ep)?,
        SessionEvent::SubscribeRequested { request_id, .. } => {
            session.accept_subscribe(ep, request_id, 1, None, Kvps::new())?;
            // ...then open_subgroup and write_object to send to this subscriber.
        }
        _ => {}
    }
}
# Ok::<(), Box<dyn std::error::Error>>(())
```

`examples/server.rs` serves a clock this way, with no relay in between:

```text
cargo run --example server -- --listen 127.0.0.1:4443
cargo run --example clock -- sub moqt://localhost:4443/ --ca moqqy-server-ca.pem
```

## Testing

`cargo test` runs everything in memory or on localhost: the wire format,
both QUIC backends against each other in all four pairings, WebTransport and
the MoQT session over both raw QUIC and WebTransport.

`tests/relay.rs` publishes and subscribes through a live relay. Cloudflare's
draft-18 relay is at `https://draft-18.cloudflare.mediaoverquic.com/<token>`,
with a publish-and-subscribe token and a subscribe-only token per relay. Set
`MOQQY_RELAY_PUB_SUB_TOKEN` and `MOQQY_RELAY_SUB_TOKEN` and the tests build
both URLs, publish with the first, subscribe with the second, and check that
the relay refuses a publish made with the subscribe-only token. The
`Live relay` workflow reads both from repository secrets of the same names.
Without them the tests print a note and pass.

## In the browser

[`web/`](https://github.com/dineshadhi/moqqy/blob/main/web) holds moqqy.com: the project site, a dependency-free JavaScript
port of the MoQT session for browsers, and a live demo that publishes a
camera or screen and the microphone with WebCodecs (video plus Opus audio)
and plays both, in step, in another browser. Shared wire
vectors (`tests/web_vectors.rs`) keep the JavaScript port byte for byte
compatible with this crate, and the `Live relay` workflow runs the demo in
headless Chrome and Firefox, each publishing to the other, through the same
relay. See [web/README.md](https://github.com/dineshadhi/moqqy/blob/main/web/README.md).

## Features

| Feature  | Default | What it adds |
|----------|---------|--------------|
| `quinn`  | yes     | The quinn-proto backend (rustls + aws-lc-rs) |
| `quiche` | no      | The quiche backend (BoringSSL) |

## Status

| Area | State |
|------|-------|
| Wire format (control messages, subgroup and FETCH streams, datagrams) | Done, draft-18 |
| SUBSCRIBE, PUBLISH, PUBLISH_NAMESPACE, SUBSCRIBE_NAMESPACE, TRACK_STATUS | Done |
| WebTransport over HTTP/3, raw QUIC | Done, both backends |
| Live interop with Cloudflare's draft-18 relay | Passing in CI on every backend pair |
| Blocking client and server (`io::Client`, `io::Server`) | Done; the server takes both transports on one port |
| FETCH, SUBSCRIBE_TRACKS | Parsed; requests answered with NOT_SUPPORTED |
| Async runtime adapters (tokio and others) | Not yet; drive the sans-io types or use `io::Client` |

The API may change before 1.0, and MoQT itself is still an IETF draft. See
[docs/design.md](https://github.com/dineshadhi/moqqy/blob/main/docs/design.md) for how the layers fit together and
[CHANGELOG.md](https://github.com/dineshadhi/moqqy/blob/main/CHANGELOG.md) for what changed.

## Contributing

Issues and pull requests are welcome; see
[CONTRIBUTING.md](https://github.com/dineshadhi/moqqy/blob/main/CONTRIBUTING.md). Report security problems privately as
described in [SECURITY.md](https://github.com/dineshadhi/moqqy/blob/main/SECURITY.md).

## License

Dual-licensed under MIT or Apache-2.0, at your option. See [NOTICE](https://github.com/dineshadhi/moqqy/blob/main/NOTICE)
for the projects moqqy learned from.
