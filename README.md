# moqqy

Media over QUIC Transport (MoQT) for Rust, built sans-io, running on either
[quinn](https://github.com/quinn-rs/quinn) or
[quiche](https://github.com/cloudflare/quiche).

moqqy speaks **draft-ietf-moq-transport-18**, the version Cloudflare's MoQ
relay supports. It works over raw QUIC (`moqt://`, ALPN `moqt-18`) and over
WebTransport on HTTP/3 (`https://`).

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

## Features

| Feature  | Default | What it adds |
|----------|---------|--------------|
| `quinn`  | yes     | The quinn-proto backend (rustls + aws-lc-rs) |
| `quiche` | no      | The quiche backend (BoringSSL) |

## Status

Work in progress. See [docs/design.md](docs/design.md) for the layout and
the plan.

## License

Dual-licensed under MIT or Apache-2.0, at your option. See [NOTICE](NOTICE)
for the projects moqqy learned from.
