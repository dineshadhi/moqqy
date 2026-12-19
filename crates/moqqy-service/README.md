# moqqy-service

MoQ applications built on `moqqy-rs`. The `moqqy-relay` binary serves raw
QUIC and WebTransport on one UDP port.

```sh
cargo run -p moqqy-service -- --help
```

Quinn is enabled by default. Build with `--no-default-features --features
quiche` for Quiche, or enable both and select one with `--backend`.
