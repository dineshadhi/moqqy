# moqqy-service

MoQ applications built on `moqqy-rs`. The `moqqy-relay` binary serves raw
QUIC and WebTransport on one UDP port.

```sh
cargo run -p moqqy-service -- --help
```

Quinn is enabled by default. Build with `--no-default-features --features
quiche` for Quiche, or enable both and select one with `--backend`.

## Executables

- `moqqy-pub` publishes files or FFmpeg output.
- `moqqy-sub` receives a stream into a file or an FFmpeg input pipe.
- `moqqy-relay` routes streams between clients.

Use `cargo run -p moqqy-service --bin moqqy-pub -- --help` to see publisher
options, or substitute `moqqy-sub` for subscriber options. The `moqqy-cli`
crate exposes the same publisher and subscriber through the `moqqy publish`
and `moqqy subscribe` commands.
