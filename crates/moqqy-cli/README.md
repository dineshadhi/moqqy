# moqqy-cli

The `moqqy` command sends a byte stream through a MoQ relay, and runs one
(`moqqy relay`). Install it with `cargo install moqqy-cli`. FFmpeg handles
encoding, multiplexing and decoding. The CLI reads stdin and writes stdout,
so the same commands work with other programs that use binary pipes.
Diagnostics go to stderr.

## Local audio and video

Build the command at the repository root and start the relay. It writes a
temporary CA certificate in the current directory.

```sh
cargo build -p moqqy-cli
target/debug/moqqy relay --listen 127.0.0.1:4443
```

In a second terminal, publish a synthetic video with a test tone. The
publisher waits for the first subscriber before reading any input.

```sh
ffmpeg -re -f lavfi -i testsrc2=size=320x180:rate=25 \
  -f lavfi -i sine=frequency=440:sample_rate=48000 -t 15 \
  -c:v mpeg2video -c:a mp2 -f mpegts pipe:1 |
  target/debug/moqqy publish moqt://localhost:4443/ \
    --ca moqqy-relay-ca.pem --namespace demo --track av
```

In a third terminal, subscribe over WebTransport and decode both streams.
Replace the FFmpeg command with `ffplay -i pipe:0` for playback.

```sh
target/debug/moqqy subscribe https://localhost:4443/ \
  --ca moqqy-relay-ca.pem --namespace demo --track av |
  ffmpeg -i pipe:0 -map 0:v -map 0:a -f null -
```

Use `--input input.ts` and `--output received.ts` in place of the pipes for
files. Output files must be new. A failed transfer may leave a partial file.
Use `set -o pipefail` in Bash to detect a failure on either side of a pipe.

## Configuration

Run `moqqy publish --help`, `moqqy subscribe --help` or `moqqy relay --help`
for all options. The short commands are `pub` and `sub`.

- Both ends must agree on `--namespace` (default `moqqy/media`) and
  `--track` (default `stream`). Each can use either `moqt://` or `https://`.
- `--backend` selects a compiled QUIC stack. Build with `--all-features`
  for both. `--remote IP:port` overrides DNS while preserving the TLS name.
- `--connect-timeout` and `--idle-timeout` are seconds. A subscriber can
  request up to 30 seconds of relay rendezvous with `--wait-seconds`.
- Publishing defaults to a 32 KiB maximum chunk, priority 128 and a
  4 MiB/s rate limit. Use `--chunk-size` and `--rate` in bytes and bytes
  per second respectively. Choose a rate above the encoded bitrate but
  within the link capacity. `--drain-ms` gives QUIC time to retransmit
  outstanding data at EOF. Publisher exit alone cannot confirm delivery.

## Byte-stream format

This CLI expects a complete stream from group zero. Start both ends before
the publisher's idle timeout. A late subscriber cannot recover groups the
relay has already evicted. Use a fresh track for each independent stream.

The publisher emits 128 objects per group on subgroup zero, numbered from
zero, and reserves an empty normal object for EOF. Payloads contain exactly
the input bytes. The subscriber buffers out-of-order groups up to 16 MiB
or 4096 objects and fails on missing data at track end. Slow links can still
exceed the relay's late-group window. Lower the rate if that happens.
This framing is specific to the CLI. It does not interpret media catalogs
or implement codec-specific MoQ track formats.

## End-to-end tests

With Python 3 and FFmpeg on PATH, run from the repository root.

```sh
cargo build -p moqqy-cli --all-features
MOQQY_TEST_BACKENDS=quinn,quiche python3 crates/moqqy-cli/tests/e2e.py
```

Each test starts a real relay on a loopback port with its own TLS CA. The
media test compares the MPEG-TS bytes and decodes audio and video with
FFmpeg. The other cases cover file transfer, empty input and a missing
publisher.
