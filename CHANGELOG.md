# Changelog

All notable changes to moqqy are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/) (before 1.0, a minor version may
break the API).

## [Unreleased]

## [0.1.0] - unreleased

First release.

### Added

- MoQ Transport draft-18 wire format: varints, key-value pairs, every control
  message, subgroup and FETCH stream headers, objects and datagrams.
- Sans-io MoQT session: SETUP, per-request bidirectional streams, SUBSCRIBE,
  PUBLISH, PUBLISH_NAMESPACE, SUBSCRIBE_NAMESPACE and TRACK_STATUS, object
  delivery with early data held until SUBSCRIBE_OK. FETCH and
  SUBSCRIBE_TRACKS are answered with NOT_SUPPORTED.
- Sans-io WebTransport over HTTP/3 (SETTINGS, QPACK, extended CONNECT with
  `wt-available-protocols`, streams, datagrams and capsules).
- One QUIC API over two backends: `quinn` (quinn-proto with rustls and
  aws-lc-rs) and `quiche` (BoringSSL), chosen by Cargo feature or at run time.
- `io::Client`, a small blocking client on a UDP socket, and the `clock`
  example.
- Live tests against Cloudflare's draft-18 relay on every backend pair, over
  WebTransport and raw QUIC.
- moqqy.com: the project site, a JavaScript port of the session for browsers
  and a WebCodecs video demo, kept compatible through shared wire vectors.

[Unreleased]: https://github.com/dineshadhi/moqqy/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/dineshadhi/moqqy/releases/tag/v0.1.0
