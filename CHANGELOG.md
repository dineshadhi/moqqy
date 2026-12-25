# Changelog

All notable changes to moqqy are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/) (before 1.0, a minor version may
break the API).

## [Unreleased]

### Fixed

- A session no longer runs out of streams after a few hundred requests.
  When a request ended on our side first (refused, PUBLISH_DONE, a FETCH
  or track status answered), the peer's FIN on that stream was never read,
  so QUIC kept the stream open and never gave the peer its stream credit
  back: after 256 such requests (the default `max_bidi_streams`) the peer
  got `StreamLimit` for good. Streams the session no longer tracks are now
  read to their end.
- WebTransport sessions forget a request stream once both sides are done,
  instead of keeping its state for the life of the connection.
- quiche backend: per-stream bookkeeping is dropped once a stream's data
  has been read, instead of growing with every stream; each received
  datagram takes its own size in memory, not 64 KiB.
- A FETCH response stream that arrives after its FETCH was cancelled is
  stopped (STOP_SENDING) instead of being downloaded and thrown away.
- When the peer ends its side of a request first, the session now ends
  its own side too (a FIN, or a reset if the peer cancelled), so QUIC can
  free the stream; before, our side stayed open.
- `Session::write_status` returns `Backpressure` when the backlog budget
  is full, as `write_object_bytes` does, instead of queueing past it.

### Changed

- Received stream data is no longer copied on its way to the application:
  `Endpoint::read_chunk` hands over the bytes quinn received (quiche copies
  once), `DataStreamDecoder::push_bytes` keeps them as they came, and
  payloads are slices of them. `Datagram::decode_bytes` does the same for
  datagrams. Large objects go 17% faster on quinn and 31% on quiche in an
  in-memory test.
- `Session::write_fetch_bytes` queues a FETCH object's payload without
  copying it; the relay and `Publisher` use it, as they already did for
  subgroup objects.
- The relay no longer allocates for each object it forwards, and
  `Publisher::is_subscribed` looks only at the session's own
  subscriptions.

## [0.3.0] - 2026-12-22

### Added

- Connection statistics. `Endpoint::stats` gives a connection's round-trip
  time, congestion window, packets and bytes sent, received and lost, and
  the send rate the stack estimates, on quinn and quiche alike. The
  blocking and Tokio clients add `stats()`, `queued_bytes()` (bytes the
  session holds that QUIC has not taken yet), `is_webtransport()`,
  `remote_address()`, `peer_implementation()` (the server's
  MOQT_IMPLEMENTATION) and `response_headers()` (the WebTransport CONNECT
  response's fields, where a CDN such as Cloudflare names its data center
  in `cf-ray`); servers add `stats(id)`. `Session::peer_options` and
  `Session::peer_implementation` keep what the peer's SETUP said.
- Browser: `MoqSession.getStats()` reports round trip, loss and the
  estimated send rate from WebTransport's `getStats()`, with the session's
  queued bytes and dropped groups; `peerImplementation` names the relay's
  software. Video players count bytes, late and skipped groups, freezes and
  buffered pictures; audio players count bytes and capture-to-speaker delay;
  video publishers report the encoder's queue.
- Meet: `room.getStats()` gathers the relay connection (state, host, draft,
  transport, relay software, time connected, reconnects, RTT, loss, send
  rate, queued bytes) and per-track send and receive rates, sizes, codecs,
  delay, freezes and buffering, for a stats view. `findRelayLocation(url)`
  finds the Cloudflare data center serving the relay from its
  `/cdn-cgi/trace` (a separate request from the call), and `coloName("MAA")`
  gives "MAA, Chennai". `timeRelay(url)` times a round trip to the relay's
  host over HTTP, for browsers whose WebTransport reports none (Chrome has
  no `getStats()` yet).

- Draft-18 track status queries and request updates, including subscription
  filters, pause/resume, namespace prefixes and dynamic group feedback.

- Rust ships as two packages. `moqqy` stays the library, now with the
  publishing, subscription and relay APIs (`moqqy::pubsub`, `moqqy::relay`)
  next to the sans-I/O protocol modules and the blocking and Tokio drivers;
  code on 0.2 keeps its `moqqy::` imports. `moqqy-cli` is new and installs
  the `moqqy` command: `moqqy publish` and `moqqy subscribe` send files and
  FFmpeg pipes over raw QUIC or WebTransport through a MoQ relay, and
  `moqqy relay` runs one.

- Meet: `openRelaySession(url)` opens the call's relay session before joining,
  a real check that the relay can be reached, and a `Room` takes it as its
  `relaySession` option. A room's info (`GET /api/meet/<room>`) now includes
  `relay` for someone `authorizeJoin` lets in.

### Fixed

- Meet replaces media connections after network changes, signaling recovery,
  or returning to the foreground, and redials when expected remote audio/video
  stops arriving. Camera and microphone tracks survive these reconnects.
- Media startup and WebTransport/SETUP have cancellable 15-second deadlines;
  obsolete attempts cannot overwrite a newer connection or retain resources.

- Meet serializes room events and chat storage writes, enforces concurrent
  participant limits, releases cancelled device requests, respects microphone
  device selection, closes failed media startups, and retries interrupted tracks.
- Cancelled Meet device operations are rechecked when installing their track,
  including cancellation between asynchronous acquisition continuations.
- Rejected oversized publisher writes preserve the active group and its cache.
- Publisher ID exhaustion returns an error instead of overflowing. Relay tests
  collect concurrent responses together so they cannot discard a peer's event.

### Performance

- Publisher fan-out indexes subscribers by track and shares queued payloads.
  Session backlog checks use a maintained byte total instead of scanning streams.
- Current-group caches are capped at 32 MiB of payload and 4096 objects;
  subgroup output backlogs are capped at 32 MiB per stream and 128 MiB per
  session. See `docs/design.md` for overflow behavior.
- Browser control framing grows its buffer geometrically and consumes frames
  through views while preserving the lifetime of previously parsed fields.

### Changed

- The relay program is now `moqqy relay`, part of the `moqqy` command in
  `moqqy-cli`, with the same options as `moqqy-relay`. The separate
  `moqqy-pub` and `moqqy-sub` programs are gone; use `moqqy publish` and
  `moqqy subscribe`. The interop runner's test client moved from
  `crates/moq-interop` to `interop/`.
- Meet moved from moqqy.com/meet to its own app at meet.moqqy.com
  ([moqqy-meet](https://github.com/dineshadhi/moqqy-meet)), built on the meet
  library in `web/src/meet/`. moqqy.com is now the site and the demo only;
  its Worker sends `/meet` links to meet.moqqy.com (`/meet/<code>` to
  `/r/<code>`) and no longer has Meet's Durable Object.

### Added

- The moqqy.com home page has a Meet section, after the opening, that
  says what Meet is, that its calls really run through the Cloudflare
  relay, and links to moqqy.com/meet. Meet is also a row in Protocol
  coverage.
- Meet, video calls at moqqy.com/meet: start a meeting (Turnstile on
  create only), share the link or its nine-letter code, check your camera
  and microphone before joining, then talk, share your screen, raise a hand
  and chat. Each meeting is a Durable Object for signalling; media goes over
  MoQ as each person's `audio`, `video` and `screen` tracks under
  `moqqy/meet/<code>/<person>`.
- Meet's call view shows your own video small in the bottom right corner
  and only the other people in the main view, as large as the window
  allows for their number. Each person's video can be maximised in the
  call or taken full screen where the browser allows it.
- The browser client's publishers and players take a track name, and the
  publishers a first group id; an ended track's name can be published again.

- FETCH, standalone and joining. `Session::fetch` sends one; its answer
  comes as `SessionEvent::FetchOk`, `FetchObject`, `FetchSkipped` and
  `FetchDone`. A FETCH from the peer comes as
  `SessionEvent::FetchRequested`, answered with `Session::accept_fetch`,
  `open_fetch`, `write_fetch` and `finish_fetch` (or `reject_request`).
  Before, a FETCH from the peer was refused with NOT_SUPPORTED and the
  objects of a FETCH response stream were dropped.
- `pubsub::Publisher` answers FETCH from the group in progress, which it
  keeps, and reports earlier groups in the range as of unknown status. It
  tells subscribers its largest object in SUBSCRIBE_OK and PUBLISH;
  `Publisher::largest`, `set_largest`, `joining` and `joining_range` go
  with it, and `PublisherEvent::Fetched` reports an answered FETCH.
- `relay::Relay` passes FETCH to the track's publisher and the answer
  back. A joining FETCH becomes the standalone range it stands for, and
  the relay passes on the largest object its publisher reports, so a
  subscriber can fetch a catalog that was written once before anyone
  subscribed. A joining FETCH that comes while its SUBSCRIBE waits for
  the publisher waits with it.

- SUBSCRIBE_TRACKS: `Session::subscribe_tracks` sends it,
  `SessionEvent::TracksSubscribeRequested` reports one from the peer, and
  `Session::publish_blocked` and `SessionEvent::PublishBlocked` carry
  PUBLISH_BLOCKED. Before, a SUBSCRIBE_TRACKS from the peer was refused
  with NOT_SUPPORTED.
- `relay::Relay` answers SUBSCRIBE_TRACKS: a PUBLISH for every track it
  carries under the prefix and for each one that starts later, leaving out
  the subscriber's own tracks and those it already subscribed to, and
  PREFIX_OVERLAP for overlapping prefixes on one session.
- `Publisher::push` offers a track to a session with PUBLISH; objects
  start when the peer answers PUBLISH_OK. `Publisher::is_subscribed` and
  `PushError` go with it.
- `Publisher::forward` passes on an object received from a session as it
  came: a datagram as a datagram, a marker as a marker, and with its
  publisher priority. The relay uses it.
- `Publisher::write_datagram_at`, and `ReceivedObject::end_of_group` for
  datagrams marked as the last of their group. A `ReceivedObject` literal
  needs the new field.
- `moqqy-test-client`, a test client for the
  [MoQ interop runner](https://github.com/englishm/moq-interop-runner) that
  runs its nine draft-18 test cases and prints TAP, and Docker images of it
  and of `moqqy-relay` in `interop/Dockerfile`. The new Interop workflow
  runs moqqy against the other implementations the runner lists.
- `Session::cancel_request` cancels any request the draft-18 way, by
  resetting its stream with CANCELLED.
- `SessionEvent::NamespaceAdded` and `NamespaceRemoved` report NAMESPACE
  and NAMESPACE_DONE on a namespace subscription (they were dropped), and
  `Session::send_namespace` and `send_namespace_done` send them.
- `relay::Relay` answers SUBSCRIBE_NAMESPACE (it refused it before):
  the namespaces under the prefix at once, then each one as it is
  announced and withdrawn, and PREFIX_OVERLAP for overlapping prefixes on
  one session.
- `relay::Relay` honours RENDEZVOUS_TIMEOUT: a SUBSCRIBE for a namespace
  nobody has announced waits up to that long (30 s at most) for a
  publisher and is refused with TIMEOUT if none comes. Call the new
  `Relay::handle_timeout` (with `Relay::poll_timeout`) for the timeout;
  `moqqy-relay` does.
- `relay::Relay` accepts PUBLISH (it refused it before): a publisher can
  push a track without announcing its namespace, and the relay serves it
  to subscribers, including SUBSCRIBEs waiting for a rendezvous. A second
  publisher of the same track is refused with UNINTERESTED.
- `ClientConfig::skip_verify` and `io::ClientOptions::skip_verify` accept
  any server certificate, for testing against relays with self-signed
  certificates. Code that builds `ClientOptions` with every field listed
  needs the new field or `..Default::default()`.
- `pubsub::Publisher::write_object_at` and `write_status_at`, for a relay
  passing on what it receives: objects keep their subgroup, subgroups may
  interleave, the group before the one in progress stays open for objects
  that arrive late, and end-of-group and end-of-track markers are passed
  on and close the subscribers' streams.

### Changed

- The repository is laid out by area: the library is in `crates/moqqy` and
  the relay program in `crates/moqqy-relay`, under one Cargo workspace at
  the root; the interop runner's test client, images and report script are
  in `interop/`; the browser library is in `web/` on its own; and moqqy.com
  (the site, the demo, Meet and the Worker) is in `site/`. The crate, its
  API and what moqqy.com serves are unchanged.

- The examples are now `client`, `server`, `tokio_client` and
  `tokio_server`. `client` is the old `clock` example under a new name
  (`cargo run --example client -- pub|sub <url>`), and `tokio_client` is
  the same program on `moqqy::tokio::Client`. CI runs both clients against
  both servers and through `moqqy-relay`.
- `pubsub::PublisherEvent::Refused` carries the `code` and `reason` the
  subscriber was told, and `relay::RelayEvent::Refused` reports them
  instead of always saying INVALID_RANGE. Code that matches `Refused`
  with every field listed needs `..` or the two new fields.
- `pubsub::PublishError` has a new variant, `SubgroupEnded`, for an
  object written after its subgroup's end marker. `ObjectNotAfter` is
  now checked per subgroup.

### Fixed

- `relay::Relay` subscribes to a publisher with no filter, so it gets the
  objects the publisher wrote before answering. It asked for the Largest
  Object before, and a publisher that had already written the first object
  of a track rightly left it out, so the subscriber never got it (seen
  with moq-rs in the interop runner). Each subscriber's own filter still
  applies at the relay.
- The relay sent every object at priority 128, whatever its publisher gave
  it. It now keeps each object's publisher priority, and for objects that
  name none, the track's default priority from SUBSCRIBE_OK.
- The relay kept only the group before the one in progress open for late
  objects, so when a peer's later groups overtook the end of an earlier one
  (each group has streams of its own), that group's last objects and its
  end-of-group marker were dropped. `Publisher::write_object_at` and the
  other `write_*_at` methods now keep the last `pubsub::LATE_GROUPS` (4)
  groups open.
- The relay forwards objects that arrive as datagrams as datagrams, end of
  group included, instead of putting them on a subgroup stream.
- `Publisher` (and so the relay) accepts a SUBSCRIBE with FORWARD 0 and sends
  it no objects, as draft-18 asks, instead of ignoring the parameter.
- WebTransport ignores HTTP/3 frames of reserved or unknown type ahead of the
  CONNECT request or its response, as RFC 9114 requires. moxygen and moqx
  send them, and moqqy used to end the session (`unexpected frame`).
- `Session::unsubscribe` and `Session::publish_namespace_done` (and the
  web client's `Subscription.unsubscribe` and `Announcement.done`) sent
  UNSUBSCRIBE and PUBLISH_NAMESPACE_DONE, which draft-18 removed; a strict
  peer must close the session on an unknown message. They now cancel the
  request by resetting its stream, as draft-18 says. Both messages are
  still understood from older peers.
- A PUBLISH answered with REQUEST_OK, which draft-18 makes the same as
  PUBLISH_OK, is accepted instead of closing the session.
- A PUBLISH whose subscriber cancels its request stream reports
  `Unsubscribed`, as UNSUBSCRIBE did.

- A subscriber no longer loses the last objects of a subscription that
  ends while they are still arriving. PUBLISH_DONE can overtake the data
  streams it counts; the session now holds it until that many streams
  have arrived and finished (or for two seconds at most), so those
  objects keep their `request_id` and `PublishDone` comes after them.
- A subscription that began with the peer's PUBLISH can be ended with
  PUBLISH_DONE by the publisher, and cancelled with UNSUBSCRIBE by the
  subscriber. Both used to close the session as a protocol violation.
- Web client: PUBLISH_DONE gives the number of data streams opened for
  that subscriber instead of always 0, and the track's open group
  streams are finished before it is sent. Unsubscribing resets the
  subscriber's open streams instead of leaving them open.
- Web client: a subscriber keeps the objects that were still arriving
  when PUBLISH_DONE came, and a data stream reset by the relay or the
  publisher loses only its own objects instead of closing the session.
- The relay keeps every session that announced a namespace. When the
  newest one withdraws or leaves, the namespace routes to the one before
  it, instead of refusing every new SUBSCRIBE while that one is still
  connected.
- The relay unsubscribes from the publisher when a track's last
  subscriber ends because its subscription range is over, instead of
  pulling the track until the publisher leaves.
- Objects with an empty payload reach the application again. The session
  reported them with status `Some(ObjectStatus::Normal)`, so
  `pubsub::Subscriber` and `relay::Relay` took them for status objects
  and dropped them. `ReceivedObject::status` is now `None` for them.
- `io::Server` (and so `moqqy-relay`) no longer stops when a send to one
  peer fails because that peer is unreachable: connection reset or
  refused, host or network unreachable, or a firewall's permission
  denied. The packet is dropped and QUIC times that peer out, as
  `io::Client`, `tokio::Client` and `tokio::Server` now also do for all
  of these errors.
- The relay no longer loses the end of a group when the next group's
  first object arrives before it: late objects of the previous group are
  forwarded. It keeps each object's subgroup instead of putting every
  object on subgroup 0, so objects of interleaved subgroups are no longer
  dropped, and it passes on end-of-group and end-of-track markers.
- When a `Publisher` cannot write an object to a subscriber's stream, it
  now finishes that stream instead of leaving it open.

## [0.2.0] - 2026-12-14

moqqy can now serve as well as connect. This release adds a server that
takes raw QUIC and WebTransport clients on one port, publisher and
subscriber helpers, a sans-io relay with a relay program, and async drivers
on tokio. Nothing from 0.1.0 is removed or renamed.

### Added

- `io::Server`: a blocking MoQT server on one UDP socket that takes raw
  QUIC and WebTransport clients on the same port, gives each its own
  session, and hands back every session's events in turn.
- `examples/server.rs` serves a clock straight to subscribers, with no relay.
  `examples/clock.rs` takes `--ca` to trust such a server's own CA.
- `pubsub::Publisher` and `pubsub::Subscriber`: sans-io helpers that answer
  SUBSCRIBE, fan objects out to every subscriber of a track on any number of
  sessions, start late joiners at the group in progress, and turn session
  events into subscription events. Both examples now use them.
- `relay::Relay`, a sans-io relay: routes SUBSCRIBE to the session that
  announced the namespace, holds one upstream subscription per track, fans
  objects out, and starts late subscribers at the group in progress.
- `moqqy-relay`, a relay program on one UDP port for raw QUIC and
  WebTransport clients (in the repository's `moqqy-relay/` crate).
- `Publisher::write_at`, `remove_track`, `has_track` and `is_empty`.
- `moqqy::tokio` (feature `tokio`): async `Client` and `Server` on a tokio
  UDP socket, with cancel-safe `next_event`, working with `pubsub` and
  `relay` like the blocking ones. `examples/tokio_server.rs` is the clock
  server on tokio.

### Changed

- Sending: each stream's queue keeps the chunks it was given, so a write
  that the transport takes only part of no longer moves the rest of the
  queue, and queued payloads are not copied a second time.
- Receiving: data streams are read straight into their decoder, and an
  object's payload is kept as the chunks it arrived in, joined once at the
  end (not at all when it came in one piece).
- The browser client's data stream decoder grows its buffer by doubling
  instead of copying everything received so far on every chunk, and waits
  for a whole object before parsing it again.
- The browser video demo sends VP8 first, which every browser with
  WebCodecs can decode, so a Firefox viewer can watch a Chrome publisher.
  H.264 keyframes, when used, always carry their SPS and PPS in Annex B.
- The browser demo says plainly when the camera gives no frames or the
  video cannot be encoded or decoded, instead of sitting silent.
- The browser end-to-end test runs in Chrome and Firefox, each way round.
- The browser client sends and plays sound: `AudioPublisher` and
  `AudioPlayer` carry Opus on an `audio` track, and a `Playout` shared with
  `VideoPlayer` keeps pictures and sound in step. The demo has a microphone
  switch for publishers and a sound switch for viewers, and the browser
  end-to-end test checks that sound plays in Chrome and Firefox.
- moqqy.com's demo works without a token: the Worker can hold the relay
  tokens, and hands out the publish URL after a Turnstile check, with a
  per-visitor rate limit, a random broadcast name, and a 15-minute cap at
  up to 1080p. The site picks the name, so the page has no name box.
  Share links carry only the broadcast name. Visitors cannot use a relay
  token of their own: the demo only uses the ones the Worker holds.
- Website: the home page is titled Moqqy, with a plain-language line on what
  it does.
- Website: a new logo, a play button inside a Q, used as the favicon and in
  the header and footer.

### Fixed

- A peer could make the session reserve up to 16 MiB per stream by
  declaring a large object and sending none of it.
- The browser publisher kept capture times for frames the encoder dropped.

## [0.1.0] - 2026-12-14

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

[Unreleased]: https://github.com/dineshadhi/moqqy/compare/moqqy-v0.3.0...HEAD
[0.3.0]: https://github.com/dineshadhi/moqqy/compare/v0.2.0...moqqy-v0.3.0
[0.2.0]: https://github.com/dineshadhi/moqqy/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/dineshadhi/moqqy/releases/tag/v0.1.0
