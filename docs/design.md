# moqqy design notes

The library lives in `crates/moqqy/src/`. Its protocol modules own
protocol state and expose events, timers and packets. The publisher,
subscriber and relay APIs (`pubsub`, `relay`) consume those events through a
`SessionSet`. The socket drivers (`io`, `tokio`) implement that trait. The
`moqqy` command in `crates/moqqy-cli` (`moqqy relay`, `moqqy publish`,
`moqqy subscribe`) uses those drivers.

## Draft version

moqqy implements **draft-ietf-moq-transport-18**. The newest draft is 23
(November 2026), but Cloudflare's public relay speaks drafts 14, 16 and 18,
and moqqy's end-to-end tests run against that relay. Version-specific wire
code lives in `coding`, `message` and `data`, so a later draft can be added
beside it.

Key draft-18 facts the code relies on:

* MoQT varints are not QUIC varints: the count of leading 1 bits in the first
  byte gives the length (1 to 9 bytes).
* Each side opens a unidirectional control stream and sends SETUP
  (type `0x2F00`). Only SETUP and GOAWAY use it.
* Every request (SUBSCRIBE, PUBLISH_NAMESPACE, PUBLISH, FETCH, TRACK_STATUS,
  SUBSCRIBE_NAMESPACE, SUBSCRIBE_TRACKS) opens its own bidirectional stream.
  The request carries its Request ID; replies on that stream do not.
  Client Request IDs are even, server IDs odd.
* Cancelling a request means resetting its stream.
* Objects travel on unidirectional subgroup streams, FETCH response streams,
  or datagrams.

## Layers

```
 app ── client / server helpers (blocking UDP loop, examples)
          │
        driver ── glues the layers, buffers partial writes, maps stream ids
          │
   ┌──────┴────────┐
 session        wt (WebTransport over HTTP/3, sans-io)
 (MoQT, sans-io)   │
          └──────┬─┘
               quic ── one sans-io trait; `quinn` and `quiche` backends
```

| Module    | Contents |
|-----------|----------|
| `coding`  | MoQT varints, key-value pairs, namespaces, reasons, locations |
| `message` | Control messages and their framing |
| `data`    | Subgroup streams, FETCH streams, datagrams; a sans-io stream decoder |
| `quic`    | The backend-neutral QUIC API (`Endpoint`) and both backends, plus an in-memory `Loopback` for tests |
| `wt`      | HTTP/3 SETTINGS, QPACK (static table and Huffman), extended CONNECT with `wt-available-protocols`, WebTransport streams, datagrams and capsules, and the `WtConnection` session state machine |
| `session` | The MoQT session state machine *(next)* |

## The QUIC API

`quic::Endpoint` is one sans-io type for both backends. You pick the backend
with `Backend::Quinn` or `Backend::Quiche` when you build it; the cargo
features decide which of the two exist. The caller owns the socket and the
clock: it passes received UDP payloads to `handle_datagram`, sends what
`poll_transmit` writes, fires `handle_timeout` at `poll_timeout`, and reads
`poll_event` for connections, streams and datagrams.

* **TLS:** quinn uses rustls with aws-lc-rs; quiche uses BoringSSL. Both take
  certificates and keys as `rustls-pki-types` values, and both trust the
  Mozilla roots plus any extra roots you pass.
* **Events are edge-triggered.** After `Readable`, read until `Blocked`,
  `Fin` or an error; after a write returns less than you gave it, wait for
  `Writable`.
* **Stream ids** follow RFC 9000 on both backends, so a stream id means the
  same thing whichever side or backend made it.
* **Reading a peer stream that has not arrived yet** returns `Blocked` on
  both backends.
* **The clock:** quinn uses the `now` you pass. quiche reads the system clock
  inside its timer code, so with quiche a timer only fires once real time has
  reached it. The test `Loopback` waits for real time for that reason.

## WebTransport

`wt::WtConnection` runs one WebTransport session on a QUIC connection whose
ALPN is `h3`. It takes the connection's QUIC events and gives back
WebTransport events; stream and datagram calls go through it so it can add
and strip the stream headers (`0x54` + session id on unidirectional streams,
`0x41` + session id on bidirectional ones) and the datagram quarter-stream-id.

* The client waits for the server's SETTINGS before sending the extended
  CONNECT, as RFC 9220 requires, and offers subprotocols in
  `wt-available-protocols`. The server picks one in `wt-protocol`. MoQ uses
  this to agree on `moqt-18`.
* Both sides send SETTINGS in the current and older spellings (H3_DATAGRAM
  and its draft-04 id, WT_MAX_SESSIONS and the draft-02/07 ids) so older peers
  still recognise WebTransport.
* QPACK uses only the static table; moqqy advertises a dynamic table of 0.
* Stream reset and stop codes are 32-bit WebTransport codes, mapped into the
  HTTP/3 range on the wire.
* Capsules are written straight onto the CONNECT stream, as the common
  WebTransport implementations do. CLOSE_WEBTRANSPORT_SESSION carries the
  application's code and reason.

## Tests

* Unit tests sit next to the code and use golden bytes where the draft gives
  or implies them.
* Integration tests connect a publisher and a subscriber in-process over
  every backend pair (quinn↔quinn, quiche↔quiche, quinn↔quiche), over raw
  QUIC and over WebTransport.
* End-to-end tests publish and subscribe through Cloudflare's relay. They run
  in GitHub Actions and read the relay URL from a repository secret.

## The MoQ Transport session

`moqqy::session::Session` speaks MoQT draft-18 over a `Transport`, which is
either raw QUIC (ALPN `moqt-18`) or a WebTransport session (ALPN `h3`,
subprotocol `moqt-18`). Like everything below it, it does no I/O: hand it the
QUIC events for its connection with `handle`, read `poll_event`, and call its
methods.

- **Setup.** Each side opens a unidirectional control stream and sends SETUP;
  the client goes first and the server answers once it has read the client's.
  Over raw QUIC the client puts PATH and AUTHORITY in its SETUP; over
  WebTransport they are the CONNECT request's, which the server sees as
  `SessionEvent::Requested` and answers with `accept` or `reject`.
- **Requests.** Every request opens its own bidirectional stream, and its
  replies and follow-ups travel on that stream with no request id. Client ids
  are even from 0, server ids odd from 1; a peer that uses the wrong parity
  or repeats an id is a protocol violation (session closed with 0x3).
  Served: SUBSCRIBE, PUBLISH, PUBLISH_NAMESPACE, SUBSCRIBE_NAMESPACE and
  TRACK_STATUS. FETCH and SUBSCRIBE_TRACKS are answered with REQUEST_ERROR
  NOT_SUPPORTED for now.
- **Objects.** `open_subgroup`, `write_object`, `write_status` and
  `close_subgroup` write a subgroup stream; `send_datagram` sends one object.
  Incoming objects arrive whole as `SessionEvent::Object`, tagged with the
  request their track alias belongs to. Data can overtake SUBSCRIBE_OK, so
  objects with an unknown alias are held (up to 16 MiB) while one of our
  SUBSCRIBEs waits for its answer, and released right after it.
- **Writes never block the caller.** Each stream has an output buffer that is
  flushed as flow control opens (`Writable`), so the application never has
  to handle a short write. `buffered(stream)` shows how much is waiting, for
  a publisher that wants to drop instead of queue.

## The blocking client and server (`io`)

`moqqy::io::Client` is the thinnest loop that turns the sans-io pieces into
a working client: one `std::net::UdpSocket`, one connection, one session.
The URL picks the transport (`https://` for WebTransport, `moqt://` for raw
QUIC). `poll(timeout)` sends what is queued, waits for a packet or a timer,
and returns the next `SessionEvent`; `session()` gives the `Session` and its
`Endpoint` for calls such as `subscribe`. It exists for examples, tests and
command-line tools; it is not the only way to run moqqy.

`tests/io.rs` runs it over real UDP on localhost against a publisher on
another thread, for every backend pair and both transports.
`tests/relay.rs` and the `Live relay` workflow use it against a live relay.

`moqqy::io::Server` is the same loop for the other side: one socket, one
server `Endpoint`, and a `Session` per client. It offers both ALPNs
(`moqt-18` and `h3`), and only picks the transport for a connection when its
handshake finishes and the ALPN is known; QUIC events that arrive before
then are held and replayed into the new session. `poll(timeout)` returns
`(SessionId, SessionEvent)` from whichever session has one, and
`session(id)` gives that session with the shared endpoint. A session leaves
the server's table when it reports `Closed`. `tests/io.rs` connects a raw
QUIC client and a WebTransport client to one port at once, and has the
server refuse a third by path.

## The tokio drivers (`tokio`)

`moqqy::tokio::Client` and `moqqy::tokio::Server`, behind the `tokio`
feature, are the async twins of the `io` ones. They share everything but
the socket with them: `io` keeps the URL parsing, the endpoint and session
set-up (`Target`), the client's event pump and the server's session table
(`ServerState`) in crate-private pieces, and each driver adds only its loop.
The tokio loop sends what is queued, then waits in a `select!` for a
datagram or the endpoint's next timer, feeds the endpoint, and pumps the
sessions.

`next_event`, `flush` and `connect` are cancel-safe. Events wait in a queue
until a call returns them, received datagrams are handed to the endpoint
in the same poll that took them off the socket, and a packet taken from the
endpoint that did not fit in the socket buffer is kept and sent first next
time. The drivers spawn nothing, so they run on a current-thread runtime as
well as a multi-thread one. `tests/tokio.rs` runs a `Publisher` and a
`Relay` on a tokio server with tokio clients, on every backend pair and both
transports, and drops every `next_event` that is not ready on its first
poll while 200 objects stream through; none may be lost or reordered.

## Publishing and subscribing (`pubsub`)

`Session` works message by message, which keeps it small and exact, but
leaves every application to write the same publisher bookkeeping.
`moqqy::pubsub` holds that once, still sans-io:

- **`Publisher`** owns the tracks of one namespace. It answers SUBSCRIBE for
  them (refusing unknown tracks with DOES_NOT_EXIST and ranges that have
  already passed with INVALID_RANGE), picks track aliases, and sends each
  object written with `write` to every subscriber of the track, on one
  subgroup stream per group per subscriber, so a slow subscriber holds up
  only itself. It keeps the objects of the group in progress, and nothing
  older, so a subscriber asking for the largest object starts at that
  group's first object (`JoinAt::GroupStart`, the default, which is what a
  video decoder needs) or at the latest one (`JoinAt::LargestObject`).
  `start_group` lets the caller number groups, for example by time, so
  numbers keep rising across restarts. `announce` sends PUBLISH_NAMESPACE,
  for publishing through a relay. When a subscriber's session cannot open
  another stream, it misses the rest of that group and picks up at the next.
- **`Subscriber`** remembers the subscriptions one side made and turns
  SUBSCRIBE_OK, objects, REQUEST_ERROR and PUBLISH_DONE about them into
  `SubscriberEvent`s.

Both take every session event and say whether it was theirs, so they sit
alongside the application's own handling. They find sessions through the
`SessionSet` trait, which `io::Client`, `io::Server` and `pubsub::One` (one
session driven by hand) implement. `tests/pubsub.rs` runs a publisher on an
`io::Server` with raw QUIC and WebTransport subscribers, on every backend
pair.

## The relay (`relay`, `moqqy relay`)

`moqqy::relay::Relay` is a relay with no I/O of its own: it takes every
session event from every session and reaches sessions through `SessionSet`,
like the `pubsub` types.

- **Routing.** PUBLISH_NAMESPACE is accepted and recorded; a namespace
  announced again by another session moves to the newer one (a publisher
  that reconnects should not wait out its old session's idle timeout). A
  SUBSCRIBE goes to the session that announced the longest prefix of the
  track's namespace, or is refused with DOES_NOT_EXIST.
- **One upstream subscription per track.** The first SUBSCRIBE for a track
  makes the relay subscribe upstream (asking for the largest object);
  SUBSCRIBEs that arrive before the publisher answers wait, and are served
  or refused with the publisher's answer.
- **Fan-out** uses a `pubsub::Publisher` per track namespace, fed with
  `Publisher::write_at` at the locations the publisher used. It keeps the
  group in progress, so later subscribers start at its first object.
  Objects that arrive out of order within a group are dropped.
- **Teardown.** When a track's last subscriber leaves, the relay
  unsubscribes upstream. When the publisher ends the track or its session
  closes, subscribers get PUBLISH_DONE. PUBLISH_NAMESPACE_DONE only stops new
  subscriptions; tracks already flowing carry on, as the draft describes.

Track aliases come from one counter for the process, so the relay's
publishers (one per namespace) never hand out the same alias on a session.

`moqqy relay` (`crates/moqqy-cli/src/relay.rs`) is a small program around
it: an `io::Server`, a `Relay`, WebTransport requests accepted at any path,
and a log line per relay event. It sits in the command's crate so the
library does not depend on `rcgen` or `clap`.
`tests/moqqy_relay.rs` runs a publisher, a raw QUIC subscriber and a
WebTransport subscriber through it on every backend pair, and the Relay CI
step publishes through the program with both client examples and
subscribes with both.


## Resource limits

A `Publisher` retains at most `MAX_CACHED_BYTES` (32 MiB of payload) and
`MAX_CACHED_OBJECTS` (4096 objects, including empty markers) in its current
group. A write exceeding either returns `PublishError::CacheFull`; start a
new group before retrying. An oversized write is rejected before changing the
active group, cached objects, or subscriptions. The relay ends a track whose upstream exceeds
these limits, rather than silently forwarding an incomplete group. Exhausted
object or group counters return `PublishError::IdExhausted`; object ID
`u64::MAX` is reserved for exhaustion in the publisher.

Subgroup writes return `SessionError::Backpressure` before changing the
encoder or queuing any part of the object when the application backlog would
exceed `MAX_STREAM_BACKLOG` (32 MiB) or `MAX_SESSION_BACKLOG` (128 MiB).
These budgets cover subgroup object writes waiting in the session, in addition
to the QUIC backend's own flow-control buffers. A publisher skips the rest of
that subscriber's subgroup on failure and can resume at the next group;
other subscribers continue. Applications writing directly can drain the
transport and retry the same object ID. `write_object_bytes` retains shared
`Bytes` payloads; `write_object` keeps its slice-based interface.

Session output accounting is maintained as writes are queued, accepted by the
transport, or discarded on cancellation or errors. `Session::buffered_total`
returns this total without scanning the queued streams.
