# A simpler moqqy core: proposal

Status: proposal. Phases 1 and 2 are built (draft pull requests #79 and
the one after it); phases 3 to 5 wait for a decision. See `design.md` for how the
crate works today.

## Why

The layering is right: a sans-io QUIC API over two stacks, WebTransport on
top, the MoQT session, then `pubsub` and `relay`, with thin blocking and
Tokio drivers. What has grown hard to follow is inside the session, the
relay and the receive path:

- `Session` keeps about fifteen maps and sets keyed by stream, request id
  or track alias (`pending_uni`, `requests`, `by_request`, `data_in`,
  `subgroups_out`, `out`, `fetches_in`, `fetches_out`, `aliases`,
  `alias_streams`, `peer_request_ids`, `held`, `pending_done`,
  `to_finish`, ...). A stream's life is spread across them, and each
  request carries three booleans (`answered`, `done`, `peer_ended`) whose
  combinations decide when it is forgotten. The stream-credit leak fixed
  in #78 came from exactly this: one exit path forgot a stream without
  reading the peer's end.
- Received bytes are copied two or three times: the QUIC stack's buffer
  into a 16 KiB scratch array, the scratch into the decoder's `BytesMut`,
  and again when an object's chunks are joined.
- The relay and `Publisher` key everything by `TrackNamespace` and
  `Vec<u8>`, so each forwarded object does several ordered-map lookups by
  byte strings, and the relay walks every namespace for some events.
- A few things break the sans-io rule: `Relay::poll_timeout` reads
  `Instant::now()`, and a held SUBSCRIBE's deadline starts at the first
  `handle_timeout` call rather than when it arrived.
- Message parameters keep `LARGEST_OBJECT` and `TRACK_NAMESPACE_PREFIX` as
  pre-encoded bytes inside `Value::Bytes`, so they are decoded and
  re-encoded every time they are read or sent.

## The shape after

```
quic::Endpoint (enum over quinn | quiche, read_chunk -> Bytes)
  └─ wt::WtConnection (headers stripped, Bytes in and out)
       └─ session::Session
            streams: HashMap<StreamId, Stream>      one table, one lifecycle
            requests: HashMap<u64, StreamId>
            Stream { role: Control | Request(Request) | DataIn(Decoder)
                     | DataOut(Encoder) | FetchIn | FetchOut | Draining,
                     out: OutBuf, read_over: bool, write_over: bool }
            a stream is forgotten in exactly one place: when both are over
  └─ tracks::Fanout  (shared by Publisher and Relay)
       TrackId(u32) slab; subscribers by TrackId; per-object work is
       index lookups, no byte-string keys and no allocation
  └─ relay::Relay    routing only: announcements, upstream requests by
                     TrackId, FETCH pass-through; explicit `now`
```

## Phases

Each phase is its own pull request, keeps the tests green on both backends
and both transports, and can ship on its own.

1. **Zero-copy receive path** (built in the draft PR, no breaking change).
   `Endpoint::read_chunk` returns the next stream bytes as `Bytes`: quinn
   hands over the bytes of the STREAM frame as received, quiche copies
   once. `DataStreamDecoder` keeps the chunks as they arrived and cuts
   payloads out of them; only a header that straddles two chunks is
   joined. `Datagram::decode_bytes` slices the payload out of the
   datagram. Measured with the new ignored `receive_throughput` test
   (200 objects of 256 KiB over raw QUIC in memory, release build,
   encryption on both sides included), as the median of 10 runs taken in
   turns with the code before it on the same machine: quinn 332 to
   389 MB/s (+17%), quiche 351 to 459 MB/s (+31%). Single runs vary by
   up to 40% on a shared machine, so only medians are worth comparing.

2. **One stream table in `Session`** (internal, no API change). Replace the
   per-purpose maps with the `Stream` record above and an explicit request
   phase (`Sent`, `Answered`, `Closing`) in place of the three booleans.
   Every exit path ends in `Stream::close_read` / `close_write`, and the
   stream is forgotten only when both are over, which removes the class of
   leak #78 fixed. Also: a counter of unanswered SUBSCRIBEs instead of
   scanning all requests per early object. Built: `session/streams.rs`
   holds the table and its lifecycle, `session/input.rs` the reading side,
   and `session/mod.rs` the public API. Left for later: the track alias
   stored on the request instead of searched for, an explicit request
   phase in place of `answered` and `done`, and protocol errors as a
   typed `ProtocolError { code, reason }` instead of `String`.

3. **Typed parameters** (breaking: `coding::Value`). Add
   `Value::Location` and `Value::Namespace`, so `LARGEST_OBJECT` and
   `TRACK_NAMESPACE_PREFIX` are stored decoded. `ParamsExt` keeps its
   method names. The wire format does not change, so `web/` and the test
   vectors stay as they are.

4. **Track ids in `pubsub` and `relay`** (breaking in `relay` only if we
   choose to expose ids; `Publisher` keeps taking names). One `Fanout` that
   both `Publisher` and `Relay` use, keyed by `TrackId`. The relay maps
   (publisher session, request id) to a `TrackId` once, at SUBSCRIBE_OK,
   and every object after that is index lookups. Joining FETCH lookups and
   PUBLISH_OK routing become direct instead of walking every namespace.

5. **Explicit time and shared drivers** (breaking: `Relay::handle` and
   `Relay::handle_timeout` take `now`). Deadlines are stamped when a
   SUBSCRIBE arrives. `io` and `tokio` share one `Driver` for pumping
   events and timers, with session deadlines in a heap instead of a scan
   of every session per packet. `Endpoint` dispatches through an enum
   instead of `Box<dyn EndpointImpl>`, and `poll_transmit` rotates between
   connections without allocating, so one busy connection cannot delay
   the others.

## What changes for users

- moqqy-meet uses `tokio::Client`, `pubsub::{Publisher, Subscriber}`,
  `SessionEvent`, `io::Server` and `relay::Relay`. Phases 1, 2 and 4 do not
  change those. Phase 5 adds `now` to two `Relay` calls, a one-line change
  in moqqy-meet's `examples/test_relay.rs` and in `moqqy relay`. Phase 3
  only matters to code that builds `Value` by hand.
- Breaking phases would ship together as moqqy 0.4.0, since a minor
  version may break the API before 1.0.

## Smaller items found in the review, left for these phases

- When a subscriber cancels, `Publisher` ends its subgroup streams with a
  FIN, so whatever is still queued (up to 32 MiB a stream) is still sent
  to a subscriber that has left. Resetting them would free that at once;
  it changes behaviour a peer can see, so it needs a decision.
- `Session::peer_request_ids` keeps every request id a peer has used for
  the life of the session. A window above the lowest unseen id would bound
  it.
- quinn `poll_transmit` asks for one datagram at a time, so GSO batching
  is never used; worth measuring once phase 5 lands.
