# moqqy design notes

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
| `quic`    | The backend-neutral QUIC API and both backends *(next)* |
| `wt`      | HTTP/3 SETTINGS, QPACK (static table), extended CONNECT, WT streams *(next)* |
| `session` | The MoQT session state machine *(next)* |

## Tests

* Unit tests sit next to the code and use golden bytes where the draft gives
  or implies them.
* Integration tests connect a publisher and a subscriber in-process over
  every backend pair (quinn↔quinn, quiche↔quiche, quinn↔quiche), over raw
  QUIC and over WebTransport.
* End-to-end tests publish and subscribe through Cloudflare's relay. They run
  in GitHub Actions and read the relay URL from a repository secret.
