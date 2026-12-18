# The moqqy meet protocol

A call has two parts: **signalling**, JSON messages over one WebSocket between each person and the room's server, and **media**, Media over QUIC (MoQ Transport draft-18) through a relay. The server never touches media. This is version 1 (`PROTOCOL_VERSION`), the same protocol moqqy.com/meet spoke before Meet moved to meet.moqqy.com.

## Signalling

The client opens `wss://<server>/<base>/<room>/ws`. Every message is one JSON object with a `type`, at most 8 KB. Clients send `"ping"` (plain text) right after `hello` and then every 25 s; the server answers `"pong"`, without waking the room where it can. Once a server has answered one ping, a client treats a connection that answers nothing for two ping times as dropped and reconnects, and it checks at once when the browser reports a network change.

### Client to server

| Message | Fields |
| --- | --- |
| `hello` | `v` (1), `name`, `mic`, `cam`, `hand`, `metadata`, and when reconnecting `resume` (the id it had), `resumeToken` (the token from its last `welcome`), `joinedAt`, `media`; and `mediaState`. First message on every connection. |
| `update` | Any of `name`, `mic`, `cam`, `hand`, `metadata`, `media`, `mediaState`. |
| `chat` | `text`, at most 2000 characters. |
| `signal` | `data` (any JSON, at most 4 KB), and `to` (a person's id) to send it to one person only. |

### Server to client

| Message | Fields |
| --- | --- |
| `welcome` | `v`, `room`, `self` (a person, with your id), `namespace` (the room's media namespace), `prefix` (yours), `relay` (the MoQ relay URL, or null for chat only), `peers` (everyone else, with those who are away marked `away: true` and given `graceMs`, the time left before they count as gone), `chat` (the last 200 lines), `resumeToken` (a secret for this connection only, 32 hex digits, that the client sends back when it reconnects), `mediaKey` (`{ epoch, key }`, the room's media key, 32 bytes as base64url; left out when the server's `encryptMedia` is off). |
| `join` | `peer`, and `back: true` when it is someone reconnecting. |
| `update` | `peer`, after any change to a person, yourself included. |
| `leave` | `id`; and `away: true` with `graceMs` when the person's connection dropped (see Closing). A later `leave` without `away` means they are gone. |
| `chat` | `message`: `{ id, at, kind, from, name, text }`. `kind` is `text`, `join` or `leave`; the room says join and leave lines itself. |
| `signal` | `from`, `data`. |
| `key` | `epoch`, `key`: a new media key, sent to everyone left after someone is removed. |
| `error` | `code`, `message`: a message was refused (`bad-message`, `too-long`, `no-hello`, or `rate-limited` when a person sends chat, updates or signals faster than the server's `rateLimits`, or the room's chat is too busy). The connection stays open. |

A person is `{ id, name, mic, cam, hand, media, mediaState, metadata, joinedAt }`. Ids are 8 hex digits. `media` lists the tracks they publish now, each with its run number: `{ "audio": 1765880000123, "video": 1765880004567 }`. `mediaState` is how their own media connection to the relay is doing, as they report it: `off`, `connecting`, `connected`, `reconnecting`, `failed` (the relay could not be reached; they keep trying) or `unsupported`, and `null` for a client that does not report it. Someone in the room whose `mediaState` is not `connected` can be neither seen nor heard, so apps should say so rather than show an empty tile.

### Closing

The server closes a connection with one of these codes when the client should not reconnect:

| Code | Reason | |
| --- | --- | --- |
| 4404 | `not-found` | The room does not exist. |
| 4403 | `forbidden` | The server's join check refused. |
| 4410 | `removed` | Someone took this person out of the room. |
| 4429 | `full` | The room has `maxParticipants` people. |
| 4409 | `replaced` | The same person connected again, and this connection was replaced. |

A close with 1000 (the client's `leave()`) or one of these codes takes the person out at once: others get `leave` with just the `id`.

Any other close is a dropped connection (a network change, a reload, a laptop going to sleep). Others get `leave` with `away: true` and `graceMs`, and keep the person listed, marked away. The client reconnects with backoff, says `hello` with `resume` and `resumeToken`, and keeps its id, so its media namespace stays the same; others get `join` with `back: true`, which clears the mark. If the person is not back within `leaveGraceMs` (15 s), the server sends everyone a plain `leave` and says "left" in the chat. Clients also drop someone still away a little after the `graceMs` they were given, in case that `leave` never reaches them.

After a network change (Wi-Fi to mobile data, say) the server can go on seeing the old connection as open for minutes, while the client has already reconnected. When a `hello` carries the `resume` id and `resumeToken` of a connection that is still open, that connection is replaced: the server closes it with 4409, tells nobody it left, and the new connection keeps the id (others get `join` with `back: true`). So nobody is in the room twice. Without the right token, a `resume` id that is in use, or held by someone who left within the grace time, gets a new id instead. Clients also never list their own id, or their previous one, among the people they see.

## Media

Each person opens one MoQ session to the relay from `welcome`, announces their own namespace and publishes their tracks under it:

```
<prefix>/<room>/<person id>    for example  moqqy/meet/kfr-tmb-wad/a1b2c3d4
  audio    Opus, from the microphone
  video    the camera, WebCodecs (VP8 first, else H.264)
  screen   a shared screen, window or tab
```

The objects are moqqy's browser media format (moqqy `web/src/media.js` and `audio.js`): each video group is one group of pictures that starts with a keyframe, and the first object of each group carries the decoder config, so a subscriber can start at any group. Each object carries its capture time.

A track's **run** starts when it is published and ends when it stops. Each run starts its group ids at the publisher's clock time in milliseconds (above any earlier run's), and the person's `media` field gives the run number. When the room lists a new run, everyone else subscribes to it; when the run is gone from `media`, they unsubscribe. So:

- **Camera off** ends the `video` track and removes it from `media`. **Camera on** publishes a new run.
- **Microphone off** keeps `audio` published and sends silence (`mic: false` tells others), so unmuting is instant.
- **Media reconnect**: after a lost session the client connects again, publishes every track that is on as a new run, and updates `media`.

Subscribers start at the latest group. A person's audio and video are played on one clock (moqqy's `Playout`), so pictures stay in step with sound.

### Encryption

A relay token lets anyone who holds it subscribe to and publish any track on that relay, and one token is usually shared by every call. So when the `welcome` carries a `mediaKey`, every object payload is sealed with AES-GCM (moqqy `web/src/cipher.js`) before it leaves the browser:

```
0xE5 | key epoch (u32, big endian) | 12-byte random IV | ciphertext + 16-byte tag
```

The associated data is `<namespace>\0<track>\0<group>\0<object id>`, so an object cannot be moved to another track or place. Players drop anything that does not open: objects from someone without the key, plain objects, and anything changed on the way. When someone is removed, the server makes a new key (the next epoch) and sends `key` to everyone else; senders switch at once, and players keep the last three keys so objects sealed just before the change still play. People who join later get the current key in their `welcome`.

What a token holder without the key can still see: which calls exist (namespaces), their track names and object sizes and timing, and they can use the relay's bandwidth.
