# The moqqy meet protocol

A call has two parts: **signalling**, JSON messages over one WebSocket between each person and the room's server, and **media**, Media over QUIC (MoQ Transport draft-18) through a relay. The server never touches media. This is version 1 (`PROTOCOL_VERSION`), the same protocol moqqy.com/meet spoke before Meet moved to meet.moqqy.com.

## Signalling

The client opens `wss://<server>/<base>/<room>/ws`. Every message is one JSON object with a `type`, at most 8 KB. Clients send `"ping"` (plain text) right after `hello` and then every 25 s; the server answers `"pong"`, without waking the room where it can. Once a server has answered one ping, a client treats a connection that answers nothing for two ping times as dropped and reconnects, and it checks at once when the browser reports a network change.

### Client to server

| Message | Fields |
| --- | --- |
| `hello` | `v` (1), `name`, `mic`, `cam`, `hand`, `metadata`, and when reconnecting `resume` (the id it had), `resumeToken` (the token from its last `welcome`), `joinedAt`, `media`. First message on every connection. |
| `update` | Any of `name`, `mic`, `cam`, `hand`, `metadata`, `media`. |
| `chat` | `text`, at most 2000 characters. |
| `signal` | `data` (any JSON, at most 4 KB), and `to` (a person's id) to send it to one person only. |

### Server to client

| Message | Fields |
| --- | --- |
| `welcome` | `v`, `room`, `self` (a person, with your id), `namespace` (the room's media namespace), `prefix` (yours), `relay` (the MoQ relay URL, or null for chat only), `peers` (everyone else), `chat` (the last 200 lines), `resumeToken` (a secret for this connection only, 32 hex digits, that the client sends back when it reconnects). |
| `join` | `peer`, and `back: true` when it is someone reconnecting. |
| `update` | `peer`, after any change to a person, yourself included. |
| `leave` | `id`. |
| `chat` | `message`: `{ id, at, kind, from, name, text }`. `kind` is `text`, `join` or `leave`; the room says join and leave lines itself. |
| `signal` | `from`, `data`. |
| `error` | `code`, `message`: a message was refused (`bad-message`, `too-long`, `no-hello`). The connection stays open. |

A person is `{ id, name, mic, cam, hand, media, metadata, joinedAt }`. Ids are 12 letters and digits. `media` lists the tracks they publish now, each with its run number: `{ "audio": 1765880000123, "video": 1765880004567 }`.

### Closing

The server closes a connection with one of these codes when the client should not reconnect:

| Code | Reason | |
| --- | --- | --- |
| 4404 | `not-found` | The room does not exist. |
| 4403 | `forbidden` | The server's join check refused. |
| 4410 | `removed` | Someone took this person out of the room. |
| 4429 | `full` | The room has `maxParticipants` people. |
| 4409 | `replaced` | The same person connected again, and this connection was replaced. |

Any other close is a dropped connection: the client reconnects with backoff, says `hello` with `resume` and `resumeToken`, and keeps its id, so its media namespace stays the same and others see no leave and join. The server shows "left" in the chat only if the person is not back within `leaveGraceMs` (15 s).

After a network change (Wi-Fi to mobile data, say) the server can go on seeing the old connection as open for minutes, while the client has already reconnected. When a `hello` carries the `resume` id and `resumeToken` of a connection that is still open, that connection is replaced: the server closes it with 4409, tells nobody it left, and the new connection keeps the id (others get `join` with `back: true`). So nobody is in the room twice. Without the right token, a `resume` id that is in use, or held by someone who left within the grace time, gets a new id instead. Clients also never list their own id, or their previous one, among the people they see.

## Media

Each person opens one MoQ session to the relay from `welcome`, announces their own namespace and publishes their tracks under it:

```
<prefix>/<room>/<person id>    for example  moqqy/meet/kfr-tmb-wad/a1b2c3d4e5f6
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
