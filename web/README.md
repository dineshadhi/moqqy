# moqqy in the browser

The JavaScript side of moqqy: a Media over QUIC (draft-18) client for the
browser over WebTransport, and WebCodecs video and audio publishers and
players. It is plain JavaScript modules with no dependencies and no build
step. It speaks the same wire format as the Rust crate in `crates/moqqy`;
both check themselves against the same test vectors.

moqqy.com (`site/`) serves it at `/js/moqqy/`, and its demo is built on it.
[moqqy-meet](https://github.com/dineshadhi/moqqy-meet), the video call app at
meet.moqqy.com, keeps a copy of `src/`.

| Path | What it is |
| --- | --- |
| `src/wire.js` | Control messages: encode and decode, no I/O |
| `src/data.js` | Data streams: subgroup headers and objects, no I/O |
| `src/session.js` | `MoqSession`: one MoQ session over a WebTransport connection; `session.d.ts` declares it |
| `src/media.js` | `VideoPublisher` and `VideoPlayer` on WebCodecs |
| `src/audio.js` | `AudioPublisher`, `AudioPlayer` and `Playout` (Opus, pictures and sound in step); `capture-worklet.js` is its microphone capture |
| `src/index.js` | Everything above, from one import |
| `src/meet/` | The meet library: a `Room` for video calls in the browser, and in `server/` the room server's logic with no I/O of its own, plus in-memory and Cloudflare Durable Object adapters. `index.d.ts` and `server/*.d.ts` declare it |
| `meet-protocol.md` | The meet library's signalling messages and how calls are laid out on the relay |
| `test/` | Unit tests (`node --test`), with a fake WebTransport (`fake-webtransport.js`) and the wire vectors shared with Rust (`vectors.json`); the meet library's tests are in `test/meet/`, with a TypeScript program in `test/meet/types/` that uses every type |

Code that does no I/O (message and stream formats, and in time the state of
a call) belongs in its own module beside `wire.js` and `data.js`, so it can
be tested in Node without a browser and used on a server as well as in a
page. Video-call building blocks go in `src/meet/`, with their tests in
`test/meet/`.

## The meet library

`src/meet/` is a library for building video calls on moqqy. It has no UI
and no styles. The [moqqy-meet](https://github.com/dineshadhi/moqqy-meet)
app at meet.moqqy.com is built on it, and so can anyone else's call app.

In the browser, one `Room` is one call from one person's side:

```js
import { Room } from "/js/moqqy/meet/index.js";

const room = new Room({ url: "/api/meet/kfr-tmb-wad/ws", name: "Asha" });
room.on("participantJoined", (person) => console.log(person.name, "joined"));
room.on("trackPublished", (track) => track.kind !== "audio" && grid.append(track.attach()));
room.on("message", (line) => console.log(line.name, line.text));
await room.join();
await room.localParticipant.setCameraEnabled(true);
await room.localParticipant.setMicrophoneEnabled(true);
room.sendMessage("hello");
```

Signalling goes over one WebSocket to the room's server: who is in the
call, their name, camera, microphone and raised hand, which tracks they
publish, and the chat. Pictures and sound go person to person over MoQ
through a relay, whose URL the room server hands out: each person publishes
`audio`, `video` and `screen` tracks under `<prefix>/<room>/<person>`.
Turning a camera off ends its track; turning it on publishes a new run,
whose group ids start at the clock time so they are always above an old
run's. [`meet-protocol.md`](meet-protocol.md) has every message. Every
outside thing (the WebSocket, the media classes from `src/`,
`navigator.mediaDevices`) can be passed in, so the tests run the whole
`Room` under Node with fakes.

Media reconnects independently of the room's WebSocket. Coming back online,
an interface change reported by the browser, and a signaling reconnect replace the media session
and republish/resubscribe while retaining device tracks and participant identity.
Network notifications are coalesced over 250 ms. Returning to the foreground
probes signaling without replacing healthy media. If expected remote audio/camera
objects stop arriving for 15 seconds, a watchdog redials even when the old
transport still looks open. Quiet rooms and screen-only streams are excluded;
custom players without receive/frame counters are not monitored.

`Room` options `mediaConnectTimeoutMs` and `mediaStallTimeoutMs` change the
startup deadline and watchdog grace period (positive milliseconds, both default
to 15000). Failed startup retries after 1500 ms; leaving cancels pending work
and timers. Late results from obsolete attempts are closed and ignored.
`MoqSession.connect()` also accepts `timeoutMs` (default 15000, covering
WebTransport readiness and MoQ SETUP) and `signal` for cancellation.

To check the relay before someone joins, and give the call a head start,
open the session on the pre-join page and hand it to the `Room`. A room's
info (`GET /api/meet/<room>`) includes `relay` for someone allowed in:

```js
import { Room, openRelaySession } from "/js/moqqy/meet/index.js";

const info = await (await fetch("/api/meet/kfr-tmb-wad")).json();
const relay = info.relay ? openRelaySession(info.relay) : null;
relay?.ready.then(() => hideWarning(), () => showWarning());
const room = new Room({ url: "/api/meet/kfr-tmb-wad/ws", name: "Asha", relaySession: relay });
```

The `Room` uses that session if it went to the relay the room hands out and
is still open when media starts; otherwise it closes it and opens its own.

The server side is sans-io. `server/core.js` has `RoomCore`, all the rules
of a room (who is in it, names, camera and microphone state, raised hands,
track runs, chat, signals, removing someone), driven by plain calls and
talking to the world only through a small storage interface and a host
interface it is given. Two adapters wrap it:

- `server/memory.js`: `MemoryServer` and `MemoryRoom`, in memory, for tests
  and for running on any WebSocket server.
- `server/cloudflare.js`: `createMeetRoom(options)` makes the Durable Object
  class (SQLite storage, WebSocket Hibernation), and `createMeetHandler`
  answers the routes: `POST /api/meet` makes a room, `GET
  /api/meet/<room>` looks one up, `GET /api/meet/<room>/ws` joins. `options`
  can be a function of the Worker's `env`, so a deployment can set limits
  like the most people in a call from its variables. `verifyTurnstile`
  checks a Turnstile token for a create check.

```js
import { createMeetHandler, createMeetRoom } from "moqqy-web/meet/server/cloudflare.js";

export const MeetRoom = createMeetRoom((env) => ({ maxParticipants: Number(env.MAX_PEOPLE) || 0 }));
const meet = createMeetHandler({ relayUrl: (env) => env.MOQ_RELAY_URL });
export default { fetch: async (request, env, ctx) => (await meet(request, env, ctx)) ?? env.ASSETS.fetch(request) };
```

## Test it

```sh
cd web
node --test          # everything, the meet library included
npm run typecheck    # the meet library's .d.ts files
```

The vectors in `test/vectors.json` are written by the Rust crate. After a
deliberate wire format change, rewrite them from the repository root with
`MOQQY_UPDATE_VECTORS=1 cargo test -p moqqy-rs --test web_vectors`, then make
these tests pass again.

## Use it

```js
import { MoqSession, VideoPublisher, VideoPlayer, AudioPublisher, AudioPlayer, Playout } from "/js/moqqy/index.js";

// Publish a camera and microphone.
const session = await MoqSession.connect("https://draft-18.cloudflare.mediaoverquic.com/<token>");
const video = new VideoPublisher(session, "moqqy/demo/hello");
const audio = new AudioPublisher(session, "moqqy/demo/hello");
await session.publishNamespace("moqqy/demo/hello");
const stream = await navigator.mediaDevices.getUserMedia({ video: true, audio: true });
await video.start(stream.getVideoTracks()[0]);
await audio.start(stream.getAudioTracks()[0]);

// Watch and listen somewhere else, with pictures and sound in step.
const viewer = await MoqSession.connect("https://draft-18.cloudflare.mediaoverquic.com/<subscribe token>");
const playout = new Playout();
const player = new VideoPlayer(document.querySelector("canvas"), { playout });
const sound = new AudioPlayer({ playout });
const subscription = await player.play(viewer, "moqqy/demo/hello");
await sound.play(viewer, "moqqy/demo/hello");
await subscription.done; // the broadcast ended
```

`MoqSession` is the general client: `publishNamespace`, `publishTrack` (with
`appendGroup()` and `GroupWriter.write()`) and `subscribe`, which returns an
async iterator of objects. Each video frame is one object; each keyframe starts
a new group, so a viewer that joins late starts at the next keyframe.

Sound is the `audio` track: Opus, one packet (about 20 ms) per object, mono,
with a new group every second and whenever a viewer subscribes. It is sent
ahead of video when the network is short. Every object of both tracks
carries its capture time, and a `Playout` shared by the two players plays
each at its capture time plus one delay, which follows how late the sound
arrives, so pictures and sound stay in step. Without sound, pictures show as
soon as they are decoded.

## TypeScript

The session module has declarations beside it in `src/session.d.ts`.
Import `MoqSession` from `session.js` directly for typed publishing and subscriptions.
The declarations cover the session module, not the separate audio and video helpers.

The site has a small typed example, `site/public/examples/clock.ts`. From
the repository root, set `RELAY` to an authorized draft 18 publish URL and
run `cargo run --example client -- pub "$RELAY"`. In another terminal:

```sh
node site/scripts/copy-web.mjs   # puts this library where the example imports it from
tsc site/public/examples/clock.ts --strict --target ES2022 --module ES2022
node site/serve.js
```

In the browser console at `http://localhost:8787`, use a subscribe URL for the same relay:

```js
const { readClock } = await import("/examples/clock.js");
await readClock("https://relay.example/token");
```

The clock publisher starts a group each minute. The subscriber requests the largest
object so it can join the current group. The generated JavaScript is ignored by Git.
