# moqqy in the browser

The JavaScript side of moqqy: a Media over QUIC (draft-18) client for the
browser over WebTransport, and WebCodecs video and audio publishers and
players. It is plain JavaScript modules with no dependencies and no build
step. It speaks the same wire format as the Rust crate in `crates/moqqy`;
both check themselves against the same test vectors.

moqqy.com (`site/`) serves it at `/js/moqqy/`, and its demo and Meet pages
are built on it. [moqqy-meet](https://github.com/dineshadhi/moqqy-meet)
keeps a copy of `src/`.

| Path | What it is |
| --- | --- |
| `src/wire.js` | Control messages: encode and decode, no I/O |
| `src/data.js` | Data streams: subgroup headers and objects, no I/O |
| `src/session.js` | `MoqSession`: one MoQ session over a WebTransport connection; `session.d.ts` declares it |
| `src/media.js` | `VideoPublisher` and `VideoPlayer` on WebCodecs |
| `src/audio.js` | `AudioPublisher`, `AudioPlayer` and `Playout` (Opus, pictures and sound in step); `capture-worklet.js` is its microphone capture |
| `src/index.js` | Everything above, from one import |
| `test/` | Unit tests (`node --test`), with a fake WebTransport (`fake-webtransport.js`) and the wire vectors shared with Rust (`vectors.json`) |

Code that does no I/O (message and stream formats, and in time the state of
a call) belongs in its own module beside `wire.js` and `data.js`, so it can
be tested in Node without a browser and used on a server as well as in a
page. Video-call building blocks go in `src/meet/`, with their tests in
`test/meet/`.

## Test it

```sh
cd web
node --test
```

The vectors in `test/vectors.json` are written by the Rust crate. After a
deliberate wire format change, rewrite them from the repository root with
`MOQQY_UPDATE_VECTORS=1 cargo test -p moqqy --test web_vectors`, then make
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
