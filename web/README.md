# moqqy.com

The project site, a live video and audio demo and Meet (video calls at
`/meet`), served by a Cloudflare Worker with
static assets. The site runs as plain JavaScript without a build step. Only the optional TypeScript example needs a compiler.

| Path | What it is |
| --- | --- |
| `public/` | The site: the home page, `/demo/`, the 404 page, shared styles (`styles.css` and `studio.css`) and small page scripts (`site.js`), plus the browser client |
| `public/js/moqqy/` | The browser MoQ client (draft-18 over WebTransport) and the WebCodecs video and audio publishers and players |
| `worker/index.js` | The Worker: security headers, `www` redirect, `/api/relay` |
| `worker/meet.js` | Meet's side of the Worker: the `/api/meet` routes and the `MeetRoom` Durable Object, one per meeting |
| `public/meet/` | The Meet app: home, pre-join preview, the call, chat; `fit.js` sizes the call's video tiles |
| `wrangler.jsonc` | Worker config, including the `moqqy.com` custom domains |
| `serve.js` | Runs the same Worker locally under Node, with `public/` as the assets |
| `test/` | Unit tests (`node --test`), including wire vectors shared with the Rust crate |
| `e2e/browser.mjs` | Headless Chrome or Firefox publishes a fake camera and microphone through a live relay the way a visitor does, and a second tab, in either browser, must show the pictures and play the sound |
| `e2e/chrome.mjs`, `e2e/firefox.mjs` | Drive Chrome over the DevTools protocol and Firefox over WebDriver BiDi, with no packages |
| `e2e/meet.mjs` | Two people in one meeting in headless Chrome, through the real Durable Object under `wrangler dev`: create, join, chat, camera and microphone, leave; with a relay token, video and audio over MoQ both ways |
| `e2e/screenshots.mjs` | Full-page screenshots of every page at desktop and phone sizes, dark and light; CI keeps them as the `site-screenshots` artifact |

## The browser client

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

## TypeScript clock subscriber

The browser session module has adjacent declarations in `public/js/moqqy/session.d.ts`.
Import `MoqSession` from `session.js` directly for typed publishing and subscriptions.
The declarations cover the session module, not the separate audio and video helpers.

From the repository root, set `RELAY` to an authorized draft 18 publish URL and run
`cargo run --example client -- pub "$RELAY"`. In another terminal:

```sh
tsc web/public/examples/clock.ts --strict --target ES2022 --module ES2022
node web/serve.js
```

In the browser console at `http://localhost:8787`, use a subscribe URL for the same relay:

```js
const { readClock } = await import("/examples/clock.js");
await readClock("https://relay.example/token");
```

The clock publisher starts a group each minute. The subscriber requests the largest
object so it can join the current group. The generated JavaScript is ignored by Git.

## Run it locally

```sh
node serve.js            # http://localhost:8787
node --test              # unit tests
MOQQY_RELAY_PUB_SUB_TOKEN=… MOQQY_RELAY_SUB_TOKEN=… node e2e/browser.mjs chrome firefox  # publisher, watcher
node e2e/screenshots.mjs # PNGs in ./screenshots
node e2e/meet.mjs        # Meet, two tabs (needs wrangler; add MOQQY_RELAY_PUB_SUB_TOKEN for media)
npx wrangler dev         # the Worker with Meet's Durable Object, http://localhost:8787
```

`serve.js` has no Durable Objects, so Meet only works under `wrangler dev`
(or deployed).

`localhost` counts as a secure origin, so camera capture and WebTransport work
without a certificate.

The homepage illustrates the transport stack with an SVG diagram that automatically alternates between WebTransport and raw QUIC. The guide is at `/#start`. Publishing and viewing are available on the dedicated `/demo/` page. Legacy `/#demo` links redirect there. Legacy guide links redirect to the corresponding section. DM Sans is served locally with its Open Font License. The diagram respects reduced motion.

## Deploy to Cloudflare

Every push to `main` that changes `web/` deploys it with the
`Deploy moqqy.com` workflow (`.github/workflows/deploy.yml`); pull requests
get a dry run. The Worker is named `moqqy` and claims `moqqy.com` and
`www.moqqy.com` as custom domains, so Cloudflare creates their DNS records and
certificates on the first deploy. That needs the `moqqy.com` zone in the same
Cloudflare account, with no other DNS records already on those two names.

The workflow needs two repository secrets:

| Secret | Value |
| --- | --- |
| `CLOUDFLARE_ACCOUNT_ID` | The account ID, shown on the account home page and in the API section of the moqqy.com zone overview |
| `CLOUDFLARE_API_TOKEN` | An account API token (Manage account, Account API tokens, Create Token) with the permissions below |

Token permissions, as few as the deploy needs:

- Account, Workers Scripts (or Workers in the newer list): Edit (Admin),
  because the first deploy creates the Worker. Editor is enough after that.
- Zone, Workers Routes: Edit, on the `moqqy.com` zone, for the custom domains.

A token made from the "Edit Cloudflare Workers" template also works, if its
zone resources include `moqqy.com`. Without the secrets the workflow skips the
deploy with a warning. Run it by hand from the Actions tab to redeploy.

To deploy from your own machine instead: `npx wrangler deploy` in this folder.

## Give the demo its relay tokens

The demo only uses the relay tokens the Worker holds. Visitors cannot paste
a token of their own, and links carry only a broadcast name, so until these
are set the page can neither publish nor watch. Set these as Worker secrets, in the dashboard (Workers & Pages,
`moqqy`, Settings, Variables and Secrets, Add, type Secret) or with
`npx wrangler secret put <NAME>` in this folder. Deploys keep them.

Use type Secret, not Text. A deploy deletes Text variables that
`wrangler.jsonc` does not list, and wrangler prints their values in the
deploy log as it does. The deploy workflow checks for this first
(`scripts/check-worker-vars.mjs`): it hides every Text value from the log and
stops, naming the variables, before wrangler runs.

| Secret | Value | What it turns on |
| --- | --- | --- |
| `MOQQY_RELAY_SUB_TOKEN` | A subscribe-only relay token | Watching: `/api/relay` gives every visitor this watch URL |
| `MOQQY_RELAY_PUB_SUB_TOKEN` | A publish and subscribe relay token | Publishing, with the two below |
| `TURNSTILE_SITE_KEY` | The Turnstile widget's site key | |
| `TURNSTILE_SECRET_KEY` | The Turnstile widget's secret key | |

Publishing turns on only when the last three are all set. Make the
Turnstile widget in the dashboard: Turnstile (under Application security),
Add widget, any name, hostnames `moqqy.com` and `www.moqqy.com`, widget mode
Managed, no pre-clearance. It shows the site key and the secret key.

How a visitor goes live:

1. The page runs an invisible Turnstile check (a visitor that looks like a bot
   gets a box to tick).
2. It posts the check's token to `POST /api/publish`. The Worker verifies it
   with Cloudflare, allows each IP address 3 broadcasts a minute (the
   `PUBLISH_LIMIT` rate limit binding in `wrangler.jsonc`), and answers with
   the publish URL, a random broadcast name and the limits: 15 minutes, up to 1080p.
3. The page publishes under that name, counts down, and stops at 15 minutes.
   The share link is `/demo/?watch=<name>`, with no token in it.

What this does not stop: the publish URL reaches the visitor's browser, so
someone determined can copy the token out and use it elsewhere, under any
name and for longer, until you replace it. The check, the rate limit and the
time cap make abuse slow and visible, not impossible. If that happens, make a
new publish token for the relay, put it in `MOQQY_RELAY_PUB_SUB_TOKEN`, and
delete the old one.

Never put a publish token in `MOQQY_RELAY_SUB_TOKEN`: `/api/relay` hands
that one to every visitor.

To try publishing locally, use Cloudflare's always-pass Turnstile test
keys:

```sh
TURNSTILE_SITE_KEY=1x00000000000000000000AA \
TURNSTILE_SECRET_KEY=1x0000000000000000000000000000000AA \
MOQQY_RELAY_PUB_SUB_TOKEN=… MOQQY_RELAY_SUB_TOKEN=… node serve.js
```

## Meet

Video calls at `moqqy.com/meet`. Anyone can join a meeting with its link or
code; only creating one needs a Turnstile check. A meeting code is nine
lowercase letters in threes, like `kfr-tmb-wad`, without `i`, `l` or `o`.
Links with capitals or without dashes go to the right meeting.

### How it is built

Signalling is a Durable Object; media is Media over QUIC through the relay.

- **One `MeetRoom` Durable Object per meeting**, named by its code
  (SQLite-backed, WebSocket Hibernation API, so a quiet call costs nothing).
  It knows who is in the call, their name, camera, microphone and raised
  hand, which tracks each person publishes, and the chat. It sends changes to
  everyone over one WebSocket per person and hands each the relay URL.
- **Namespaces and tracks**, the way MoQ conferencing drafts lay them out
  ([MOCHA meetings](https://datatracker.ietf.org/doc/draft-jennings-moq-mocha-meetings/),
  [hang](https://datatracker.ietf.org/doc/draft-lcurley-moq-hang/)): the
  meeting is a namespace, each person has their own namespace inside it,
  and their media are tracks in that:

  | | |
  | --- | --- |
  | Meeting namespace | `moqqy/meet/<code>` |
  | One person's namespace | `moqqy/meet/<code>/<person>` |
  | Their tracks | `audio` (Opus), `video` (camera), `screen` (screen share) |

  Each person opens one MoQ session, announces their own namespace once and
  publishes the tracks that are on. Everyone subscribes to the others'
  tracks. The room is the catalog: it lists each person's live tracks.
- **Turning a camera off ends the `video` track**, so the camera light goes
  off; turning it on publishes `video` again. Each run's group ids start at
  the clock time in milliseconds (as MOCHA does), so a new run's groups are
  always above an old one's in any relay cache, and the room gives the run's
  number so subscribers know to subscribe again. A muted microphone keeps
  its track and sends silence.
- **Chat** lives in the room's SQLite: the last 500 lines, the last 200 sent
  to someone joining. "Joined" and "left" are chat lines too; "left" waits
  15 seconds so a reload is not a leave and a join. The chat is cleared a day
  after the call empties, and a meeting nobody uses for 30 days is deleted.

### What it needs

- `MEET_ROOM`, the Durable Object binding, and its migration (`meet-v1`) are
  in `wrangler.jsonc`; the deploy creates them. On the free plan Durable
  Objects must be SQLite-backed, which these are.
- `MOQQY_RELAY_PUB_SUB_TOKEN` (the demo's publish token) for media. Set
  `MOQQY_MEET_RELAY_TOKEN` as well to give Meet its own token, which you can
  then replace without touching the demo. Without either, calls have chat
  only.
- `TURNSTILE_SITE_KEY` and `TURNSTILE_SECRET_KEY` to create meetings. The
  check must carry the action `create-meeting`, so a token made for the
  demo cannot create meetings. Joining needs no check.

What this leaves open: anyone in any meeting gets a publish and subscribe
relay URL, so the token can be copied out and used elsewhere until you
replace it. Meetings have no size or time limit. Relay traffic and Durable
Object use are billed to the account. Replacing `MOQQY_MEET_RELAY_TOKEN`
cuts off copied tokens without touching the demo.
