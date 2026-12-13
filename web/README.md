# moqqy.com

The project site and a live video demo, served by a Cloudflare Worker with
static assets. Everything here is plain JavaScript with no dependencies and no
build step.

| Path | What it is |
| --- | --- |
| `public/` | The site: the home page, `/demo/` and the browser client |
| `public/js/moqqy/` | The browser MoQ client (draft-18 over WebTransport) and the WebCodecs video publisher and player |
| `worker/index.js` | The Worker: security headers, `www` redirect, `/api/relay` |
| `wrangler.jsonc` | Worker config, including the `moqqy.com` custom domains |
| `serve.js` | Runs the same Worker locally under Node, with `public/` as the assets |
| `test/` | Unit tests (`node --test`), including wire vectors shared with the Rust crate |
| `e2e/browser.mjs` | Headless Chrome publishes a fake camera through a live relay and a second tab watches it |

## The browser client

```js
import { MoqSession, VideoPublisher, VideoPlayer } from "/js/moqqy/index.js";

// Publish a camera.
const session = await MoqSession.connect("https://draft-18.cloudflare.mediaoverquic.com/<token>");
const publisher = new VideoPublisher(session, "moqqy/demo/hello");
await session.publishNamespace("moqqy/demo/hello");
const stream = await navigator.mediaDevices.getUserMedia({ video: true });
await publisher.start(stream.getVideoTracks()[0]);

// Watch it somewhere else.
const viewer = await MoqSession.connect("https://draft-18.cloudflare.mediaoverquic.com/<subscribe token>");
const player = new VideoPlayer(document.querySelector("canvas"));
const subscription = await player.play(viewer, "moqqy/demo/hello");
await subscription.done; // the broadcast ended
```

`MoqSession` is the general client: `publishNamespace`, `publishTrack` (with
`appendGroup()` and `GroupWriter.write()`) and `subscribe`, which returns an
async iterator of objects. Each video frame is one object; each keyframe starts
a new group, so a viewer that joins late starts at the next keyframe.

## Run it locally

```sh
node serve.js            # http://localhost:8787
node --test              # unit tests
MOQQY_RELAY_PUB_SUB_TOKEN=… MOQQY_RELAY_SUB_TOKEN=… node e2e/browser.mjs
```

`localhost` counts as a secure origin, so camera capture and WebTransport work
without a certificate.

## Deploy to Cloudflare

The Worker is named `moqqy` and claims `moqqy.com` and `www.moqqy.com` as
custom domains. Cloudflare creates the DNS records and certificates on the
first deploy, as long as the `moqqy.com` zone is in the same Cloudflare
account.

Either connect the repository once in the Cloudflare dashboard (Workers &
Pages, Create, Import a repository) with:

- Root directory: `web`
- Build command: none
- Deploy command: `npx wrangler deploy`
- Production branch: `main`

so every merge to `main` deploys, or deploy by hand with
`npx wrangler deploy` from this folder.

Optional: set a Worker secret `MOQQY_RELAY_SUB_TOKEN` (a subscribe-only relay
token) and the demo's watch tab works for visitors without a token of their
own. Never set a publish token there: `/api/relay` hands the watch URL to
every visitor.
