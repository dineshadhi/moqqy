# moqqy.com

The project site and a live video demo, served by a Cloudflare Worker with
static assets. Everything here is plain JavaScript with no dependencies and no
build step.

| Path | What it is |
| --- | --- |
| `public/` | The site: the home page, `/demo/`, the 404 page, one stylesheet (`styles.css`) and small page scripts (`site.js`), plus the browser client |
| `public/js/moqqy/` | The browser MoQ client (draft-18 over WebTransport) and the WebCodecs video publisher and player |
| `worker/index.js` | The Worker: security headers, `www` redirect, `/api/relay` |
| `wrangler.jsonc` | Worker config, including the `moqqy.com` custom domains |
| `serve.js` | Runs the same Worker locally under Node, with `public/` as the assets |
| `test/` | Unit tests (`node --test`), including wire vectors shared with the Rust crate |
| `e2e/browser.mjs` | Headless Chrome or Firefox publishes a fake camera through a live relay and a second tab, in either browser, watches it |
| `e2e/chrome.mjs`, `e2e/firefox.mjs` | Drive Chrome over the DevTools protocol and Firefox over WebDriver BiDi, with no packages |
| `e2e/screenshots.mjs` | Full-page screenshots of every page at desktop and phone sizes, dark and light; CI keeps them as the `site-screenshots` artifact |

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
MOQQY_RELAY_PUB_SUB_TOKEN=… MOQQY_RELAY_SUB_TOKEN=… node e2e/browser.mjs chrome firefox  # publisher, watcher
node e2e/screenshots.mjs # PNGs in ./screenshots
```

`localhost` counts as a secure origin, so camera capture and WebTransport work
without a certificate.

The pages load only same-origin scripts and styles (the Worker's Content
Security Policy forbids inline ones, and a test checks that), use no web fonts,
and follow the visitor's light or dark setting and reduced-motion preference.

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

Optional: set a Worker secret `MOQQY_RELAY_SUB_TOKEN` (a subscribe-only relay
token) and the demo's watch tab works for visitors without a token of their
own. Never set a publish token there: `/api/relay` hands the watch URL to
every visitor.
