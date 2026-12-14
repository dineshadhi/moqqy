// End-to-end check of the browser demo against a live MoQ relay.
//
// Starts the site locally (through the real Worker), opens two tabs in a
// headless browser with a fake camera, publishes from one through the relay
// and watches from the other, then checks that the watcher decoded frames.
// Chrome is driven over the DevTools protocol and Firefox over WebDriver
// BiDi, both with Node's built-in WebSocket, so there is nothing to install.
//
//   MOQQY_RELAY_PUB_SUB_TOKEN=… MOQQY_RELAY_SUB_TOKEN=… node e2e/browser.mjs [publisher] [watcher] [mode]
//
// Each browser is chrome or firefox; the publisher defaults to chrome and
// the watcher to the publisher's browser. The mode is how the publisher gets
// on the relay:
//
//   open       (default) the way a visitor does: the site's Worker holds both
//              tokens, the publisher passes a Turnstile check (Cloudflare's
//              always-pass test keys), the site picks the name, and the
//              watcher opens a link with only that name in it
//   own-token  the publisher types the publish token and the watch link
//              carries the subscribe token in its hash
//
// Optional: CHROME or FIREFOX (path to the browser), MOQQY_RELAY_BASE (relay
// base URL). Tokens are never printed.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { serve } from "../serve.js";
import { startChrome, waitFor } from "./chrome.mjs";
import { startFirefox } from "./firefox.mjs";

const PUB_TOKEN = process.env.MOQQY_RELAY_PUB_SUB_TOKEN;
const SUB_TOKEN = process.env.MOQQY_RELAY_SUB_TOKEN;
const RELAY = process.env.MOQQY_RELAY_BASE || "https://draft-18.cloudflare.mediaoverquic.com";
const FRAMES_WANTED = 30;
const PUB_BROWSER = process.argv[2] || "chrome";
const WATCH_BROWSER = process.argv[3] || PUB_BROWSER;
const MODE = process.argv[4] || "open";
const START = { chrome: startChrome, firefox: startFirefox };
// Cloudflare's Turnstile test keys: the check always passes, on any host.
const TURNSTILE_TEST = { TURNSTILE_SITE_KEY: "1x00000000000000000000AA", TURNSTILE_SECRET_KEY: "1x0000000000000000000000000000000AA" };

if (MODE !== "open" && MODE !== "own-token") {
  console.error(`Unknown mode ${MODE}: use open or own-token.`);
  process.exit(2);
}

for (const b of [PUB_BROWSER, WATCH_BROWSER]) {
  if (!START[b]) {
    console.error(`Unknown browser ${b}: use chrome or firefox.`);
    process.exit(2);
  }
}

if (!PUB_TOKEN || !SUB_TOKEN) {
  console.log("Skipping the browser e2e: set MOQQY_RELAY_PUB_SUB_TOKEN and MOQQY_RELAY_SUB_TOKEN.");
  process.exit(0);
}

const site = await serve(
  0,
  MODE === "open"
    ? { MOQQY_RELAY_BASE: RELAY, MOQQY_RELAY_PUB_SUB_TOKEN: PUB_TOKEN, MOQQY_RELAY_SUB_TOKEN: SUB_TOKEN, ...TURNSTILE_TEST }
    : { MOQQY_RELAY_BASE: RELAY },
);
const browsers = {};
for (const b of new Set([PUB_BROWSER, WATCH_BROWSER])) browsers[b] = await START[b]();
const pages = [];
let name = `e2e-${Date.now().toString(36)}`;
let failed = false;

try {
  const publisher = await browsers[PUB_BROWSER].open(`${site.url}/demo/`);
  pages.push(publisher);
  await waitFor("the demo page", () => publisher.eval(() => !!window.moqqyDemo));
  console.log(`publisher in ${PUB_BROWSER}, watcher in ${WATCH_BROWSER}, ${MODE}`);
  console.log("publisher browser:", await publisher.eval(() => navigator.userAgent));
  const features = await publisher.eval(() => ({ webTransport: "WebTransport" in window, webCodecs: "VideoEncoder" in window }));
  console.log("features:", JSON.stringify(features));
  console.log("codecs:", JSON.stringify(await publisher.eval(() => window.moqqyDemo.codecSupport())));

  // Publisher: fill the form and share the fake camera.
  if (MODE === "open") {
    if (!(await publisher.eval(() => window.moqqyDemo.state().open))) throw new Error("the site did not offer open publishing");
    await publisher.eval(() => {
      document.getElementById("pub-quality").value = "480";
      document.getElementById("pub-camera").click();
    });
  } else {
    await publisher.eval(
      ({ relay, token, name }) => {
        const set = (id, v) => (document.getElementById(id).value = v);
        set("pub-relay", relay);
        set("pub-token", token);
        set("pub-view-token", "");
        set("pub-name", name);
        set("pub-quality", "480");
        document.getElementById("pub-camera").click();
      },
      { relay: RELAY, token: PUB_TOKEN, name },
    );
  }
  await waitFor(
    "the publisher to go live",
    async () => {
      const s = await publisher.eval(() => window.moqqyDemo.state());
      if (s.publishError) throw new Error(`publisher: ${s.publishStatus}`);
      return s.publishing && s.sent?.frames > 0 ? s : null;
    },
    30_000,
  );
  console.log("publisher: live, codec", await publisher.eval(() => window.moqqyDemo.state().sent.codec));

  let watchLink;
  if (MODE === "open") {
    // The site chose the name, and the share link carries nothing else.
    const live = await publisher.eval(() => ({
      name: window.moqqyDemo.state().name,
      link: document.getElementById("pub-link").value,
      status: document.getElementById("pub-status").textContent,
    }));
    if (!/^[a-z]+-[a-z]+-\d{5}$/.test(live.name ?? "")) throw new Error(`the site did not pick a name: ${live.name}`);
    name = live.name;
    watchLink = `${site.url}/demo/?watch=${name}`;
    if (live.link !== watchLink) throw new Error("the share link carries more than the broadcast name");
    if (!/stops after 5:00/.test(live.status)) throw new Error(`no time limit was shown: ${live.status}`);
    console.log("publisher: the site picked", name);
  } else {
    // The share link with the subscribe-only token in the hash.
    watchLink = `${site.url}/demo/?watch=${name}#${new URLSearchParams({ relay: RELAY, token: SUB_TOKEN })}`;
  }

  // Watcher: open the share link.
  const watcher = await browsers[WATCH_BROWSER].open(watchLink);
  pages.push(watcher);
  const watched = await waitFor(
    `${FRAMES_WANTED} decoded frames`,
    async () => {
      const s = await watcher.eval(() => window.moqqyDemo?.state() ?? {});
      if (s.watchError) throw new Error(`watcher: ${s.watchStatus}`);
      return s.shown?.frames >= FRAMES_WANTED ? s : null;
    },
    45_000,
  );
  console.log(
    `watcher: ${watched.shown.frames} frames, ${watched.shown.width}x${watched.shown.height}, ${watched.shown.codec}, delay ${watched.shown.delayMs} ms`,
  );
  if (!(await watcher.eval(() => location.hash === ""))) throw new Error("the token was left in the address bar");
  const viewers = await publisher.eval(() => window.moqqyDemo.state().viewers);
  console.log("publisher: subscribers via relay", viewers);

  // Stopping the publisher should end the broadcast for the watcher. This
  // depends on the relay passing PUBLISH_DONE on, so it is reported, not failed.
  await publisher.eval(() => document.getElementById("pub-stop").click());
  try {
    await waitFor("the watcher to see the end", async () => !(await watcher.eval(() => window.moqqyDemo.state().watching)), 15_000);
    console.log("watcher:", await watcher.eval(() => window.moqqyDemo.state().watchStatus));
  } catch {
    console.log("note: the watcher did not see the broadcast end within 15 s");
  }
  console.log("PASS");
} catch (e) {
  failed = true;
  console.error("FAIL:", e.message);
  for (const [i, p] of pages.entries()) {
    const state = await p.eval(() => window.moqqyDemo?.state()).catch(() => null);
    if (state) console.error(`  tab ${i} state: ${JSON.stringify(state)}`);
    for (const line of p.logs) console.error(`  tab ${i} ${line}`);
  }
} finally {
  for (const p of pages) p.close();
  for (const b of Object.values(browsers)) await b.stop();
  site.close();
}
process.exit(failed ? 1 : 0);
