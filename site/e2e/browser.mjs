// End-to-end check of the browser demo against a live MoQ relay.
//
// Starts the site locally (through the real Worker), opens two tabs in a
// headless browser with a fake camera and microphone, publishes from one
// through the relay and watches from the other, then checks that the
// watcher decoded pictures and played sound.
// Chrome is driven over the DevTools protocol and Firefox over WebDriver
// BiDi, both with Node's built-in WebSocket, so there is nothing to install.
//
//   MOQQY_RELAY_PUB_SUB_TOKEN=… MOQQY_RELAY_SUB_TOKEN=… node e2e/browser.mjs [publisher] [watcher]
//
// Each browser is chrome or firefox; the publisher defaults to chrome and
// the watcher to the publisher's browser. Both get on the relay the way a
// visitor does: the site's Worker holds both tokens, the publisher passes a
// Turnstile check (Cloudflare's always-pass test keys) and the site picks the
// name. The page must offer no place to enter a token, and the watcher's link
// carries an old-style relay and token after the #, which the page must
// ignore and clear.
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
const SOUNDS_WANTED = 50; // Opus packets, about a second
const PUB_BROWSER = process.argv[2] || "chrome";
const WATCH_BROWSER = process.argv[3] || PUB_BROWSER;
const START = { chrome: startChrome, firefox: startFirefox };
// Cloudflare's Turnstile test keys: the check always passes, on any host.
const TURNSTILE_TEST = { TURNSTILE_SITE_KEY: "1x00000000000000000000AA", TURNSTILE_SECRET_KEY: "1x0000000000000000000000000000000AA" };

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

const site = await serve(0, {
  DEMO_TEST_FIXTURE: true,
  MOQQY_RELAY_BASE: RELAY,
  MOQQY_RELAY_PUB_SUB_TOKEN: PUB_TOKEN,
  MOQQY_RELAY_SUB_TOKEN: SUB_TOKEN,
  ...TURNSTILE_TEST,
});
const browsers = {};
for (const b of new Set([PUB_BROWSER, WATCH_BROWSER])) browsers[b] = await START[b]();
const pages = [];
let name;
let failed = false;

try {
  const publisher = await browsers[PUB_BROWSER].open(`${site.url}/demo/`);
  pages.push(publisher);
  await waitFor("the demo page", () => publisher.eval(() => !!window.moqqyDemo));
  console.log(`publisher in ${PUB_BROWSER}, watcher in ${WATCH_BROWSER}`);
  console.log("publisher browser:", await publisher.eval(() => navigator.userAgent));
  const features = await publisher.eval(() => ({ webTransport: "WebTransport" in window, webCodecs: "VideoEncoder" in window }));
  console.log("features:", JSON.stringify(features));
  console.log("codecs:", JSON.stringify(await publisher.eval(() => window.moqqyDemo.codecSupport())));

  // The page offers no way to bring a token or a relay of one's own.
  const fields = await publisher.eval(() =>
    [...document.querySelectorAll("input, textarea")]
      .filter((el) => /token|relay/i.test(`${el.id} ${el.name} ${el.placeholder} ${el.labels?.[0]?.textContent ?? ""}`))
      .map((el) => el.id || el.name),
  );
  if (fields.length) throw new Error(`the page has token or relay fields: ${fields.join(", ")}`);

  // Publisher: share the fake camera and microphone.
  if (!(await publisher.eval(() => window.moqqyDemo.state().open))) throw new Error("the site did not offer publishing");
  if (!(await publisher.eval(() => document.getElementById("pub-mic").checked))) throw new Error("the microphone is not on by default");
  if (await publisher.eval(() => document.querySelector('#pub-quality option[value="1080"]').disabled)) {
    throw new Error("1080p is not offered");
  }
  await publisher.eval(() => {
    document.getElementById("pub-quality").value = "480";
    document.getElementById("pub-camera").click();
  });
  await waitFor(
    "the publisher to go live",
    async () => {
      const s = await publisher.eval(() => window.moqqyDemo.state());
      if (s.publishError) throw new Error(`publisher: ${s.publishStatus}`);
      return s.publishing && s.sent?.frames > 0 && s.sentAudio?.frames > 0 ? s : null;
    },
    30_000,
  ).catch(async (e) => {
    const s = await publisher.eval(() => window.moqqyDemo.state());
    if (s.publishing && !s.sentAudio) throw new Error(`the publisher sent no sound: ${s.publishStatus}`);
    throw e;
  });
  const sent = await publisher.eval(() => window.moqqyDemo.state());
  console.log(`publisher: live, ${sent.sent.codec} video, ${sent.sentAudio.codec} audio at ${sent.sentAudio.sampleRate} Hz`);

  // The site chose the name, and the share link carries nothing else.
  const live = await publisher.eval(() => ({
    name: window.moqqyDemo.state().name,
    link: document.getElementById("pub-link").value,
    status: document.getElementById("pub-status").textContent,
  }));
  if (!/^[a-z]+-[a-z]+-\d{5}$/.test(live.name ?? "")) throw new Error(`the site did not pick a name: ${live.name}`);
  name = live.name;
  const shareLink = `${site.url}/demo/?watch=${name}`;
  if (live.link !== shareLink) throw new Error("the share link carries more than the broadcast name");
  if (!/stops after 15 minutes/.test(live.status)) throw new Error(`no time limit was shown: ${live.status}`);
  console.log("publisher: the site picked", name);

  // Watcher: open the share link with an old-style relay and token after the
  // #. Both point nowhere, so playing at all shows that the page ignored them.
  const watchLink = `${shareLink}#${new URLSearchParams({ relay: "https://relay.invalid", token: "not-a-token" })}`;
  const watcher = await browsers[WATCH_BROWSER].open(watchLink);
  pages.push(watcher);
  const watched = await waitFor(
    `${FRAMES_WANTED} decoded frames and ${SOUNDS_WANTED} played sounds`,
    async () => {
      const s = await watcher.eval(() => window.moqqyDemo?.state() ?? {});
      if (s.watchError) throw new Error(`watcher: ${s.watchStatus}`);
      if (s.soundNote) throw new Error(`watcher: no sound:${s.soundNote}`);
      return s.shown?.frames >= FRAMES_WANTED && s.heard?.played >= SOUNDS_WANTED ? s : null;
    },
    45_000,
  );
  console.log(
    `watcher: ${watched.shown.frames} frames, ${watched.shown.width}x${watched.shown.height}, ${watched.shown.codec}, delay ${watched.shown.delayMs} ms`,
  );
  const heard = watched.heard;
  console.log(
    `watcher: ${heard.played} sounds played of ${heard.decoded} decoded, ${heard.late} late, peak ${heard.peak.toFixed(3)}, both played ${watched.playoutMs} ms after capture`,
  );
  // The fake microphones make a tone, so the decoded sound must not be silence.
  if (!(heard.peak > 0.001)) throw new Error(`the sound was silent (peak ${heard.peak})`);
  if (!(await watcher.eval(() => location.hash === ""))) throw new Error("the old relay and token were left in the address bar");
  if (await watcher.eval(() => document.fullscreenEnabled && document.getElementById("stage-full").hidden)) {
    throw new Error("the full screen button is not shown while watching");
  }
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
