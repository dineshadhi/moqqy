// End-to-end check of the browser demo against a live MoQ relay.
//
// Starts the site locally (through the real Worker), opens two tabs in
// headless Chrome with a fake camera, publishes from one through the relay and
// watches from the other, then checks that the watcher decoded frames. Chrome
// is driven over the DevTools protocol with Node's built-in WebSocket, so
// there is nothing to install.
//
//   MOQQY_RELAY_PUB_SUB_TOKEN=… MOQQY_RELAY_SUB_TOKEN=… node e2e/browser.mjs
//
// Optional: CHROME (path to the browser), MOQQY_RELAY_BASE (relay base URL).
// Tokens are never printed.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { spawn } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { serve } from "../serve.js";

const PUB_TOKEN = process.env.MOQQY_RELAY_PUB_SUB_TOKEN;
const SUB_TOKEN = process.env.MOQQY_RELAY_SUB_TOKEN;
const RELAY = process.env.MOQQY_RELAY_BASE || "https://draft-18.cloudflare.mediaoverquic.com";
const CHROME = process.env.CHROME || "google-chrome";
const FRAMES_WANTED = 30;

if (!PUB_TOKEN || !SUB_TOKEN) {
  console.log("Skipping the browser e2e: set MOQQY_RELAY_PUB_SUB_TOKEN and MOQQY_RELAY_SUB_TOKEN.");
  process.exit(0);
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function waitFor(what, fn, timeoutMs = 30_000) {
  const end = Date.now() + timeoutMs;
  let last;
  while (Date.now() < end) {
    last = await fn();
    if (last) return last;
    await sleep(250);
  }
  throw new Error(`timed out waiting for ${what}`);
}

/** One DevTools connection to a page. */
class Page {
  static async open(port, url) {
    const target = await (await fetch(`http://127.0.0.1:${port}/json/new?${encodeURIComponent(url)}`, { method: "PUT" })).json();
    const page = new Page(target.webSocketDebuggerUrl);
    await page.ready;
    await page.send("Runtime.enable");
    return page;
  }

  constructor(wsUrl) {
    this.ws = new WebSocket(wsUrl);
    this.nextId = 1;
    this.pending = new Map();
    this.logs = [];
    this.ready = new Promise((resolve, reject) => {
      this.ws.onopen = resolve;
      this.ws.onerror = reject;
    });
    this.ws.onmessage = (e) => {
      const m = JSON.parse(e.data);
      if (m.id && this.pending.has(m.id)) {
        const { resolve, reject } = this.pending.get(m.id);
        this.pending.delete(m.id);
        if (m.error) reject(new Error(m.error.message));
        else resolve(m.result);
      } else if (m.method === "Runtime.consoleAPICalled") {
        this.logs.push(`${m.params.type}: ${m.params.args.map((a) => a.value ?? a.description).join(" ")}`);
      } else if (m.method === "Runtime.exceptionThrown") {
        this.logs.push(`exception: ${m.params.exceptionDetails.exception?.description ?? m.params.exceptionDetails.text}`);
      }
    };
  }

  send(method, params = {}) {
    const id = this.nextId++;
    this.ws.send(JSON.stringify({ id, method, params }));
    return new Promise((resolve, reject) => this.pending.set(id, { resolve, reject }));
  }

  /** Runs `fn(arg)` in the page and returns its result. */
  async eval(fn, arg) {
    const r = await this.send("Runtime.evaluate", {
      expression: `(${fn})(${JSON.stringify(arg ?? null)})`,
      awaitPromise: true,
      returnByValue: true,
    });
    if (r.exceptionDetails) throw new Error(r.exceptionDetails.exception?.description ?? r.exceptionDetails.text);
    return r.result.value;
  }

  close() {
    this.ws.close();
  }
}

async function startChrome() {
  const profile = await mkdtemp(join(tmpdir(), "moqqy-chrome-"));
  const chrome = spawn(
    CHROME,
    [
      "--headless=new",
      "--remote-debugging-port=0",
      `--user-data-dir=${profile}`,
      "--no-first-run",
      "--no-default-browser-check",
      "--use-fake-device-for-media-stream",
      "--use-fake-ui-for-media-stream",
      "--autoplay-policy=no-user-gesture-required",
      "about:blank",
    ],
    { stdio: "ignore" },
  );
  const port = await waitFor("Chrome to start", async () => {
    const text = await readFile(join(profile, "DevToolsActivePort"), "utf8").catch(() => "");
    return Number(text.split("\n")[0]) || null;
  });
  return {
    port,
    async stop() {
      chrome.kill();
      await sleep(500);
      await rm(profile, { recursive: true, force: true });
    },
  };
}

const site = await serve(0, { MOQQY_RELAY_BASE: RELAY });
const chrome = await startChrome();
const pages = [];
const name = `e2e-${Date.now().toString(36)}`;
let failed = false;

try {
  const publisher = await Page.open(chrome.port, `${site.url}/demo/`);
  pages.push(publisher);
  await waitFor("the demo page", () => publisher.eval(() => !!window.moqqyDemo));
  console.log("browser:", await publisher.eval(() => navigator.userAgent));
  const features = await publisher.eval(() => ({ webTransport: "WebTransport" in window, webCodecs: "VideoEncoder" in window }));
  console.log("features:", JSON.stringify(features));

  // Publisher: fill the form and share the fake camera.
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

  // Watcher: open the share link with the subscribe-only token in the hash.
  const watcher = await Page.open(chrome.port, `${site.url}/demo/?watch=${name}#${new URLSearchParams({ relay: RELAY, token: SUB_TOKEN })}`);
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
    for (const line of p.logs) console.error(`  tab ${i} ${line}`);
  }
} finally {
  for (const p of pages) p.close();
  await chrome.stop();
  site.close();
}
process.exit(failed ? 1 : 0);
