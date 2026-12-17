// Headless Firefox over WebDriver BiDi, with Node's built-in WebSocket, so
// the browser checks need nothing installed but Firefox. Pages offer the
// same eval/logs/close as the Chrome helper in chrome.mjs.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { spawn } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { sleep, waitFor } from "./chrome.mjs";

export const FIREFOX = process.env.FIREFOX || "firefox";

// A fake camera with no permission prompt, and media that may autoplay.
const PREFS = {
  "media.navigator.streams.fake": true,
  "media.navigator.permission.disabled": true,
  "media.autoplay.default": 0,
  "media.autoplay.blocking_policy": 0,
  "browser.shell.checkDefaultBrowser": false,
  "datareporting.policy.dataSubmissionEnabled": false,
  "toolkit.telemetry.reportingpolicy.firstRun": false,
};

/** One WebDriver BiDi session. */
class Bidi {
  constructor(url) {
    this.ws = new WebSocket(url);
    this.nextId = 1;
    this.pending = new Map();
    this.listeners = new Set();
    this.ready = new Promise((resolve, reject) => {
      this.ws.onopen = resolve;
      this.ws.onerror = () => reject(new Error("could not reach Firefox's WebDriver BiDi server"));
    });
    this.ws.onmessage = (e) => {
      const m = JSON.parse(e.data);
      if (m.type === "event") {
        for (const l of this.listeners) l(m);
      } else if (this.pending.has(m.id)) {
        const { resolve, reject } = this.pending.get(m.id);
        this.pending.delete(m.id);
        if (m.type === "error") reject(new Error(`${m.error}: ${m.message}`));
        else resolve(m.result);
      }
    };
  }

  send(method, params = {}) {
    const id = this.nextId++;
    this.ws.send(JSON.stringify({ id, method, params }));
    return new Promise((resolve, reject) => this.pending.set(id, { resolve, reject }));
  }
}

/** One Firefox tab. */
class FirefoxPage {
  constructor(bidi, context) {
    this.bidi = bidi;
    this.context = context;
    this.logs = [];
  }

  /** Runs `fn(arg)` in the page and returns its JSON-able result. */
  async eval(fn, arg) {
    const r = await this.bidi.send("script.evaluate", {
      expression: `(async () => JSON.stringify(await (${fn})(${JSON.stringify(arg ?? null)})))()`,
      target: { context: this.context },
      awaitPromise: true,
    });
    if (r.type === "exception") throw new Error(r.exceptionDetails.text);
    return r.result.type === "string" ? JSON.parse(r.result.value) : undefined;
  }

  close() {
    this.bidi.send("browsingContext.close", { context: this.context }).catch(() => {});
  }
}

export async function startFirefox() {
  const profile = await mkdtemp(join(tmpdir(), "moqqy-firefox-"));
  await writeFile(
    join(profile, "user.js"),
    Object.entries(PREFS)
      .map(([k, v]) => `user_pref(${JSON.stringify(k)}, ${JSON.stringify(v)});\n`)
      .join(""),
  );
  const firefox = spawn(FIREFOX, ["--headless", "--no-remote", "--profile", profile, "--remote-debugging-port=0"], {
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  firefox.stdout.on("data", (d) => (output += d));
  firefox.stderr.on("data", (d) => (output += d));
  const url = await waitFor("Firefox to start", async () => output.match(/WebDriver BiDi listening on (ws:\/\/\S+)/)?.[1], 60_000);

  const bidi = new Bidi(`${url}/session`);
  await bidi.ready;
  await bidi.send("session.new", { capabilities: {} });
  await bidi.send("session.subscribe", { events: ["log.entryAdded"] });
  const pages = new Map(); // context -> FirefoxPage
  bidi.listeners.add((m) => {
    if (m.method !== "log.entryAdded") return;
    const p = pages.get(m.params.source?.context);
    if (p) p.logs.push(`${m.params.type === "javascript" ? "exception" : m.params.level}: ${m.params.text}`);
  });

  return {
    async open(pageUrl) {
      const { context } = await bidi.send("browsingContext.create", { type: "tab" });
      const page = new FirefoxPage(bidi, context);
      pages.set(context, page);
      await bidi.send("browsingContext.navigate", { context, url: pageUrl, wait: "complete" });
      return page;
    },
    async stop() {
      await bidi.send("session.end").catch(() => {});
      firefox.kill();
      await sleep(500);
      await rm(profile, { recursive: true, force: true });
    },
  };
}
