// Moqqy Meet in headless Chrome: two people in one meeting.
//
// Runs the site's Worker and the real MeetRoom Durable Object locally with
// `wrangler dev` (e2e/wrangler.meet.jsonc), then:
//
//   1. Ada starts a meeting from /meet/ (the pre-join screen in create mode,
//      with Turnstile's always-pass test key) and lands in the call.
//   2. Bob opens the meeting's link, sees who is there, picks his name and
//      joins, on a phone-sized screen.
//   3. Both see each other; chat goes both ways; "joined" lines show in the
//      chat; turning Ada's camera off and her microphone off shows on Bob's side.
//   4. With a relay token (MOQQY_RELAY_PUB_SUB_TOKEN), media over MoQ too:
//      each decodes the other's video and plays their audio, under
//      moqqy/meet/<code>/<person> with tracks audio and video; Ada's camera
//      off and on again is a new run that Bob picks up.
//   5. Bob leaves; Ada's grid drops him at once and the chat says he left.
//
// Screenshots of each step go to the directory given (default
// ./meet-screenshots).
//
//   node e2e/meet.mjs [screenshot directory]
//
// Optional: CHROME (browser path), WRANGLER (command to run wrangler,
// default "npx -y wrangler@4"), MOQQY_RELAY_PUB_SUB_TOKEN.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { spawn } from "node:child_process";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { sleep, startChrome, waitFor } from "./chrome.mjs";
import { copyLibrary } from "../scripts/copy-web.mjs";

const HERE = dirname(fileURLToPath(import.meta.url));
const OUT = resolve(process.argv[2] || "meet-screenshots");
const PORT = 8000 + Math.floor(Math.random() * 900);
const BASE = `http://127.0.0.1:${PORT}`;
const TOKEN = (process.env.MOQQY_RELAY_PUB_SUB_TOKEN ?? "").trim();
const MEDIA = !!TOKEN;

const DESKTOP = { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false };
const PHONE = { width: 390, height: 844, deviceScaleFactor: 2, mobile: true };

function log(...args) {
  console.log(`[meet ${new Date().toISOString().slice(11, 19)}]`, ...args);
}

await mkdir(OUT, { recursive: true });

// --- The Worker, locally ------------------------------------------------

// The pages load the browser library from /js/moqqy/; put it there from
// web/src, as a deploy does.
await copyLibrary();

const [cmd, ...cmdArgs] = (process.env.WRANGLER || "npx -y wrangler@4").split(" ");
// The token goes in through a file that only this run can read, as a secret,
// so wrangler shows it as hidden and it is never on a command line.
const secrets = await mkdtemp(join(tmpdir(), "moqqy-meet-"));
const envFile = join(secrets, "secrets.env");
await writeFile(envFile, TOKEN ? `MOQQY_RELAY_PUB_SUB_TOKEN=${TOKEN}\n` : "", { mode: 0o600 });
const wrangler = spawn(cmd, [...cmdArgs, "dev", "-c", join(HERE, "wrangler.meet.jsonc"), "--port", String(PORT), "--ip", "127.0.0.1", "--env-file", envFile], {
  cwd: resolve(HERE, ".."),
  stdio: ["ignore", "pipe", "pipe"],
  env: { ...process.env, WRANGLER_SEND_METRICS: "false", CI: "1" },
});
let wranglerLog = "";
const keep = (d) => (wranglerLog = (wranglerLog + d).slice(-20_000));
wrangler.stdout.on("data", keep);
wrangler.stderr.on("data", keep);

const chrome = await startChrome(["--hide-scrollbars"]);
let failed = false;

async function screenshot(page, name) {
  const shot = await page.send("Page.captureScreenshot", { format: "png" });
  await writeFile(join(OUT, `${name}.png`), Buffer.from(shot.data, "base64"));
}

async function openPage(url, size) {
  const page = await chrome.open("about:blank");
  await page.send("Page.enable");
  await page.send("Emulation.setDeviceMetricsOverride", size);
  await page.send("Page.navigate", { url });
  await waitFor(`${url} to load`, () => page.eval(() => document.readyState === "complete" && !!window.moqqyMeet).catch(() => false));
  return page;
}

const state = (page) => page.eval(() => window.moqqyMeet.state());
const click = (page, id) => page.eval((id) => document.getElementById(id).click(), id);
const type = (page, id, value) =>
  page.eval(
    ([id, value]) => {
      const input = document.getElementById(id);
      input.value = value;
      input.dispatchEvent(new Event("input", { bubbles: true }));
    },
    [id, value],
  );

try {
  await waitFor(
    "wrangler dev",
    async () => {
      const r = await fetch(`${BASE}/api/meet/config`).catch(() => null);
      return r?.ok;
    },
    120_000,
  );
  log(`Worker up; media over MoQ ${MEDIA ? "on" : "off (no relay token)"}`);

  // 1. Ada starts a meeting.
  const ada = await openPage(`${BASE}/meet/`, DESKTOP);
  await screenshot(ada, "1-home-desktop");
  await click(ada, "home-new");
  await waitFor("Ada's preview", async () => (await state(ada)).view === "setup");
  await type(ada, "setup-name", "Ada Lovelace");
  await sleep(1500); // the camera preview starts
  await screenshot(ada, "2-setup-create-desktop");
  await click(ada, "setup-go");
  const adaIn = await waitFor("Ada in the call", async () => {
    const s = await state(ada);
    return s.view === "call" && s.connected ? s : null;
  }, 60_000);
  const code = adaIn.code;
  log(`meeting ${code} created; Ada is ${adaIn.self.id}`);
  if (!/^[a-hjkmnp-z]{3}-[a-hjkmnp-z]{3}-[a-hjkmnp-z]{3}$/.test(code)) throw new Error(`odd code ${code}`);
  if (!(await ada.eval(() => location.pathname))?.endsWith(code)) throw new Error("the address bar does not show the meeting");
  if (await ada.eval(() => document.getElementById("ready").hidden)) throw new Error("no 'meeting is ready' card after creating");
  // Alone: her own video sits in the corner and the main view waits for others.
  {
    const l = (await state(ada)).layout;
    if (!l.empty || l.main.length || l.corner.join() !== "self") throw new Error(`Ada alone: ${JSON.stringify(l)}`);
  }

  // 2. Bob opens the link on a phone.
  const bob = await openPage(`${BASE}/meet/${code}`, PHONE);
  await waitFor("Bob's preview", async () => (await state(bob)).view === "setup");
  await waitFor("Bob sees Ada is there", () => bob.eval(() => /Ada Lovelace/.test(document.getElementById("setup-who").textContent)));
  await type(bob, "setup-name", "Bob");
  await sleep(1000);
  await screenshot(bob, "3-setup-join-phone");
  await click(bob, "setup-go");
  await waitFor("Bob in the call", async () => (await state(bob)).connected);

  // 3. Presence, chat, toggles.
  await waitFor("each sees the other", async () => {
    const [a, b] = [await state(ada), await state(bob)];
    return a.peers.some((p) => p.name === "Bob") && b.peers.some((p) => p.name === "Ada Lovelace");
  });
  // Each sees the other large in the main view and themselves in the corner.
  for (const [page, who] of [[ada, "Ada"], [bob, "Bob"]]) {
    const l = await waitFor(`${who}'s layout`, async () => {
      const s = await state(page);
      return s.layout.main.length === 1 && s.layout.tileWidth ? s.layout : null;
    });
    if (l.empty || l.corner.join() !== "self" || l.main.includes("self")) throw new Error(`${who}'s layout: ${JSON.stringify(l)}`);
    // The main view takes most of the window, not a strip of it.
    if (l.stage.h < l.window.h * 0.6 || l.stage.w < l.window.w * 0.85) throw new Error(`${who}'s main view is small: ${l.stage.w}x${l.stage.h} in a ${l.window.w}x${l.window.h} window`);
    const [w, h] = [parseFloat(l.tileWidth), parseFloat(l.tileHeight)];
    if (!(w >= l.stage.w * 0.95 || h >= l.stage.h * 0.95)) throw new Error(`${who}'s view of the other is small: ${w}x${h} in ${l.stage.w}x${l.stage.h}`);
    log(`${who} sees the other at ${w}x${h} in ${l.stage.w}x${l.stage.h}, own video in the corner`);
  }
  await waitFor("join lines in the chat", async () => {
    const lines = (await state(ada)).chat.filter((m) => m.kind === "join").map((m) => m.name);
    return lines.includes("Ada Lovelace") && lines.includes("Bob");
  });
  await click(bob, "ctl-chat");
  await type(bob, "chat-input", "Hi Ada! https://moqqy.com");
  await bob.eval(() => document.getElementById("chat-form").requestSubmit());
  await waitFor("Ada gets Bob's message", async () => (await state(ada)).chat.some((m) => m.kind === "text" && m.text === "Hi Ada! https://moqqy.com"));
  if (!(await ada.eval(() => !document.getElementById("chat-badge").hidden))) throw new Error("no unread badge for a closed chat");
  await click(ada, "ctl-chat");
  await type(ada, "chat-input", "Hello Bob");
  await ada.eval(() => document.getElementById("chat-form").requestSubmit());
  await waitFor("Bob gets Ada's reply", async () => (await state(bob)).chat.some((m) => m.text === "Hello Bob"));
  const link = await bob.eval(() => document.querySelector("#chat-list a")?.getAttribute("rel"));
  if (!/noopener/.test(link ?? "")) throw new Error("chat links must open safely");

  if (MEDIA) {
    // 4. Media over MoQ, both ways.
    await waitFor(
      "video and audio both ways",
      async () => {
        const [a, b] = [await state(ada), await state(bob)];
        const pa = b.peers.find((p) => p.name === "Ada Lovelace");
        const pb = a.peers.find((p) => p.name === "Bob");
        log(
          `Bob←Ada video ${pa?.video?.frames ?? "-"} audio ${pa?.audio?.played ?? "-"}; Ada←Bob video ${pb?.video?.frames ?? "-"} audio ${pb?.audio?.played ?? "-"}`,
        );
        return pa?.video?.frames > 10 && pa?.audio?.played > 5 && pb?.video?.frames > 10 && pb?.audio?.played > 5;
      },
      90_000,
    );
    const a = await state(ada);
    if (!a.namespace?.startsWith(`moqqy/meet/${code}/`)) throw new Error(`Ada publishes under ${a.namespace}`);
    if (!a.sending.audio || !a.sending.video) throw new Error("Ada should send audio and video tracks");
    log(`Ada publishes ${a.namespace} with tracks ${Object.keys(a.sending).join(", ")}`);
    await screenshot(ada, "4-call-desktop");
    await screenshot(bob, "5-call-phone");
  } else {
    await sleep(800);
    await screenshot(ada, "4-call-desktop-no-media");
    await screenshot(bob, "5-call-phone-no-media");
  }

  // Ada's camera off: Bob sees it, and with media her video stops.
  const firstRun = (await state(ada)).self.media?.video;
  await click(ada, "ctl-cam");
  await waitFor("Bob sees Ada's camera off", async () => (await state(bob)).peers.find((p) => p.name === "Ada Lovelace")?.cam === false);
  if (MEDIA) {
    await waitFor("Bob stops Ada's video", async () => !(await state(bob)).peers.find((p) => p.name === "Ada Lovelace")?.video);
  }
  await click(ada, "ctl-mic");
  await waitFor("Bob sees Ada muted", async () => (await state(bob)).peers.find((p) => p.name === "Ada Lovelace")?.mic === false);
  await screenshot(bob, "6-ada-camera-off-phone");

  // And on again: a new run of the same "video" track.
  await click(ada, "ctl-cam");
  await click(ada, "ctl-mic");
  await waitFor("Bob sees Ada's camera on", async () => (await state(bob)).peers.find((p) => p.name === "Ada Lovelace")?.cam === true);
  if (MEDIA) {
    const run = await waitFor("a new video run", async () => {
      const r = (await state(ada)).self.media?.video;
      return r && r !== firstRun ? r : null;
    });
    log(`camera back on as run ${run} (was ${firstRun})`);
    await waitFor("Bob decodes Ada's camera again", async () => (await state(bob)).peers.find((p) => p.name === "Ada Lovelace")?.video?.frames > 5, 60_000);
  }

  // Raise a hand.
  await click(bob, "ctl-hand");
  await waitFor("Ada sees Bob's hand", async () => (await state(ada)).peers.find((p) => p.name === "Bob")?.hand === true);

  // 5. Bob leaves.
  await click(bob, "ctl-leave");
  await waitFor("Bob's end screen", async () => (await state(bob)).view === "end");
  await screenshot(bob, "7-left-phone");
  await waitFor("Ada's grid drops Bob", async () => (await state(ada)).peers.length === 0);
  await waitFor("'Bob left' in the chat", async () => (await state(ada)).chat.some((m) => m.kind === "leave" && m.name === "Bob"), 45_000);
  await screenshot(ada, "8-chat-after-leave-desktop");

  // A code that was never made.
  const nobody = await openPage(`${BASE}/meet/abc-def-ghj`, DESKTOP);
  await waitFor("not found", async () => (await state(nobody)).view === "end");
  // A typed code with capitals goes to the real one.
  const typed = await fetch(`${BASE}/meet/${code.replaceAll("-", "").toUpperCase()}`, { redirect: "manual" });
  if (typed.status !== 301) throw new Error(`typed code gave ${typed.status}`);

  for (const [name, page] of [["Ada", ada], ["Bob", bob]]) {
    const errors = page.logs.filter((l) => /^(error|exception)/.test(l) && !/turnstile|challenges\.cloudflare/i.test(l));
    if (errors.length) {
      log(`${name}'s console:\n  ${errors.join("\n  ")}`);
      throw new Error(`${name}'s page logged errors`);
    }
  }
  log("ok");
} catch (e) {
  failed = true;
  console.error(e);
  console.error("--- wrangler ---\n" + wranglerLog.split("\n").filter((l) => !l.includes(TOKEN || "\u0000")).slice(-60).join("\n"));
} finally {
  await chrome.stop();
  wrangler.kill();
  await rm(secrets, { recursive: true, force: true });
}
process.exit(failed ? 1 : 0);
