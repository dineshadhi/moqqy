// The moqqy.com live video demo: publish a camera or screen, or watch one,
// through a MoQ draft-18 relay.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { CODECS, codecName, MoqSession, VideoPublisher, VideoPlayer, MoqError } from "/js/moqqy/index.js";

const $ = (id) => document.getElementById(id);
const NAMESPACE_PREFIX = "moqqy/demo";
const QUALITY = {
  480: { maxWidth: 854, maxHeight: 480, bitrate: 800_000 },
  720: { maxWidth: 1280, maxHeight: 720, bitrate: 1_500_000 },
  1080: { maxWidth: 1920, maxHeight: 1080, bitrate: 3_000_000 },
};

const store = {
  get: (k) => localStorage.getItem(`moqqy.${k}`) ?? "",
  set: (k, v) => localStorage.setItem(`moqqy.${k}`, v),
};

let relayDefault = "https://draft-18.cloudflare.mediaoverquic.com";
let siteWatchUrl = null;

function randomName() {
  const words = ["amber", "brisk", "cobalt", "dune", "ember", "fjord", "gale", "harbor", "iris", "juniper", "kelp", "lumen"];
  const pick = () => words[Math.floor(Math.random() * words.length)];
  return `${pick()}-${pick()}-${Math.floor(Math.random() * 900 + 100)}`;
}

function relayUrl(base, token) {
  const b = base.trim().replace(/\/+$/, "");
  const t = token.trim();
  return t ? `${b}/${encodeURIComponent(t)}` : b;
}

function setStatus(el, text, error = false, live = false) {
  el.textContent = text;
  el.classList.toggle("error", error);
  el.classList.toggle("live", live && !error);
}

function describe(e) {
  if (e instanceof MoqError) {
    if (e.code === 0x1) return `The relay refused this: ${e.reason || "unauthorized"}. Check the token.`;
    if (e.code === 0x10) return "Nothing is being published under that name yet.";
    return `The relay said: ${e.message}`;
  }
  return e?.message ?? String(e);
}

function showStats(items) {
  $("stats").replaceChildren(
    ...items.map(([label, value]) => {
      const d = document.createElement("div");
      d.className = "stat";
      const s = document.createElement("small");
      s.textContent = label;
      const b = document.createElement("b");
      b.textContent = value;
      d.append(s, b);
      return d;
    }),
  );
}

function checkSupport() {
  const missing = [];
  if (!("WebTransport" in window)) missing.push("WebTransport");
  if (!("VideoEncoder" in window)) missing.push("WebCodecs");
  if (missing.length) {
    const el = $("support");
    el.hidden = false;
    el.textContent = `This browser lacks ${missing.join(" and ")}, so the demo cannot run here. Try a recent Chrome, Edge or Firefox.`;
  }
}

// ---------------------------------------------------------------------
// Tabs
// ---------------------------------------------------------------------

const TABS = ["publish", "watch"];

function selectTab(name) {
  for (const t of TABS) {
    const tab = $(`tab-${t}`);
    tab.setAttribute("aria-selected", String(t === name));
    tab.tabIndex = t === name ? 0 : -1;
    $(`panel-${t}`).hidden = t !== name;
  }
}
for (const t of TABS) {
  $(`tab-${t}`).onclick = () => selectTab(t);
  $(`tab-${t}`).onkeydown = (e) => {
    if (e.key !== "ArrowLeft" && e.key !== "ArrowRight") return;
    e.preventDefault();
    const other = TABS[1 - TABS.indexOf(t)];
    selectTab(other);
    $(`tab-${other}`).focus();
  };
}

// ---------------------------------------------------------------------
// Publish
// ---------------------------------------------------------------------

let pub = null; // { session, publisher, announcement, stream, timer }

async function startPublishing(kind) {
  const status = $("pub-status");
  const token = $("pub-token").value.trim();
  if (!token) return setStatus(status, "Paste a publish token first.", true);
  const name = $("pub-name").value.trim() || randomName();
  $("pub-name").value = name;
  store.set("relay", $("pub-relay").value.trim());
  store.set("pubToken", token);
  store.set("viewToken", $("pub-view-token").value.trim());

  $("pub-camera").disabled = $("pub-screen").disabled = true;
  try {
    setStatus(status, kind === "screen" ? "Choose a screen or window…" : "Asking for the camera…");
    const quality = QUALITY[$("pub-quality").value];
    const stream =
      kind === "screen"
        ? await navigator.mediaDevices.getDisplayMedia({ video: { frameRate: 30 }, audio: false })
        : await navigator.mediaDevices.getUserMedia({
            video: { width: { ideal: quality.maxWidth }, height: { ideal: quality.maxHeight }, frameRate: { ideal: 30 } },
            audio: false,
          });
    const preview = $("preview");
    preview.srcObject = stream;
    preview.hidden = false;
    $("screen").hidden = true;
    $("placeholder").hidden = true;
    preview.play();

    setStatus(status, "Connecting to the relay…");
    const session = await MoqSession.connect(relayUrl($("pub-relay").value, token), { implementation: "moqqy-web-demo/0.1" });
    const namespace = `${NAMESPACE_PREFIX}/${name}`;
    const publisher = new VideoPublisher(session, namespace, { ...quality, fps: 30 });
    const announcement = await session.publishNamespace(namespace);
    const [track] = stream.getVideoTracks();
    publisher.onerror = (e) => {
      if (pub?.publisher !== publisher) return;
      setStatus(status, e.message, true);
      stopPublishing(false);
    };
    await publisher.start(track);
    track.onended = () => stopPublishing();
    pub = { session, publisher, announcement, stream };
    // Say so if the camera gives the encoder nothing to send.
    pub.check = setTimeout(() => {
      if (pub?.publisher === publisher && publisher.stats.frames === 0) {
        setStatus(status, "No video has been sent yet: the browser has not passed on any frames from the camera.", true);
      }
    }, 8000);

    session.closed.then((reason) => {
      if (pub?.session === session) {
        setStatus(status, `The relay closed the session: ${reason}`, true);
        stopPublishing();
      }
    });

    const link = new URL("/demo/", location.href);
    link.searchParams.set("watch", name);
    const viewToken = $("pub-view-token").value.trim();
    const hash = new URLSearchParams();
    if ($("pub-relay").value.trim() !== relayDefault) hash.set("relay", $("pub-relay").value.trim());
    if (viewToken) hash.set("token", viewToken);
    link.hash = hash.toString();
    $("pub-link").value = link.toString();
    $("pub-share").hidden = false;
    $("pub-stop").disabled = false;
    setStatus(
      status,
      `Live as "${name}".${viewToken || siteWatchUrl ? " Share the link below." : " Viewers need a subscribe token for this relay."}`,
      false,
      true,
    );

    pub.timer = setInterval(() => {
      const s = publisher.stats;
      showStats([
        ["Codec", s.codec ? codecName(s.codec) : "…"],
        ["Size", `${s.width}×${s.height}`],
        ["Frames sent", s.frames],
        ["Sent", `${(s.bytes / 1e6).toFixed(1)} MB`],
        ["Viewers via relay", publisher.track.subscriberCount],
        ["Groups", s.groups],
      ]);
    }, 500);
  } catch (e) {
    setStatus(status, describe(e), true);
    await stopPublishing(false);
  }
}

async function stopPublishing(clearStatus = true) {
  const p = pub;
  pub = null;
  if (p) {
    clearInterval(p.timer);
    clearTimeout(p.check);
    await p.publisher.stop().catch(() => {});
    await p.announcement.done().catch(() => {});
    p.session.close(0, "publisher stopped");
    for (const t of p.stream.getTracks()) t.stop();
  }
  $("preview").srcObject = null;
  $("preview").hidden = true;
  $("placeholder").hidden = false;
  $("pub-camera").disabled = $("pub-screen").disabled = false;
  $("pub-stop").disabled = true;
  if (clearStatus) setStatus($("pub-status"), "Stopped.");
}

$("pub-camera").onclick = () => startPublishing("camera");
$("pub-screen").onclick = () => startPublishing("screen");
$("pub-stop").onclick = () => stopPublishing();
$("pub-copy").onclick = async () => {
  await navigator.clipboard.writeText($("pub-link").value);
  $("pub-copy").textContent = "Copied";
  setTimeout(() => ($("pub-copy").textContent = "Copy link"), 1500);
};

// ---------------------------------------------------------------------
// Watch
// ---------------------------------------------------------------------

let watch = null; // { session, player, timer }

async function startWatching() {
  const status = $("watch-status");
  const name = $("watch-name").value.trim();
  if (!name) return setStatus(status, "Enter the broadcast name to watch.", true);
  const token = $("watch-token").value.trim();
  const url = token ? relayUrl($("watch-relay").value, token) : siteWatchUrl;
  if (!url) return setStatus(status, "Paste a subscribe token for this relay.", true);
  if (token) store.set("watchToken", token);

  $("watch-start").disabled = true;
  try {
    setStatus(status, "Connecting to the relay…");
    const session = await MoqSession.connect(url, { implementation: "moqqy-web-demo/0.1" });
    const canvas = $("screen");
    canvas.hidden = false;
    $("preview").hidden = true;
    $("placeholder").hidden = true;
    const player = new VideoPlayer(canvas);
    watch = { session, player };
    setStatus(status, `Subscribing to "${name}"…`);
    player.onframe = () => {
      if (player.stats.frames === 1) setStatus(status, `Watching "${name}".`, false, true);
    };
    player.onerror = (e) => {
      if (watch?.player === player) setStatus(status, e.message, true);
    };
    // Say so if video arrives but none of it can be shown.
    watch.check = setTimeout(() => {
      if (watch?.player === player && player.stats.received > 0 && player.stats.frames === 0 && !$("watch-status").classList.contains("error")) {
        setStatus(status, `Video is arriving, but this browser has not shown any of it (${player.stats.codec ?? "unknown codec"}).`, true);
      }
    }, 10000);
    const subscription = await player.play(session, `${NAMESPACE_PREFIX}/${name}`);
    if (player.stats.frames === 0) setStatus(status, "Waiting for the next keyframe…");
    watch.timer = setInterval(() => {
      const s = player.stats;
      showStats([
        ["Codec", s.codec ? codecName(s.codec) : "…"],
        ["Size", s.width ? `${s.width}×${s.height}` : "…"],
        ["Frames shown", s.frames],
        ["Frame rate", `${s.fps} fps`],
        ["Delay", s.delayMs === null ? "…" : `${s.delayMs} ms`],
        ["Skipped", s.dropped],
      ]);
    }, 500);
    $("watch-stop").disabled = false;
    const done = await subscription.done;
    if (watch?.session === session) {
      setStatus(status, `The broadcast ended (${done.reason || "no reason given"}).`);
      stopWatching(false);
    }
  } catch (e) {
    setStatus(status, describe(e), true);
    stopWatching(false);
  }
}

async function stopWatching(clearStatus = true) {
  const w = watch;
  watch = null;
  if (w) {
    clearInterval(w.timer);
    clearTimeout(w.check);
    await w.player.stop().catch(() => {});
    w.session.close(0, "viewer left");
  }
  $("screen").hidden = true;
  $("placeholder").hidden = false;
  $("watch-start").disabled = false;
  $("watch-stop").disabled = true;
  if (clearStatus) setStatus($("watch-status"), "Stopped.");
}

$("watch-start").onclick = () => startWatching();
$("watch-stop").onclick = () => stopWatching();

// ---------------------------------------------------------------------
// State, for the browser end-to-end test (e2e/browser.mjs)
// ---------------------------------------------------------------------

window.moqqyDemo = {
  state: () => ({
    publishing: !!pub,
    publishStatus: $("pub-status").textContent,
    publishError: $("pub-status").classList.contains("error"),
    sent: pub ? { ...pub.publisher.stats } : null,
    viewers: pub ? pub.publisher.track.subscriberCount : 0,
    watching: !!watch,
    watchStatus: $("watch-status").textContent,
    watchError: $("watch-status").classList.contains("error"),
    shown: watch ? { ...watch.player.stats } : null,
  }),
  // Which codecs this browser can encode and decode, for the test's log.
  codecSupport: async () => {
    const out = {};
    for (const c of CODECS) {
      const base = { width: 640, height: 480 };
      const enc = await VideoEncoder.isConfigSupported({ ...base, ...c }).then((r) => r.supported, () => false);
      const dec = await VideoDecoder.isConfigSupported({ codec: c.codec }).then((r) => r.supported, () => false);
      out[c.codec] = `${enc ? "encode" : "-"}/${dec ? "decode" : "-"}`;
    }
    return out;
  },
};

// ---------------------------------------------------------------------
// Start-up
// ---------------------------------------------------------------------

async function init() {
  checkSupport();
  try {
    const info = await (await fetch("/api/relay")).json();
    relayDefault = info.relay || relayDefault;
    siteWatchUrl = info.watchUrl;
  } catch {
    // Served without the Worker: keep the defaults.
  }
  const params = new URLSearchParams(location.search);
  const hash = new URLSearchParams(location.hash.slice(1));
  $("pub-relay").value = store.get("relay") || relayDefault;
  $("pub-token").value = store.get("pubToken");
  $("pub-view-token").value = store.get("viewToken");
  $("pub-name").value = randomName();
  $("watch-relay").value = hash.get("relay") || store.get("relay") || relayDefault;
  $("watch-token").value = hash.get("token") || store.get("watchToken");
  if (siteWatchUrl && !$("watch-token").value) $("watch-token").placeholder = "Not needed: this site provides one";

  const watchName = params.get("watch");
  if (watchName) {
    $("watch-name").value = watchName;
    selectTab("watch");
    // Keep tokens out of the address bar once read.
    if (location.hash) history.replaceState(null, "", location.pathname + location.search);
    if ($("watch-token").value || siteWatchUrl) startWatching();
  }
}

init();
