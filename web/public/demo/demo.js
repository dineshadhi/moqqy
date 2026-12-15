// The moqqy.com live demo: publish a camera or screen with the microphone,
// or watch one, through a MoQ draft-18 relay.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import {
  AudioPlayer,
  AudioPublisher,
  CODECS,
  codecName,
  MoqError,
  MoqSession,
  Playout,
  VideoPlayer,
  VideoPublisher,
} from "/js/moqqy/index.js";

const $ = (id) => document.getElementById(id);
const NAMESPACE_PREFIX = "moqqy/demo";
const QUALITY = {
  480: { maxWidth: 854, maxHeight: 480, bitrate: 800_000 },
  720: { maxWidth: 1280, maxHeight: 720, bitrate: 1_500_000 },
  1080: { maxWidth: 1920, maxHeight: 1080, bitrate: 3_000_000 },
};

// The demo only ever uses the relay URLs the site's Worker hands out; a
// visitor cannot bring a token of their own.
// The watch URL every visitor gets from /api/relay, or null.
let siteWatchUrl = null;
// Set when this site lets visitors publish: { turnstileSiteKey, maxSeconds, maxHeight }.
let openInfo = null;

function setStatus(el, text, error = false, live = false) {
  el.textContent = text;
  el.classList.toggle("error", error);
  el.classList.toggle("live", live && !error);
}

function describe(e) {
  if (e instanceof MoqError) {
    if (e.code === 0x1) return `The relay refused this: ${e.reason || "unauthorized"}.`;
    if (e.code === 0x10) return "Nothing is being published under that name yet.";
    return `The relay said: ${e.message}`;
  }
  return e?.message ?? String(e);
}

function minutes(seconds) {
  const s = Math.max(0, Math.round(seconds));
  return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, "0")}`;
}

/** A length of time in words, such as "15 minutes". */
function duration(seconds) {
  const s = Math.max(0, Math.round(seconds));
  if (s % 60) return minutes(s);
  return s === 60 ? "1 minute" : `${s / 60} minutes`;
}

// ---------------------------------------------------------------------
// Open publishing: a Turnstile check, then the site hands out a publish URL
// ---------------------------------------------------------------------

const TURNSTILE_SCRIPT = "https://challenges.cloudflare.com/turnstile/v0/api.js?render=explicit";
let turnstile = null; // { widget, pending: { resolve, reject } | null }
let turnstileLoad = null;

function loadTurnstile() {
  turnstileLoad ??= new Promise((resolve, reject) => {
    const script = document.createElement("script");
    script.src = TURNSTILE_SCRIPT;
    script.async = true;
    script.onload = () => {
      const settle = (fn, value) => {
        const p = turnstile?.pending;
        if (!p) return;
        turnstile.pending = null;
        p[fn](value);
      };
      const widget = window.turnstile.render("#pub-check", {
        sitekey: openInfo.turnstileSiteKey,
        action: "publish",
        execution: "execute",
        appearance: "interaction-only",
        callback: (token) => settle("resolve", token),
        "error-callback": () => settle("reject", new Error("The bot check failed. Reload the page and try again.")),
        "timeout-callback": () => settle("reject", new Error("The bot check timed out. Try again.")),
      });
      turnstile = { widget, pending: null };
      resolve();
    };
    script.onerror = () => {
      turnstileLoad = null;
      reject(new Error("The bot check could not load. Check your connection and try again."));
    };
    document.head.append(script);
  });
  return turnstileLoad;
}

async function botCheck() {
  await loadTurnstile();
  window.turnstile.reset(turnstile.widget);
  const token = new Promise((resolve, reject) => (turnstile.pending = { resolve, reject }));
  window.turnstile.execute(turnstile.widget);
  return token;
}

/** Asks the site for a publish URL and a stream name. */
async function requestBroadcast() {
  const check = await botCheck();
  const r = await fetch("/api/publish", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ turnstile: check }),
  });
  const body = await r.json().catch(() => ({}));
  if (!r.ok || !body.url) throw new Error(body.error || `The site could not start a broadcast (${r.status}).`);
  return body;
}

/** The site caps the quality. */
function syncPublishForm() {
  const select = $("pub-quality");
  const maxHeight = openInfo?.maxHeight ?? Infinity;
  for (const option of select.options) option.disabled = Number(option.value) > maxHeight;
  if (select.selectedOptions[0]?.disabled) select.value = String(maxHeight);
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
    el.textContent = `This browser context does not provide ${missing.join(" and ")}. Open the demo over HTTPS in a supported browser.`;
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

let pub = null; // { session, publisher, audio, announcement, stream, mic, timer }

/**
 * Opens the camera or screen, and the microphone if wanted. A missing or
 * refused microphone is not fatal: the broadcast goes out without sound.
 */
async function openMedia(kind, quality, wantMic) {
  const video =
    kind === "screen"
      ? { frameRate: 30 }
      : { width: { ideal: quality.maxWidth }, height: { ideal: quality.maxHeight }, frameRate: { ideal: 30 } };
  const sound = { echoCancellation: true, noiseSuppression: true, autoGainControl: true, channelCount: 1 };
  let stream;
  let mic = null;
  let micNote = "";
  if (kind === "screen") {
    stream = await navigator.mediaDevices.getDisplayMedia({ video, audio: false });
  } else if (wantMic) {
    // One prompt for both where the browser allows it; then the camera alone.
    try {
      const both = await navigator.mediaDevices.getUserMedia({ video, audio: sound });
      [mic] = both.getAudioTracks();
      stream = new MediaStream(both.getVideoTracks());
    } catch (e) {
      if (e?.name !== "NotAllowedError" && e?.name !== "NotFoundError" && e?.name !== "NotReadableError") throw e;
      stream = await navigator.mediaDevices.getUserMedia({ video, audio: false });
      micNote = " No sound: the microphone could not be opened.";
      return { stream, mic: null, micNote };
    }
  } else {
    stream = await navigator.mediaDevices.getUserMedia({ video, audio: false });
  }
  if (wantMic && !mic) {
    try {
      [mic] = (await navigator.mediaDevices.getUserMedia({ audio: sound })).getAudioTracks();
    } catch {
      micNote = " No sound: the microphone could not be opened.";
    }
  }
  return { stream, mic: mic ?? null, micNote };
}

/** The status line while live. */
function liveMessage() {
  if (!pub) return "";
  const sound = pub.audio ? (pub.mic?.enabled ? "" : " The microphone is muted.") : pub.soundNote || " No sound.";
  return `Live as "${pub.name}". Share the link below.${sound}${pub.limitNote ?? ""}`;
}

async function startPublishing(kind) {
  const status = $("pub-status");
  if (!openInfo) return setStatus(status, "This deployment does not have a publishing relay configured.", true);

  $("pub-camera").disabled = $("pub-screen").disabled = true;
  try {
    // The site checks for bots, then picks the name and sets the limits.
    setStatus(status, "Checking that you're not a bot…");
    const grant = await requestBroadcast();
    const { url, name } = grant;
    const limits = { maxSeconds: grant.maxSeconds, maxHeight: grant.maxHeight };

    setStatus(status, kind === "screen" ? "Choose a screen or window…" : "Asking for the camera…");
    const chosen = Number($("pub-quality").value);
    const height = Math.min(chosen, limits.maxHeight || chosen);
    const quality = QUALITY[Object.keys(QUALITY).filter((h) => Number(h) <= height).pop() ?? 480];
    const { stream, mic, micNote } = await openMedia(kind, quality, $("pub-mic").checked);
    const preview = $("preview");
    preview.srcObject = stream;
    preview.hidden = false;
    $("screen").hidden = true;
    $("placeholder").hidden = true;
    preview.play();

    setStatus(status, "Connecting to the relay…");
    const session = await MoqSession.connect(url, { implementation: "moqqy-web-demo/0.1" });
    const namespace = `${NAMESPACE_PREFIX}/${name}`;
    const publisher = new VideoPublisher(session, namespace, { ...quality, fps: 30 });
    const audio = mic ? new AudioPublisher(session, namespace) : null;
    const announcement = await session.publishNamespace(namespace);
    const [track] = stream.getVideoTracks();
    publisher.onerror = (e) => {
      if (pub?.publisher !== publisher) return;
      setStatus(status, e.message, true);
      stopPublishing(false);
    };
    await publisher.start(track);
    track.onended = () => stopPublishing();
    pub = { session, publisher, announcement, stream, name, mic, audio, soundNote: micNote };
    if (audio) {
      // Sound starts alongside; the pictures never wait for it.
      const p = pub;
      const noSound = (e) => {
        if (p.audio !== audio) return;
        p.soundNote = ` No sound: ${e.message}`;
        p.audio = null;
        audio.stop().catch(() => {});
        mic.stop();
        p.mic = null;
        if (pub !== p) return;
        $("pub-mic").disabled = true;
        if (p.limitNote !== undefined) setStatus(status, liveMessage(), false, true);
      };
      audio.onerror = noSound;
      audio.start(mic).catch(noSound);
    }
    $("pub-mic").disabled = !pub.mic;
    const deadline = limits.maxSeconds ? Date.now() + limits.maxSeconds * 1000 : null;
    if (deadline) {
      pub.limit = setTimeout(async () => {
        if (pub?.publisher !== publisher) return;
        await stopPublishing(false);
        setStatus(status, `The broadcast stopped after ${duration(limits.maxSeconds)}, the demo's limit. Start again to keep going.`);
      }, limits.maxSeconds * 1000);
    }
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

    // The share link carries only the broadcast name, never a token.
    const link = new URL("/demo/", location.href);
    link.searchParams.set("watch", name);
    $("pub-link").value = link.toString();
    $("pub-share").hidden = false;
    $("pub-stop").disabled = false;
    pub.limitNote = deadline ? ` It stops after ${duration(limits.maxSeconds)}, the demo's limit.` : "";
    setStatus(status, liveMessage(), false, true);

    pub.timer = setInterval(() => {
      const s = publisher.stats;
      const a = pub?.audio?.stats;
      showStats([
        ["Codec", s.codec ? codecName(s.codec) + (a?.codec ? " · Opus" : "") : "…"],
        ["Size", `${s.width}×${s.height}`],
        ["Frames sent", s.frames],
        ["Sent", `${((s.bytes + (a?.bytes ?? 0)) / 1e6).toFixed(1)} MB`],
        ["Viewers via relay", publisher.track.subscriberCount],
        deadline ? ["Time left", minutes((deadline - Date.now()) / 1000)] : ["Groups", s.groups],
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
    clearTimeout(p.limit);
    await p.publisher.stop().catch(() => {});
    await p.audio?.stop().catch(() => {});
    await p.announcement.done().catch(() => {});
    p.session.close(0, "publisher stopped");
    for (const t of p.stream.getTracks()) t.stop();
    p.mic?.stop();
  }
  $("pub-mic").disabled = false;
  $("preview").srcObject = null;
  $("preview").hidden = true;
  $("placeholder").hidden = false;
  $("pub-camera").disabled = $("pub-screen").disabled = false;
  $("pub-stop").disabled = true;
  syncPublishForm();
  if (clearStatus) setStatus($("pub-status"), "Stopped.");
}

$("pub-camera").onclick = () => startPublishing("camera");
$("pub-screen").onclick = () => startPublishing("screen");
$("pub-stop").onclick = () => stopPublishing();
$("pub-mic").onchange = () => {
  // While live, the switch mutes and unmutes; the track keeps running.
  if (!pub?.mic) return;
  pub.mic.enabled = $("pub-mic").checked;
  setStatus($("pub-status"), liveMessage(), false, true);
};
$("pub-copy").onclick = async () => {
  await navigator.clipboard.writeText($("pub-link").value);
  $("pub-copy").textContent = "Copied";
  setTimeout(() => ($("pub-copy").textContent = "Copy link"), 1500);
};

// ---------------------------------------------------------------------
// Watch
// ---------------------------------------------------------------------

let watch = null; // { session, player, sound, timer }

/** The status line while watching. */
function watchMessage() {
  if (!watch) return "";
  let sound = "";
  if (watch.soundNote) sound = watch.soundNote;
  else if (watch.sound?.state === "suspended" || !$("watch-sound").checked) sound = " Turn Sound on to hear it.";
  return `Watching "${watch.name}".${sound}`;
}

/** Subscribes to the sound, if the broadcast has any. Video never waits for it. */
async function startSound(w, namespace) {
  if (typeof AudioDecoder === "undefined" || typeof AudioContext === "undefined") {
    w.soundNote = " This browser cannot play the sound.";
    return;
  }
  const sound = new AudioPlayer({ playout: w.playout });
  sound.muted = !$("watch-sound").checked;
  sound.onerror = (e) => {
    if (watch !== w) return;
    w.soundNote = ` No sound: ${e.message}`;
    if (w.shown) setStatus($("watch-status"), watchMessage(), false, true);
  };
  w.sound = sound;
  try {
    await sound.play(w.session, namespace);
    if (watch !== w) return;
    // The browser may hold sound back until the page is clicked.
    if (sound.state === "suspended") $("watch-sound").checked = false;
  } catch {
    if (w.sound === sound) w.sound = null;
    sound.stop().catch(() => {});
    w.soundNote = " This broadcast has no sound.";
  }
  if (watch === w && w.shown) setStatus($("watch-status"), watchMessage(), false, true);
}

async function startWatching() {
  const status = $("watch-status");
  const name = $("watch-name").value.trim();
  if (!name) return setStatus(status, "Enter the broadcast name to watch.", true);
  const url = siteWatchUrl;
  if (!url) return setStatus(status, "Watching is not available on this site right now.", true);

  $("watch-start").disabled = true;
  try {
    setStatus(status, "Connecting to the relay…");
    const session = await MoqSession.connect(url, { implementation: "moqqy-web-demo/0.1" });
    const canvas = $("screen");
    canvas.hidden = false;
    $("preview").hidden = true;
    $("placeholder").hidden = true;
    const playout = new Playout();
    const player = new VideoPlayer(canvas, { playout });
    const w = { session, player, playout, name, sound: null, soundNote: "" };
    watch = w;
    setStatus(status, `Subscribing to "${name}"…`);
    player.onframe = () => {
      if (player.stats.frames === 1) {
        w.shown = true;
        setStatus(status, watchMessage(), false, true);
      }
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
    startSound(w, `${NAMESPACE_PREFIX}/${name}`);
    if (player.stats.frames === 0) setStatus(status, "Waiting for the next keyframe…");
    watch.timer = setInterval(() => {
      const s = player.stats;
      const a = w.sound?.stats;
      showStats([
        ["Codec", s.codec ? codecName(s.codec) + (a?.codec ? " · Opus" : "") : "…"],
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
    await w.sound?.stop().catch(() => {});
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
$("watch-sound").onchange = async () => {
  const sound = watch?.sound;
  if (!sound) return;
  if ($("watch-sound").checked && sound.state === "suspended") await sound.resume().catch(() => {});
  sound.muted = !$("watch-sound").checked;
  if (watch.shown) setStatus($("watch-status"), watchMessage(), false, true);
};

// ---------------------------------------------------------------------
// Full screen
// ---------------------------------------------------------------------

const stage = $("stage");
const fullButton = $("stage-full");

function syncFullScreen() {
  const playing = !$("preview").hidden || !$("screen").hidden;
  if (!playing) stage.classList.remove("expanded");
  const full = document.fullscreenElement === stage || stage.classList.contains("expanded");
  fullButton.hidden = !full && !playing;
  const label = full ? "Exit full screen" : "Full screen";
  fullButton.setAttribute("aria-label", label);
  fullButton.title = label;
}

async function toggleFullScreen() {
  if (document.fullscreenElement === stage) {
    await document.exitFullscreen();
  } else if (stage.classList.contains("expanded")) {
    stage.classList.remove("expanded");
  } else {
    // Some mobile browsers cannot fullscreen a container with a canvas.
    if (document.fullscreenEnabled && stage.requestFullscreen) {
      try {
        await stage.requestFullscreen();
        return;
      } catch (error) {
        console.warn("Using window-sized playback", error);
      }
    }
    stage.classList.add("expanded");
  }
  syncFullScreen();
}

fullButton.onclick = toggleFullScreen;
stage.ondblclick = (event) => {
  if (!fullButton.contains(event.target) && !fullButton.hidden) toggleFullScreen();
};
document.addEventListener("keydown", (event) => {
  if (event.key === "Escape" && stage.classList.contains("expanded")) toggleFullScreen();
});
document.addEventListener("fullscreenchange", syncFullScreen);
new MutationObserver(syncFullScreen).observe($("preview"), { attributes: true, attributeFilter: ["hidden"] });
new MutationObserver(syncFullScreen).observe($("screen"), { attributes: true, attributeFilter: ["hidden"] });

// ---------------------------------------------------------------------
// State, for the browser end-to-end test (e2e/browser.mjs)
// ---------------------------------------------------------------------

window.moqqyDemo = {
  state: () => ({
    open: !!openInfo,
    publishing: !!pub,
    name: pub?.name ?? null,
    publishStatus: $("pub-status").textContent,
    publishError: $("pub-status").classList.contains("error"),
    sent: pub ? { ...pub.publisher.stats } : null,
    sentAudio: pub?.audio ? { ...pub.audio.stats } : null,
    viewers: pub ? pub.publisher.track.subscriberCount : 0,
    watching: !!watch,
    watchStatus: $("watch-status").textContent,
    watchError: $("watch-status").classList.contains("error"),
    shown: watch ? { ...watch.player.stats } : null,
    heard: watch?.sound ? { ...watch.sound.stats, state: watch.sound.state } : null,
    soundNote: watch?.soundNote ?? null,
    playoutMs: watch?.playout.offset == null ? null : Math.round(watch.playout.offset / 1000),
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
    siteWatchUrl = info.watchUrl;
    openInfo = info.open ?? null;
  } catch {
    // Served without the Worker: neither publishing nor watching is available.
  }
  // Earlier versions of the demo kept visitors' own tokens here; drop them.
  for (const key of ["relay", "pubToken", "viewToken", "watchToken"]) localStorage.removeItem(`moqqy.${key}`);
  const params = new URLSearchParams(location.search);
  if (openInfo) {
    $("pub-hint-text").textContent =
      `After verification, the service assigns a broadcast name. Anyone with the link can subscribe. The session limit is ${duration(openInfo.maxSeconds)}.`;
    // Start loading the check now, so it is ready by the time they click.
    loadTurnstile().catch(() => {});
  } else {
    $("pub-hint-text").textContent = "This deployment does not have a publishing relay configured.";
    $("pub-camera").disabled = $("pub-screen").disabled = true;
  }
  if (!siteWatchUrl) $("watch-start").disabled = true;
  syncPublishForm();
  // Old share links put a relay and a token after the #; ignore them and
  // take them out of the address bar.
  if (location.pathname === "/demo/" && location.hash) history.replaceState(null, "", location.pathname + location.search);

  const watchName = params.get("watch");
  if (watchName) {
    $("watch-name").value = watchName;
    selectTab("watch");
    if (siteWatchUrl) startWatching();
  }
}

init();
