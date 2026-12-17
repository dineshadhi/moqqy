// Moqqy Meet: video calls over Media over QUIC.
//
// How a call works:
//
//   - Signalling is a Durable Object on moqqy.com, one per meeting. Over a
//     WebSocket it tells everyone who is in the call, whether their camera
//     and microphone are on, which tracks they publish, and the chat.
//   - Pictures and sound never touch it. They go over Media over QUIC:
//
//       meeting namespace       moqqy/meet/<code>
//       each person's namespace moqqy/meet/<code>/<person>
//       their tracks            audio, video, screen
//
//     Each person opens one MoQ session to the relay, announces their own
//     namespace and publishes the tracks that are on. Everyone subscribes to
//     the others' tracks as the room lists them.
//   - Turning a camera off ends the video track, so the camera light goes
//     off. Turning it on publishes "video" again, as a new run whose group
//     ids start at the clock time, so they are above any earlier run's.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { AudioPlayer, AudioPublisher, MoqError, MoqSession, Playout, VideoPlayer, VideoPublisher } from "/js/moqqy/index.js";
import { fitTiles } from "/meet/fit.js";

const $ = (id) => document.getElementById(id);

// Same rules as worker/meet.js.
const CODE_LETTERS = "abcdefghjkmnpqrstuvwxyz";
const CODE_PATTERN = new RegExp(`^[${CODE_LETTERS}]{3}-[${CODE_LETTERS}]{3}-[${CODE_LETTERS}]{3}$`);
const CREATE_ACTION = "create-meeting";
/** The tracks in each person's namespace. */
const TRACKS = ["audio", "video", "screen"];

const CAM = { maxWidth: 960, maxHeight: 540, fps: 30, bitrate: 900_000, keyframeInterval: 2000 };
const SCREEN = { maxWidth: 1920, maxHeight: 1080, fps: 15, bitrate: 2_000_000, keyframeInterval: 3000 };
const VIDEO_CONSTRAINTS = { width: { ideal: 1280 }, height: { ideal: 720 }, frameRate: { ideal: 30 } };
const AUDIO_CONSTRAINTS = { echoCancellation: true, noiseSuppression: true, autoGainControl: true, channelCount: 1 };

const supported = {
  media: "WebTransport" in window && "VideoEncoder" in window && "VideoDecoder" in window && "AudioEncoder" in window,
  devices: !!navigator.mediaDevices?.getUserMedia,
  screen: !!navigator.mediaDevices?.getDisplayMedia,
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const store = {
  get(key) {
    try {
      return localStorage.getItem(`moqqy.meet.${key}`);
    } catch {
      return null;
    }
  },
  set(key, value) {
    try {
      localStorage.setItem(`moqqy.meet.${key}`, value);
    } catch {
      // Private mode: settings are not remembered.
    }
  },
};

/** A meeting code from a code or link someone typed, or null. */
export function parseCode(input) {
  let text = String(input ?? "").trim().toLowerCase();
  const inLink = text.match(/\/meet\/([^/?#\s]+)/);
  if (inLink) text = inLink[1];
  const letters = text.replace(/[^a-z]/g, "");
  if (letters.length !== 9) return null;
  const code = `${letters.slice(0, 3)}-${letters.slice(3, 6)}-${letters.slice(6)}`;
  return CODE_PATTERN.test(code) ? code : null;
}

function describe(e) {
  if (e instanceof MoqError) return e.reason || e.message;
  if (e?.name === "NotAllowedError") return "permission was refused";
  if (e?.name === "NotFoundError") return "no device was found";
  if (e?.name === "NotReadableError") return "the device is in use by another app";
  return e?.message ?? String(e);
}

function initials(name) {
  const words = String(name || "?").trim().split(/\s+/).filter(Boolean);
  const first = [...(words[0] ?? "?")][0] ?? "?";
  const last = words.length > 1 ? [...words[words.length - 1]][0] : "";
  return (first + last).toUpperCase();
}

/** A steady colour for a person, from their id. */
function hue(id) {
  let h = 0;
  for (const c of String(id)) h = (h * 31 + c.charCodeAt(0)) % 360;
  return h;
}

function clock(ms) {
  const s = Math.max(0, Math.floor(ms / 1000));
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const pad = (n) => String(n).padStart(2, "0");
  return h ? `${h}:${pad(m)}:${pad(s % 60)}` : `${m}:${pad(s % 60)}`;
}

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

function icon(name) {
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  svg.setAttribute("aria-hidden", "true");
  const use = document.createElementNS("http://www.w3.org/2000/svg", "use");
  use.setAttribute("href", `#i-${name}`);
  svg.append(use);
  return svg;
}

function setIcon(button, name) {
  button.querySelector("use").setAttribute("href", `#i-${name}`);
}

function setStatus(node, text, error = false) {
  node.textContent = text;
  node.classList.toggle("error", error);
}

// ---------------------------------------------------------------------
// Views
// ---------------------------------------------------------------------

const VIEWS = ["home", "setup", "call", "end"];
let view = "home";

function show(name) {
  view = name;
  for (const v of VIEWS) $(`view-${v}`).hidden = v !== name;
  document.body.classList.toggle("in-call", name === "call");
  // The page animates in once; later views swap without a jump.
  requestAnimationFrame(() => $(`view-${name}`).classList.add("shown"));
}

function ending(title, text, { rejoin = false } = {}) {
  $("end-title").textContent = title;
  $("end-text").textContent = text;
  $("end-rejoin").hidden = !rejoin;
  show("end");
}

// ---------------------------------------------------------------------
// Server configuration
// ---------------------------------------------------------------------

let config = { rooms: false, media: false, create: null };

async function loadConfig() {
  try {
    const r = await fetch("/api/meet/config");
    if (r.ok) config = await r.json();
  } catch {
    // Served without the Worker: nothing works but the pages.
  }
}

// ---------------------------------------------------------------------
// Turnstile, only to create a meeting
// ---------------------------------------------------------------------

const TURNSTILE_SCRIPT = "https://challenges.cloudflare.com/turnstile/v0/api.js?render=explicit";
let turnstile = null; // { widget, pending }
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
      const widget = window.turnstile.render("#setup-check", {
        sitekey: config.create.turnstileSiteKey,
        action: CREATE_ACTION,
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

async function createMeeting() {
  const check = await botCheck();
  const r = await fetch("/api/meet", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ turnstile: check }),
  });
  const body = await r.json().catch(() => ({}));
  if (!r.ok || !body.code) throw new Error(body.error || `The meeting could not be created (${r.status}).`);
  return body.code;
}

// ---------------------------------------------------------------------
// Local camera and microphone
// ---------------------------------------------------------------------

const local = {
  cam: null, // MediaStreamTrack while the camera is on
  mic: null, // MediaStreamTrack once the microphone is open (muted by .enabled)
  screen: null, // MediaStreamTrack while sharing
  camOn: store.get("cam") !== "off",
  micOn: store.get("mic") !== "off",
  camId: store.get("camId") || "",
  micId: store.get("micId") || "",
  camError: "",
  micError: "",
};

async function openTrack(kind, deviceId) {
  const base = kind === "video" ? VIDEO_CONSTRAINTS : AUDIO_CONSTRAINTS;
  const get = async (c) => {
    const stream = await navigator.mediaDevices.getUserMedia({ [kind]: c });
    return kind === "video" ? stream.getVideoTracks()[0] : stream.getAudioTracks()[0];
  };
  if (deviceId) {
    try {
      return await get({ ...base, deviceId: { exact: deviceId } });
    } catch (e) {
      // The remembered device is gone: use the default one.
      if (e?.name !== "OverconstrainedError" && e?.name !== "NotFoundError") throw e;
    }
  }
  return get(base);
}

/** Opens what is switched on, with one permission prompt where possible. */
async function openDevices() {
  if (!supported.devices) {
    local.camError = local.micError = "This browser cannot use a camera or microphone here.";
    return;
  }
  const wantCam = local.camOn && !local.cam;
  const wantMic = !local.mic;
  if (wantCam && wantMic && !local.camId && !local.micId) {
    try {
      const both = await navigator.mediaDevices.getUserMedia({ video: VIDEO_CONSTRAINTS, audio: AUDIO_CONSTRAINTS });
      local.cam = both.getVideoTracks()[0] ?? null;
      local.mic = both.getAudioTracks()[0] ?? null;
    } catch {
      // Try each on its own below, so one missing device does not stop the other.
    }
  }
  if (local.camOn && !local.cam) {
    try {
      local.cam = await openTrack("video", local.camId);
      local.camError = "";
    } catch (e) {
      local.camError = `Camera: ${describe(e)}.`;
      local.camOn = false;
    }
  }
  if (!local.mic) {
    try {
      local.mic = await openTrack("audio", local.micId);
      local.micError = "";
    } catch (e) {
      local.micError = `Microphone: ${describe(e)}.`;
      local.micOn = false;
    }
  }
  if (local.mic) local.mic.enabled = local.micOn;
  if (local.cam) local.cam.onended = () => cameraLost();
  if (local.mic) local.mic.onended = () => microphoneLost();
}

async function listDevices(cameraSelect, micSelect) {
  let devices = [];
  try {
    devices = await navigator.mediaDevices.enumerateDevices();
  } catch {
    // No list: the selects stay on the default device.
  }
  const fill = (select, kind, current, fallback) => {
    const list = devices.filter((d) => d.kind === kind && d.deviceId);
    select.replaceChildren();
    if (!list.length) {
      const option = el("option", "", fallback);
      option.value = "";
      select.append(option);
      select.disabled = true;
      return;
    }
    select.disabled = false;
    list.forEach((d, i) => {
      const option = el("option", "", d.label || `${kind === "videoinput" ? "Camera" : "Microphone"} ${i + 1}`);
      option.value = d.deviceId;
      select.append(option);
    });
    select.value = current && list.some((d) => d.deviceId === current) ? current : list[0].deviceId;
  };
  const camNow = local.cam?.getSettings().deviceId || local.camId;
  const micNow = local.mic?.getSettings().deviceId || local.micId;
  fill(cameraSelect, "videoinput", camNow, local.camError ? "No camera available" : "Default camera");
  fill(micSelect, "audioinput", micNow, local.micError ? "No microphone available" : "Default microphone");
}

/** Switches to another camera; in a call, the new one is published. */
async function switchCamera(deviceId) {
  local.camId = deviceId;
  store.set("camId", deviceId);
  if (!local.camOn) return;
  const old = local.cam;
  local.cam = await openTrack("video", deviceId);
  local.cam.onended = () => cameraLost();
  old?.stop();
  showLocalVideo();
  if (call.joined) await publishSafely("video", local.cam);
}

/** Switches to another microphone; in a call, the new one is published. */
async function switchMicrophone(deviceId) {
  local.micId = deviceId;
  store.set("micId", deviceId);
  const old = local.mic;
  local.mic = await openTrack("audio", deviceId);
  local.mic.enabled = local.micOn;
  local.mic.onended = () => microphoneLost();
  old?.stop();
  meter.attach(local.mic);
  if (call.joined) await publishSafely("audio", local.mic);
}

function cameraLost() {
  if (!local.cam || local.cam.readyState !== "ended") return;
  local.cam = null;
  local.camOn = false;
  toast("Your camera stopped.");
  if (call.joined) {
    unpublish("video");
    sendUpdate({ cam: false });
  }
  syncLocal();
}

function microphoneLost() {
  if (!local.mic || local.mic.readyState !== "ended") return;
  local.mic = null;
  local.micOn = false;
  toast("Your microphone stopped.");
  if (call.joined) {
    unpublish("audio");
    sendUpdate({ mic: false });
  }
  syncLocal();
}

/** A small level meter for the microphone on the setup screen. */
const meter = {
  ctx: null,
  analyser: null,
  source: null,
  frame: 0,
  attach(track) {
    if (!track || typeof AudioContext === "undefined") return;
    this.ctx ??= new AudioContext();
    this.source?.disconnect();
    this.analyser ??= this.ctx.createAnalyser();
    this.analyser.fftSize = 512;
    this.source = this.ctx.createMediaStreamSource(new MediaStream([track]));
    this.source.connect(this.analyser);
    if (!this.frame) this.loop();
  },
  loop() {
    const data = new Uint8Array(this.analyser.fftSize);
    const tick = () => {
      this.frame = requestAnimationFrame(tick);
      if (view !== "setup") return;
      this.analyser.getByteTimeDomainData(data);
      let sum = 0;
      for (const v of data) sum += ((v - 128) / 128) ** 2;
      const level = local.micOn && local.mic ? Math.min(1, Math.sqrt(sum / data.length) * 4) : 0;
      $("setup-level").style.transform = `scaleX(${level.toFixed(3)})`;
    };
    tick();
  },
  resume() {
    this.ctx?.resume().catch(() => {});
  },
  stop() {
    cancelAnimationFrame(this.frame);
    this.frame = 0;
    this.source?.disconnect();
    this.ctx?.close().catch(() => {});
    this.ctx = this.analyser = this.source = null;
  },
};

// ---------------------------------------------------------------------
// Setup: preview, devices and name, before creating or joining
// ---------------------------------------------------------------------

let code = null; // the meeting's code
let creating = false;

function showLocalVideo() {
  const stream = local.cam ? new MediaStream([local.cam]) : null;
  for (const video of [$("setup-video"), selfTile?.querySelector("video")]) {
    if (!video) continue;
    if (video.srcObject?.getVideoTracks()[0] !== local.cam) video.srcObject = stream;
  }
}

function syncSetup() {
  const name = $("setup-name").value.trim() || "You";
  $("setup-preview").classList.toggle("has-video", !!local.cam && local.camOn);
  $("setup-avatar").querySelector("span").textContent = initials(name);
  $("setup-avatar").style.setProperty("--hue", hue(name));
  const mic = $("setup-mic");
  mic.setAttribute("aria-pressed", String(local.micOn));
  mic.setAttribute("aria-label", local.micOn ? "Turn off microphone" : "Turn on microphone");
  mic.classList.toggle("off", !local.micOn);
  setIcon(mic, local.micOn ? "mic" : "mic-off");
  const cam = $("setup-cam");
  cam.setAttribute("aria-pressed", String(local.camOn));
  cam.setAttribute("aria-label", local.camOn ? "Turn off camera" : "Turn on camera");
  cam.classList.toggle("off", !local.camOn);
  setIcon(cam, local.camOn ? "cam" : "cam-off");
  $("setup-camnote").textContent = local.camOn ? "" : local.camError || "Your camera is off";
  const notes = [];
  if (local.micError) notes.push(local.micError);
  if (local.camError && local.camOn === false && local.camError !== $("setup-camnote").textContent) notes.push(local.camError);
  if (!supported.media) notes.push("This browser cannot send or receive video over WebTransport, so you can join and chat but not see or hear the call. Try a recent Chrome, Edge or Firefox.");
  else if (!config.media) notes.push("Video is not set up on this server yet, so the call has chat only.");
  $("setup-note").textContent = notes.join(" ");
}

async function enterSetup() {
  show("setup");
  $("setup-eyebrow").textContent = creating ? "New meeting" : `Meeting ${code}`;
  $("setup-title").textContent = creating ? "Get ready to start" : "Ready to join?";
  $("setup-go").textContent = creating ? "Create and join" : "Join now";
  $("setup-name").value = store.get("name") || "";
  if (creating && !config.create) {
    $("setup-go").disabled = true;
    setStatus($("setup-status"), "Creating meetings is not set up on this server.", true);
  }
  if (creating && config.create) loadTurnstile().catch(() => {});
  syncSetup();
  if (!creating) refreshWho();
  await openDevices();
  showLocalVideo();
  meter.attach(local.mic);
  syncSetup();
  await listDevices($("setup-camera"), $("setup-micsel"));
  if (!$("setup-name").value) $("setup-name").focus();
}

async function refreshWho() {
  try {
    const info = await (await fetch(`/api/meet/${code}`)).json();
    if (!info.exists) return;
    const people = info.people ?? [];
    let text = "No one else is here yet.";
    if (people.length === 1) text = `${people[0]} is in this call.`;
    else if (people.length === 2) text = `${people[0]} and ${people[1]} are in this call.`;
    else if (people.length > 2) text = `${people[0]}, ${people[1]} and ${info.count - 2} more are in this call.`;
    $("setup-who").textContent = text;
  } catch {
    // Only a nicety.
  }
}

$("setup-mic").onclick = async () => {
  meter.resume();
  local.micOn = !local.micOn;
  store.set("mic", local.micOn ? "on" : "off");
  if (local.micOn && !local.mic) {
    await openDevices();
    meter.attach(local.mic);
    await listDevices($("setup-camera"), $("setup-micsel"));
  }
  if (local.mic) local.mic.enabled = local.micOn;
  syncSetup();
};

$("setup-cam").onclick = async () => {
  local.camOn = !local.camOn;
  store.set("cam", local.camOn ? "on" : "off");
  if (local.camOn) {
    local.camError = "";
    await openDevices();
    await listDevices($("setup-camera"), $("setup-micsel"));
  } else {
    local.cam?.stop();
    local.cam = null;
  }
  showLocalVideo();
  syncSetup();
};

$("setup-camera").onchange = async (e) => {
  try {
    if (!local.camOn) {
      local.camId = e.target.value;
      store.set("camId", local.camId);
      return;
    }
    await switchCamera(e.target.value);
  } catch (err) {
    local.camError = `Camera: ${describe(err)}.`;
  }
  syncSetup();
};

$("setup-micsel").onchange = async (e) => {
  try {
    await switchMicrophone(e.target.value);
  } catch (err) {
    local.micError = `Microphone: ${describe(err)}.`;
  }
  syncSetup();
};

$("setup-name").oninput = () => syncSetup();
document.addEventListener("pointerdown", () => meter.resume(), { once: true });

$("setup-form").onsubmit = async (e) => {
  e.preventDefault();
  meter.resume();
  const name = $("setup-name").value.trim();
  if (!name) return $("setup-name").focus();
  store.set("name", name);
  const go = $("setup-go");
  go.disabled = true;
  try {
    if (creating) {
      setStatus($("setup-status"), "Checking you're not a bot…");
      code = await createMeeting();
      creating = false;
      history.replaceState(null, "", `/meet/${code}`);
      call.created = true;
    }
    setStatus($("setup-status"), "");
    joinCall(name);
  } catch (err) {
    setStatus($("setup-status"), describe(err), true);
    go.disabled = false;
  }
};

// ---------------------------------------------------------------------
// The call: room state over the WebSocket
// ---------------------------------------------------------------------

const call = {
  ws: null,
  joined: false,
  leaving: false,
  created: false,
  self: null, // { id, name, mic, cam, hand, media, joinedAt }
  namespace: null, // the meeting's namespace
  prefix: null, // your own namespace in it
  relay: null,
  peers: new Map(), // id -> Peer
  chat: [],
  chatIds: new Set(),
  unread: 0,
  failures: 0,
  welcomed: false,
  startedAt: 0,
  pinned: null, // tile key
  panel: null, // "chat" | "people" | null
};

function joinCall(name) {
  call.self = { id: null, name, mic: local.micOn, cam: local.camOn && !!local.cam, hand: false, media: {} };
  call.joined = true;
  call.startedAt = Date.now();
  meter.stop();
  $("setup-video").srcObject = null;
  show("call");
  $("call-code").querySelector("span").textContent = code;
  document.title = `${code} · Meet · moqqy`;
  ensureSelfTile();
  syncLocal();
  layout();
  connect();
  clockTimer = setInterval(() => ($("call-clock").textContent = clock(Date.now() - call.startedAt)), 1000);
  if (call.created) showReady();
}

let clockTimer = 0;
let pingTimer = 0;

function connect() {
  const ws = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/api/meet/${code}/ws`);
  call.ws = ws;
  ws.onopen = () => {
    ws.send(
      JSON.stringify({
        type: "hello",
        name: call.self.name,
        mic: call.self.mic,
        cam: call.self.cam,
        hand: call.self.hand,
        resume: call.self.id ?? undefined,
        joinedAt: call.self.joinedAt,
        media: currentMedia(),
      }),
    );
    clearInterval(pingTimer);
    pingTimer = setInterval(() => ws.readyState === WebSocket.OPEN && ws.send("ping"), 25_000);
  };
  ws.onmessage = (e) => {
    if (e.data === "pong") return;
    let m;
    try {
      m = JSON.parse(e.data);
    } catch {
      return;
    }
    onMessage(m);
  };
  ws.onclose = async () => {
    if (call.ws !== ws || call.leaving) return;
    clearInterval(pingTimer);
    call.failures++;
    if (!call.welcomed || call.failures >= 4) {
      // Gone, or never there? Ask before trying again.
      const info = await fetch(`/api/meet/${code}`).then((r) => r.json()).catch(() => null);
      if (info && !info.exists) return endCall("This meeting has ended", "The meeting no longer exists. Meetings are removed 30 days after anyone last used them.");
    }
    if (call.failures > 12) return endCall("Couldn't stay connected", "The connection to the meeting kept dropping. Check your network and rejoin.", true);
    banner(call.welcomed ? "Connection lost. Reconnecting…" : "Connecting…");
    await sleep(Math.min(500 * 2 ** call.failures, 8000));
    if (!call.leaving && call.ws === ws) connect();
  };
}

function send(message) {
  if (call.ws?.readyState !== WebSocket.OPEN) return false;
  call.ws.send(JSON.stringify(message));
  return true;
}

function sendUpdate(patch) {
  Object.assign(call.self, patch);
  send({ type: "update", ...patch });
  syncLocal();
}

/** Your live tracks, each with its run number, as the room lists them. */
function currentMedia() {
  const out = {};
  for (const [track, entry] of Object.entries(pubs)) if (entry?.live) out[track] = entry.run;
  return out;
}

function sendMedia() {
  const media = currentMedia();
  call.self.media = media;
  send({ type: "update", media });
}

function onMessage(m) {
  switch (m.type) {
    case "welcome": {
      const previous = call.self.id;
      call.welcomed = true;
      call.failures = 0;
      banner(null);
      call.self = { ...call.self, ...m.self, name: m.self.name };
      call.namespace = m.namespace;
      call.prefix = m.prefix;
      call.relay = m.relay;
      const present = new Set(m.peers.map((p) => p.id));
      for (const id of [...call.peers.keys()]) if (!present.has(id)) removePeer(id, false);
      for (const p of m.peers) upsertPeer(p, false);
      setChat(m.chat);
      renderPeople();
      // A new id means a new namespace prefix: publish again under it.
      if (previous && previous !== call.self.id) restartMedia();
      else startMedia();
      // What changed while away (a mute, say) goes up again.
      send({ type: "update", mic: local.micOn && !!local.mic, cam: local.camOn && !!local.cam, hand: call.self.hand, media: currentMedia() });
      break;
    }
    case "join":
      upsertPeer(m.peer, true);
      break;
    case "update":
      if (m.peer.id === call.self.id) return;
      upsertPeer(m.peer, false);
      break;
    case "leave":
      removePeer(m.id, true);
      break;
    case "chat":
      addChat(m.message, true);
      break;
    case "error":
      console.warn("meeting:", m.message);
      break;
  }
}

function banner(text) {
  const b = $("call-banner");
  b.hidden = !text;
  b.textContent = text ?? "";
}

// ---------------------------------------------------------------------
// Tiles and layout
// ---------------------------------------------------------------------

let selfTile = null;
let selfScreenTile = null;

function makeTile(key, { video = false, screen = false } = {}) {
  const tile = el("div", `tile${screen ? " screen" : ""}`);
  tile.dataset.key = key;
  const media = video ? el("video") : el("canvas");
  if (video) {
    media.muted = true;
    media.playsInline = true;
    media.autoplay = true;
  }
  const avatar = el("div", "avatar");
  avatar.append(el("span"));
  const label = el("div", "tile-label");
  const mic = icon("mic-off");
  mic.classList.add("muted-icon");
  label.append(mic, el("span", "tile-name"));
  const hand = el("div", "tile-hand");
  hand.append(icon("hand"));
  tile.append(media, avatar, label, hand);
  // Your own tiles sit in the corner; everyone else's can be maximised to
  // fill the call, and taken full screen where the browser allows it.
  if (key !== "self" && key !== "screen-self") {
    const actions = el("div", "tile-actions");
    const pin = el("button", "tile-pin");
    pin.type = "button";
    pin.append(icon("pin"));
    pin.onclick = (e) => {
      e.stopPropagation();
      togglePin(key);
    };
    actions.append(pin);
    if (canFullscreen) {
      const full = el("button", "tile-full");
      full.type = "button";
      full.append(icon("full"));
      full.onclick = (e) => {
        e.stopPropagation();
        toggleFullscreen(tile);
      };
      actions.append(full);
    }
    tile.append(actions);
    tile.ondblclick = () => togglePin(key);
  }
  return tile;
}

/** Element full screen works in desktop browsers and Android; not on iPhone. */
const canFullscreen = !!(document.fullscreenEnabled || document.webkitFullscreenEnabled);

function fullscreenElement() {
  return document.fullscreenElement ?? document.webkitFullscreenElement ?? null;
}

async function toggleFullscreen(tile) {
  try {
    if (fullscreenElement() === tile) {
      await (document.exitFullscreen ?? document.webkitExitFullscreen).call(document);
    } else {
      await (tile.requestFullscreen ?? tile.webkitRequestFullscreen).call(tile);
    }
  } catch (e) {
    toast(`Could not go full screen: ${describe(e)}`);
  }
}

function syncFullscreenButtons() {
  const full = fullscreenElement();
  for (const b of document.querySelectorAll(".tile-full")) {
    const tile = b.closest(".tile");
    const on = full === tile;
    const name = tile.querySelector(".tile-name").textContent;
    b.classList.toggle("on", on);
    b.setAttribute("aria-label", on ? `Exit full screen` : `Full screen ${name}`);
    b.title = on ? "Exit full screen" : "Full screen";
  }
}
document.addEventListener("fullscreenchange", syncFullscreenButtons);
document.addEventListener("webkitfullscreenchange", syncFullscreenButtons);

function setTile(tile, { name, label, id, mic, hand, hasVideo, speaking = false }) {
  tile.querySelector(".avatar span").textContent = initials(name);
  tile.style.setProperty("--hue", hue(id));
  tile.querySelector(".tile-name").textContent = label;
  tile.querySelector(".muted-icon").style.display = mic ? "none" : "";
  tile.classList.toggle("hand", !!hand);
  tile.classList.toggle("has-video", !!hasVideo);
  tile.classList.toggle("speaking", speaking);
  syncPinButton(tile);
  if (tile.querySelector(".tile-full")) syncFullscreenButtons();
}

function syncPinButton(tile) {
  const pin = tile.querySelector(".tile-pin");
  if (!pin) return;
  const pinned = call.pinned === tile.dataset.key;
  const label = tile.querySelector(".tile-name").textContent;
  pin.setAttribute("aria-label", pinned ? `Restore ${label}` : `Maximise ${label}`);
  pin.title = pinned ? "Restore" : "Maximise";
  pin.classList.toggle("on", pinned);
}

function ensureSelfTile() {
  if (selfTile) return;
  selfTile = makeTile("self", { video: true });
  selfTile.classList.add("self");
  $("self-view").append(selfTile);
  showLocalVideo();
}

function togglePin(key) {
  call.pinned = call.pinned === key ? null : key;
  for (const t of document.querySelectorAll(".tile")) syncPinButton(t);
  layout();
}

/** Everyone else's tiles, in order: shared screens, then people by when they joined. */
function allTiles() {
  const screens = [];
  const people = [];
  for (const p of [...call.peers.values()].sort((a, b) => (a.info.joinedAt ?? 0) - (b.info.joinedAt ?? 0))) {
    if (p.screenTile) screens.push(p.screenTile);
    people.push(p.tile);
  }
  return { screens, people: people.filter(Boolean) };
}

/**
 * Your own camera, and your shared screen, sit small in the bottom right
 * corner. The main view holds everyone else: a grid sized so their tiles are
 * as large as the space allows, or, when a screen is shared or a tile is
 * maximised, that one on the stage and the rest in a strip beside it.
 */
function layout() {
  if (view !== "call") return;
  const corner = $("self-view");
  const own = [selfScreenTile, selfTile].filter(Boolean);
  own.forEach((t, i) => {
    if (corner.children[i] !== t) corner.insertBefore(t, corner.children[i] ?? null);
  });
  corner.classList.toggle("sharing", !!selfScreenTile);
  const { screens, people } = allTiles();
  const tiles = [...screens, ...people];
  let spotTile = tiles.find((t) => t.dataset.key === call.pinned) ?? null;
  if (!spotTile && call.pinned) call.pinned = null;
  spotTile ??= screens[0] ?? null;
  if (spotTile && tiles.length === 1) spotTile = null;
  $("stage-empty").hidden = tiles.length > 0;
  const stage = $("stage");
  const spot = $("spot");
  const grid = $("grid");
  stage.classList.toggle("presenting", !!spotTile);
  spot.hidden = !spotTile;
  if (spotTile && spotTile.parentElement !== spot) spot.replaceChildren(spotTile);
  if (!spotTile) spot.replaceChildren();
  const rest = tiles.filter((t) => t !== spotTile);
  // Re-append only what moved, so playing videos are not interrupted.
  rest.forEach((t, i) => {
    if (grid.children[i] !== t) grid.insertBefore(t, grid.children[i] ?? null);
  });
  while (grid.children.length > rest.length) grid.lastElementChild.remove();
  grid.dataset.count = String(rest.length);
  for (const t of tiles) syncPinButton(t);
  sizeGrid();
}

function sizeGrid() {
  const grid = $("grid");
  const stage = $("stage");
  const n = grid.children.length;
  if (!n) return;
  if (stage.classList.contains("presenting")) {
    grid.style.removeProperty("--tile-w");
    grid.style.removeProperty("--tile-h");
    return;
  }
  const fit = fitTiles(n, grid.clientWidth, grid.clientHeight, parseFloat(getComputedStyle(grid).columnGap) || 10);
  if (!fit) return;
  grid.style.setProperty("--tile-w", `${fit.w}px`);
  grid.style.setProperty("--tile-h", `${fit.h}px`);
}

new ResizeObserver(() => sizeGrid()).observe($("grid"));

// Room for the corner view at the end of the strip beside a maximised tile.
new ResizeObserver(() => {
  const corner = $("self-view");
  $("stage").style.setProperty("--corner-w", `${corner.offsetWidth}px`);
  $("stage").style.setProperty("--corner-h", `${corner.offsetHeight}px`);
}).observe($("self-view"));

$("self-view-toggle").onclick = () => {
  const small = $("self-view").classList.toggle("tucked");
  $("self-view-toggle").setAttribute("aria-label", small ? "Show your video" : "Hide your video");
  $("self-view-toggle").setAttribute("aria-expanded", String(!small));
};
$("empty-copy").onclick = async () => {
  await copyLink();
  $("empty-copy").lastChild.textContent = "Copied";
  setTimeout(() => ($("empty-copy").lastChild.textContent = "Copy invite link"), 1500);
};

// ---------------------------------------------------------------------
// Other people
// ---------------------------------------------------------------------

class Peer {
  constructor(info) {
    this.info = info;
    this.tile = makeTile(info.id);
    this.canvas = this.tile.querySelector("canvas");
    this.screenTile = null;
    this.subs = { audio: null, video: null, screen: null };
    this.playout = new Playout();
    this.shown = { video: false, screen: false };
  }
}

function upsertPeer(info, isNew) {
  let p = call.peers.get(info.id);
  const was = p?.info;
  if (!p) {
    p = new Peer(info);
    call.peers.set(info.id, p);
    p.tile.classList.add("entering");
    setTimeout(() => p.tile.classList.remove("entering"), 400);
  }
  p.info = info;
  if (was && !was.hand && info.hand) toast(`${info.name} raised their hand`, "hand");
  syncPeerMedia(p);
  renderPeer(p);
  renderPeople();
  layout();
  if (isNew) $("people-count").classList.add("bump");
}

function renderPeer(p) {
  setTile(p.tile, {
    name: p.info.name,
    label: p.info.name,
    id: p.info.id,
    mic: p.info.mic,
    hand: p.info.hand,
    hasVideo: p.info.cam && p.shown.video && !!p.subs.video,
  });
  if (p.screenTile) {
    setTile(p.screenTile, {
      name: p.info.name,
      label: `${p.info.name}'s screen`,
      id: p.info.id,
      mic: true,
      hand: false,
      hasVideo: p.shown.screen && !!p.subs.screen,
    });
    p.screenTile.classList.toggle("loading", !p.shown.screen);
  }
}

function removePeer(id, animate) {
  const p = call.peers.get(id);
  if (!p) return;
  call.peers.delete(id);
  for (const track of TRACKS) stopSub(p, track);
  const remove = () => {
    p.tile.remove();
    p.screenTile?.remove();
    layout();
  };
  if (animate) {
    p.tile.classList.add("leaving");
    setTimeout(remove, 220);
  } else remove();
  renderPeople();
}

// ---------------------------------------------------------------------
// Media over MoQ
// ---------------------------------------------------------------------

const moq = { session: null, starting: null, announced: null, lastRun: 0, note: "" };
/** Your published tracks by name: { run, pub, live }. */
const pubs = { audio: null, video: null, screen: null };
const TRACK_LABEL = { audio: "microphone", video: "camera", screen: "screen" };

function mediaNote(text) {
  moq.note = text;
  banner(text || null);
}

/** A run number for a track: the clock time, and always above the last. */
function newRun() {
  moq.lastRun = Math.max(Date.now(), moq.lastRun + 1);
  return moq.lastRun;
}

async function startMedia() {
  if (!supported.media) return mediaNote("");
  if (!call.relay || !call.prefix) return;
  if (moq.session || moq.starting || call.leaving) return;
  moq.starting = (async () => {
    const session = await MoqSession.connect(call.relay, { implementation: "moqqy-meet/0.1" });
    if (call.leaving) return session.close(0, "left");
    // Your namespace inside the meeting's, held for the whole session.
    moq.announced = await session.publishNamespace(call.prefix);
    moq.session = session;
    session.closed.then((reason) => mediaLost(session, reason));
    const jobs = [];
    if (local.mic) jobs.push(publishSafely("audio", local.mic));
    if (local.camOn && local.cam) jobs.push(publishSafely("video", local.cam));
    if (local.screen) jobs.push(publishSafely("screen", local.screen));
    for (const p of call.peers.values()) syncPeerMedia(p);
    await Promise.all(jobs);
    if (moq.note) mediaNote("");
  })();
  try {
    await moq.starting;
  } catch (e) {
    console.warn("media", e);
    moq.session?.close(0, "retry");
    moq.session = null;
    mediaNote(`Video could not connect (${describe(e)}). Trying again…`);
    moq.starting = null;
    await sleep(4000);
    return startMedia();
  } finally {
    moq.starting = null;
  }
}

function dropMedia() {
  moq.session = null;
  moq.announced = null;
  for (const track of TRACKS) pubs[track] = null;
  for (const p of call.peers.values()) for (const track of TRACKS) stopSub(p, track);
}

function mediaLost(session, reason) {
  if (moq.session !== session || call.leaving) return;
  console.warn("media session closed:", reason);
  dropMedia();
  sendMedia();
  mediaNote("Video connection lost. Reconnecting…");
  setTimeout(() => startMedia(), 1500);
}

/** After the room gave you a new namespace: announce it and publish again. */
async function restartMedia() {
  const session = moq.session;
  dropMedia();
  session?.close(0, "restart");
  await startMedia();
}

async function publish(track, source) {
  const session = moq.session;
  if (!session || !source) return;
  // The same track name again: ending the old run frees the name at once.
  const old = pubs[track];
  pubs[track] = null;
  if (old) retire(old);
  const run = newRun();
  const options = { track, firstGroup: run };
  const pub =
    track === "audio"
      ? new AudioPublisher(session, call.prefix, options)
      : new VideoPublisher(session, call.prefix, { ...(track === "screen" ? SCREEN : CAM), ...options });
  const entry = { run, pub, live: false };
  pubs[track] = entry;
  pub.onerror = (e) => {
    if (pubs[track] !== entry) return;
    toast(`Your ${TRACK_LABEL[track]} stopped sending: ${describe(e)}`);
    unpublish(track);
  };
  try {
    await pub.start(source);
  } catch (e) {
    if (pubs[track] === entry) pubs[track] = null;
    pub.stop().catch(() => {});
    throw e;
  }
  if (pubs[track] !== entry) return; // switched off or replaced while starting
  entry.live = true;
  sendMedia();
}

async function publishSafely(track, source) {
  try {
    await publish(track, source);
  } catch (e) {
    console.warn(`publish ${track}`, e);
    toast(`Could not send your ${TRACK_LABEL[track]}: ${describe(e)}`);
  }
}

function retire(entry) {
  return entry.pub.stop().catch(() => {});
}

function unpublish(track) {
  const entry = pubs[track];
  pubs[track] = null;
  if (entry?.live) sendMedia();
  if (entry) retire(entry);
}

/** A person's namespace in the meeting. */
function peerNamespace(p) {
  return `${call.namespace}/${p.info.id}`;
}

/** Subscribes to the tracks a person publishes now, and drops the ones they stopped. */
function syncPeerMedia(p) {
  // A screen tile shows while they share, even before its first picture.
  const sharing = !!p.info.media?.screen;
  if (sharing && !p.screenTile) {
    p.screenTile = makeTile(`screen-${p.info.id}`, { screen: true });
    p.screenTile.classList.add("entering");
    setTimeout(() => p.screenTile?.classList.remove("entering"), 400);
    toast(`${p.info.name} is sharing their screen`);
  } else if (!sharing && p.screenTile) {
    if (call.pinned === p.screenTile.dataset.key) call.pinned = null;
    p.screenTile.remove();
    p.screenTile = null;
  }
  for (const track of TRACKS) {
    const want = moq.session ? (p.info.media?.[track] ?? null) : null;
    const have = p.subs[track];
    if ((have?.run ?? null) === want) continue;
    if (have) stopSub(p, track);
    if (want) startSub(p, track, want);
  }
}

async function startSub(p, track, run) {
  const entry = { run, player: null, stopped: false };
  p.subs[track] = entry;
  const session = moq.session;
  const ns = peerNamespace(p);
  for (let attempt = 0; ; attempt++) {
    if (entry.stopped || moq.session !== session || p.subs[track] !== entry) return;
    let player;
    try {
      if (track === "audio") {
        player = new AudioPlayer({ playout: p.playout });
      } else {
        const canvas = track === "video" ? p.canvas : p.screenTile?.querySelector("canvas");
        if (!canvas) return;
        player = new VideoPlayer(canvas, { playout: track === "video" ? p.playout : null });
        player.onframe = () => {
          if (p.shown[track] || p.subs[track] !== entry) return;
          p.shown[track] = true;
          renderPeer(p);
        };
      }
      const sub = await player.play(session, ns, track);
      if (entry.stopped || p.subs[track] !== entry) {
        player.stop().catch(() => {});
        return;
      }
      entry.player = player;
      sub.done.then(() => {
        player.stop().catch(() => {});
        if (p.subs[track] !== entry) return;
        entry.player = null;
        p.shown[track] = false;
        renderPeer(p);
      });
      return;
    } catch (e) {
      player?.stop().catch(() => {});
      // The relay may not have the track yet: try again for a while.
      if (attempt >= 14) return console.warn(`subscribe ${ns} ${track}`, e);
      await sleep(Math.min(250 * 2 ** attempt, 3000));
    }
  }
}

function stopSub(p, track) {
  const entry = p.subs[track];
  p.subs[track] = null;
  if (!entry) return;
  entry.stopped = true;
  entry.player?.stop().catch(() => {});
  if (track !== "audio") {
    p.shown[track] = false;
    if (call.peers.has(p.info.id)) renderPeer(p);
  }
}

// ---------------------------------------------------------------------
// Your own controls
// ---------------------------------------------------------------------

function syncLocal() {
  const micOn = local.micOn && !!local.mic;
  const camOn = local.camOn && !!local.cam;
  const mic = $("ctl-mic");
  mic.setAttribute("aria-pressed", String(micOn));
  mic.classList.toggle("off", !micOn);
  setIcon(mic, micOn ? "mic" : "mic-off");
  mic.querySelector("span").textContent = micOn ? "Mute" : "Unmute";
  const cam = $("ctl-cam");
  cam.setAttribute("aria-pressed", String(camOn));
  cam.classList.toggle("off", !camOn);
  setIcon(cam, camOn ? "cam" : "cam-off");
  cam.querySelector("span").textContent = camOn ? "Stop video" : "Start video";
  const screen = $("ctl-screen");
  screen.hidden = !supported.screen || !supported.media;
  screen.setAttribute("aria-pressed", String(!!local.screen));
  screen.classList.toggle("active", !!local.screen);
  screen.querySelector("span").textContent = local.screen ? "Stop sharing" : "Share";
  const hand = $("ctl-hand");
  hand.setAttribute("aria-pressed", String(!!call.self?.hand));
  hand.classList.toggle("active", !!call.self?.hand);
  hand.querySelector("span").textContent = call.self?.hand ? "Lower" : "Raise";
  if (selfTile) {
    setTile(selfTile, { name: call.self?.name ?? "You", label: "You", id: call.self?.id ?? "self", mic: micOn, hand: call.self?.hand, hasVideo: camOn });
  }
  if (selfScreenTile) {
    setTile(selfScreenTile, { name: call.self?.name ?? "You", label: "Your screen", id: call.self?.id ?? "self", mic: true, hand: false, hasVideo: true });
  }
  renderPeople();
}

async function toggleMic() {
  if (!local.mic) {
    local.micOn = true;
    await openDevices();
    if (!local.mic) {
      toast(local.micError || "The microphone could not be opened.");
      return syncLocal();
    }
    await publishSafely("audio", local.mic);
  } else {
    local.micOn = !local.micOn;
    local.mic.enabled = local.micOn;
  }
  store.set("mic", local.micOn ? "on" : "off");
  sendUpdate({ mic: local.micOn && !!local.mic });
}

async function toggleCam() {
  const button = $("ctl-cam");
  button.disabled = true;
  try {
    if (local.camOn && local.cam) {
      local.camOn = false;
      sendUpdate({ cam: false });
      unpublish("video");
      local.cam.stop();
      local.cam = null;
      showLocalVideo();
    } else {
      local.camOn = true;
      local.camError = "";
      await openDevices();
      if (!local.cam) {
        toast(local.camError || "The camera could not be opened.");
        local.camOn = false;
        return syncLocal();
      }
      showLocalVideo();
      sendUpdate({ cam: true });
      await publishSafely("video", local.cam);
    }
    store.set("cam", local.camOn ? "on" : "off");
    syncLocal();
  } finally {
    button.disabled = false;
  }
}

async function toggleScreen() {
  if (local.screen) return stopScreen();
  let stream;
  try {
    stream = await navigator.mediaDevices.getDisplayMedia({ video: { frameRate: { ideal: 15, max: 30 } }, audio: false });
  } catch (e) {
    if (e?.name !== "NotAllowedError") toast(`Could not share your screen: ${describe(e)}`);
    return;
  }
  const [track] = stream.getVideoTracks();
  track.contentHint = "detail";
  local.screen = track;
  track.onended = () => stopScreen();
  selfScreenTile = makeTile("screen-self", { video: true, screen: true });
  selfScreenTile.classList.add("self-screen");
  selfScreenTile.querySelector("video").srcObject = stream;
  syncLocal();
  layout();
  await publishSafely("screen", track);
}

function stopScreen() {
  if (!local.screen) return;
  local.screen.onended = null;
  local.screen.stop();
  local.screen = null;
  unpublish("screen");
  if (call.pinned === "screen-self") call.pinned = null;
  selfScreenTile?.remove();
  selfScreenTile = null;
  syncLocal();
  layout();
}

function toggleHand() {
  sendUpdate({ hand: !call.self.hand });
}

$("ctl-mic").onclick = () => toggleMic();
$("ctl-cam").onclick = () => toggleCam();
$("ctl-screen").onclick = () => toggleScreen();
$("ctl-hand").onclick = () => toggleHand();
$("ctl-leave").onclick = () => leave();
$("ctl-settings").onclick = async () => {
  await listDevices($("dev-camera"), $("dev-mic"));
  $("devices").showModal();
};
$("dev-camera").onchange = async (e) => {
  try {
    if (local.camOn) await switchCamera(e.target.value);
    else {
      local.camId = e.target.value;
      store.set("camId", local.camId);
    }
  } catch (err) {
    toast(`Could not switch camera: ${describe(err)}`);
  }
  syncLocal();
};
$("dev-mic").onchange = async (e) => {
  try {
    await switchMicrophone(e.target.value);
  } catch (err) {
    toast(`Could not switch microphone: ${describe(err)}`);
  }
  syncLocal();
};

document.addEventListener("keydown", (e) => {
  if (view !== "call" || !(e.ctrlKey || e.metaKey) || e.altKey || e.shiftKey) return;
  const key = e.key.toLowerCase();
  if (key === "d") {
    e.preventDefault();
    toggleMic();
  } else if (key === "e") {
    e.preventDefault();
    toggleCam();
  }
});

async function copyLink() {
  const link = `${location.origin}/meet/${code}`;
  try {
    await navigator.clipboard.writeText(link);
    toast("Meeting link copied");
  } catch {
    toast(link);
  }
}

$("call-code").onclick = copyLink;
$("people-copy").onclick = copyLink;

function showReady() {
  const card = $("ready");
  $("ready-link").textContent = `${location.host}/meet/${code}`;
  card.hidden = false;
  $("ready-copy").onclick = async () => {
    await copyLink();
    $("ready-copy").textContent = "Copied";
    setTimeout(() => ($("ready-copy").textContent = "Copy"), 1500);
  };
  $("ready-close").onclick = () => (card.hidden = true);
}

function stopEverything() {
  clearInterval(clockTimer);
  clearInterval(pingTimer);
  for (const track of Object.keys(pubs)) if (pubs[track]) retire(pubs[track]);
  const session = moq.session;
  dropMedia();
  session?.close(0, "left");
  for (const t of [local.cam, local.mic, local.screen]) t?.stop();
  local.cam = local.mic = local.screen = null;
}

function leave() {
  call.leaving = true;
  call.ws?.close(1000, "left");
  stopEverything();
  ending("You left the meeting", `Meeting ${code}. Rejoin, or share the link so others can still use it.`, { rejoin: true });
}

function endCall(title, text, rejoin = false) {
  call.leaving = true;
  call.ws?.close(1000, "ended");
  stopEverything();
  ending(title, text, { rejoin });
}

$("end-rejoin").onclick = () => location.reload();
addEventListener("pagehide", () => {
  if (call.joined && !call.leaving) call.ws?.close(1000, "page closed");
});

// ---------------------------------------------------------------------
// Chat and people
// ---------------------------------------------------------------------

function openPanel(which) {
  if (call.panel === which) which = null;
  call.panel = which;
  $("panel").hidden = !which;
  document.body.classList.toggle("panel-open", !!which);
  $("ctl-chat").setAttribute("aria-pressed", String(which === "chat"));
  $("ctl-people").setAttribute("aria-pressed", String(which === "people"));
  if (!which) return requestAnimationFrame(sizeGrid);
  for (const t of ["chat", "people"]) {
    $(`tab-${t}`).setAttribute("aria-selected", String(t === which));
    $(`tab-${t}`).tabIndex = t === which ? 0 : -1;
    $(`panel-${t}`).hidden = t !== which;
  }
  if (which === "chat") {
    call.unread = 0;
    renderUnread();
    scrollChat(true);
    if (matchMedia("(pointer: fine)").matches) $("chat-input").focus();
  }
  requestAnimationFrame(sizeGrid);
}

$("ctl-chat").onclick = () => openPanel("chat");
$("ctl-people").onclick = () => openPanel("people");
$("tab-chat").onclick = () => openPanel("chat");
$("tab-people").onclick = () => openPanel("people");
$("panel-close").onclick = () => openPanel(null);
document.addEventListener("keydown", (e) => {
  if (e.key !== "Escape" || $("devices").open || fullscreenElement()) return;
  if (call.panel) openPanel(null);
  else if (view === "call" && call.pinned) togglePin(call.pinned);
});

function renderUnread() {
  const badge = $("chat-badge");
  badge.hidden = call.unread === 0;
  badge.textContent = call.unread > 9 ? "9+" : String(call.unread);
}

/** Text with web links made clickable. */
function linkify(text) {
  const out = document.createDocumentFragment();
  const re = /\bhttps?:\/\/[^\s<>"']+[^\s<>"'.,;:!?)\]]/g;
  let last = 0;
  for (const m of text.matchAll(re)) {
    out.append(text.slice(last, m.index));
    const a = el("a", "", m[0]);
    a.href = m[0];
    a.target = "_blank";
    a.rel = "noopener noreferrer nofollow";
    out.append(a);
    last = m.index + m[0].length;
  }
  out.append(text.slice(last));
  return out;
}

function chatItem(m, previous) {
  if (m.kind === "join" || m.kind === "leave") {
    const li = el("li", `msg system ${m.kind}`);
    const you = m.from === call.self?.id;
    li.append(el("span", "", `${you ? "You" : m.name} ${m.kind === "join" ? "joined" : "left"}`));
    const time = el("time", "", new Date(m.at).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" }));
    time.dateTime = new Date(m.at).toISOString();
    li.append(time);
    return li;
  }
  const mine = m.from === call.self?.id;
  const li = el("li", `msg${mine ? " mine" : ""}`);
  const grouped = previous && (previous.kind ?? "text") === "text" && previous.from === m.from && m.at - previous.at < 120_000;
  if (!grouped) {
    const head = el("div", "msg-head");
    head.append(el("b", "", mine ? "You" : m.name));
    const time = el("time", "", new Date(m.at).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" }));
    time.dateTime = new Date(m.at).toISOString();
    head.append(time);
    li.append(head);
  } else li.classList.add("grouped");
  const body = el("p", "msg-text");
  body.append(linkify(m.text));
  li.append(body);
  return li;
}

function setChat(messages) {
  call.chat = [];
  call.chatIds = new Set();
  $("chat-list").replaceChildren();
  for (const m of messages) addChat(m, false);
  scrollChat(true);
}

function addChat(m, live) {
  if (call.chatIds.has(m.id)) return;
  call.chatIds.add(m.id);
  const list = $("chat-list");
  const nearBottom = list.scrollHeight - list.scrollTop - list.clientHeight < 80;
  list.append(chatItem(m, call.chat[call.chat.length - 1]));
  call.chat.push(m);
  $("chat-empty").hidden = call.chat.length > 0;
  if (nearBottom || m.from === call.self?.id) scrollChat();
  if (live && m.from !== call.self?.id && (m.kind === "join" || m.kind === "leave")) {
    toast(`${m.name} ${m.kind === "join" ? "joined" : "left"}`);
    return;
  }
  if (live && m.from !== call.self?.id && call.panel !== "chat") {
    call.unread++;
    renderUnread();
    toast(`${m.name}: ${m.text.length > 90 ? `${m.text.slice(0, 90)}…` : m.text}`, "chat", () => openPanel("chat"));
  }
}

function scrollChat(instant = false) {
  const list = $("chat-list");
  list.scrollTo({ top: list.scrollHeight, behavior: instant ? "instant" : "smooth" });
}

const input = $("chat-input");
function growInput() {
  input.style.height = "auto";
  input.style.height = `${Math.min(input.scrollHeight, 140)}px`;
}
input.oninput = growInput;
input.onkeydown = (e) => {
  if (e.key === "Enter" && !e.shiftKey && !e.isComposing) {
    e.preventDefault();
    $("chat-form").requestSubmit();
  }
};
$("chat-form").onsubmit = (e) => {
  e.preventDefault();
  const text = input.value.trim();
  if (!text) return;
  if (!send({ type: "chat", text })) return toast("Not connected. Your message was not sent.");
  input.value = "";
  growInput();
};

function renderPeople() {
  const list = $("people-list");
  const people = [];
  if (call.self) people.push({ ...call.self, mic: local.micOn && !!local.mic, cam: local.camOn && !!local.cam, you: true });
  for (const p of call.peers.values()) people.push(p.info);
  $("people-count").textContent = String(people.length);
  list.replaceChildren(
    ...people.map((p) => {
      const li = el("li", "person");
      const avatar = el("div", "avatar sm");
      avatar.style.setProperty("--hue", hue(p.id ?? "self"));
      avatar.append(el("span", "", initials(p.name)));
      const name = el("span", "person-name", p.name);
      if (p.you) name.append(el("small", "", " (you)"));
      const state = el("span", "person-state");
      if (p.hand) state.append(Object.assign(icon("hand"), { classList: "hand" }));
      if (p.media?.screen) state.append(icon("screen"));
      state.append(icon(p.cam ? "cam" : "cam-off"), icon(p.mic ? "mic" : "mic-off"));
      for (const s of state.querySelectorAll("svg")) {
        const use = s.querySelector("use").getAttribute("href");
        if (use.endsWith("-off")) s.classList.add("off");
      }
      li.append(avatar, name, state);
      return li;
    }),
  );
}

// ---------------------------------------------------------------------
// Toasts
// ---------------------------------------------------------------------

function toast(text, kind = "", onclick = null) {
  const box = $("toasts");
  const t = el(onclick ? "button" : "div", `toast${kind ? ` ${kind}` : ""}`);
  if (onclick) {
    t.type = "button";
    t.onclick = () => {
      onclick();
      t.remove();
    };
  }
  if (kind === "hand") t.append(icon("hand"));
  if (kind === "chat") t.append(icon("chat"));
  t.append(el("span", "", text));
  box.append(t);
  while (box.children.length > 4) box.firstElementChild.remove();
  setTimeout(() => t.classList.add("out"), 4200);
  setTimeout(() => t.remove(), 4600);
}

// ---------------------------------------------------------------------
// State, for the browser end-to-end test (e2e/meet.mjs)
// ---------------------------------------------------------------------

window.moqqyMeet = {
  state: () => ({
    view,
    code,
    config,
    supported,
    connected: call.ws?.readyState === WebSocket.OPEN && call.welcomed,
    self: call.self ? { ...call.self } : null,
    media: !!moq.session,
    mediaNote: moq.note,
    namespace: call.prefix,
    sending: Object.fromEntries(
      Object.entries(pubs)
        .filter(([, e]) => e?.live)
        .map(([track, e]) => [track, { run: e.run, ...e.pub.stats }]),
    ),
    peers: [...call.peers.values()].map((p) => ({
      ...p.info,
      video: p.subs.video?.player ? { ...p.subs.video.player.stats } : null,
      audio: p.subs.audio?.player ? { ...p.subs.audio.player.stats, state: p.subs.audio.player.state } : null,
      screen: p.subs.screen?.player ? { ...p.subs.screen.player.stats } : null,
      shown: { ...p.shown },
    })),
    chat: call.chat.map((m) => ({ kind: m.kind ?? "text", name: m.name, text: m.text, from: m.from })),
    layout: {
      presenting: $("stage").classList.contains("presenting"),
      tiles: document.querySelectorAll("#view-call .tile").length,
      main: [...document.querySelectorAll("#spot .tile, #grid .tile")].map((t) => t.dataset.key),
      corner: [...document.querySelectorAll("#self-view .tile")].map((t) => t.dataset.key),
      empty: !$("stage-empty").hidden,
      tileWidth: $("grid").style.getPropertyValue("--tile-w"),
      tileHeight: $("grid").style.getPropertyValue("--tile-h"),
      stage: { w: $("grid").clientWidth, h: $("grid").clientHeight },
      window: { w: innerWidth, h: innerHeight },
    },
    setupStatus: $("setup-status").textContent,
    endTitle: $("end-title").textContent,
  }),
};

// ---------------------------------------------------------------------
// Start-up
// ---------------------------------------------------------------------

$("home-new").onclick = () => {
  creating = true;
  code = null;
  enterSetup();
};

$("home-join").onsubmit = (e) => {
  e.preventDefault();
  const typed = parseCode($("home-code").value);
  if (!typed) {
    setStatus($("home-status"), "That doesn't look like a meeting code. Codes are nine letters, like kfr-tmb-wad.", true);
    return $("home-code").focus();
  }
  location.assign(`/meet/${typed}`);
};

$("home-code").oninput = () => setStatus($("home-status"), "");

async function init() {
  await loadConfig();
  const path = location.pathname.replace(/\/+$/, "");
  const fromPath = path.startsWith("/meet/") ? parseCode(path.slice(6)) : null;
  if (!fromPath) {
    show("home");
    if (!config.rooms) {
      $("home-new").disabled = true;
      setStatus($("home-status"), "Meetings are not available on this server.", true);
    } else if (!config.create) {
      $("home-new").disabled = true;
      setStatus($("home-status"), "Creating meetings is not set up on this server yet. You can still join one with its code.");
    }
    return;
  }
  code = fromPath;
  if (location.pathname !== `/meet/${code}`) history.replaceState(null, "", `/meet/${code}`);
  let info = null;
  try {
    const r = await fetch(`/api/meet/${code}`);
    info = await r.json();
  } catch {
    // Handled below.
  }
  if (!info?.exists) {
    return ending(
      info ? "Meeting not found" : "Meetings are not available",
      info
        ? `There is no meeting ${code}. Check the code, or start a new meeting.`
        : "This server could not be reached. Check your connection and try again.",
    );
  }
  enterSetup();
}

init();
