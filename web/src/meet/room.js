// A Room: one video call, from one person's side.
//
//   const room = new Room({ url: "/api/meet/kfr-tmb-wad/ws", name: "Ada" });
//   room.on("participantJoined", (p) => ...);
//   room.on("trackPublished", (track, p) => track.kind !== "audio" && grid.append(track.attach()));
//   await room.join();
//   await room.localParticipant.setCameraEnabled(true);
//
// How a call works: signalling goes over one WebSocket to the room's server
// (who is in the call, their name, camera, microphone and raised hand,
// which tracks they publish, the chat). Pictures and sound go over Media
// over QUIC through a relay, under these names:
//
//   room namespace          <prefix>/<room>, given by the server
//   each person's namespace <prefix>/<room>/<person>
//   their tracks            audio (Opus), video (camera), screen
//
// Each person opens one MoQ session, announces their own namespace and
// publishes the tracks that are on; everyone subscribes to the others'
// tracks as the room lists them. Turning a camera off ends the video track
// (the camera light goes off); turning it on publishes it again as a new
// run whose group ids start at the clock time, above any earlier run's.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { withDeadline, connectionTimeout } from "../deadline.js";
import { Emitter } from "./emitter.js";
import { AUDIO_ENCODING, CAMERA_ENCODING, SCREEN_ENCODING, defaultMedia, isMediaSupported } from "./media.js";
import { openCamera, openMicrophone, openScreen } from "./devices.js";
import { LocalParticipant, RemoteParticipant } from "./participant.js";
import { LIMITS, PROTOCOL_VERSION, TRACKS, cleanText } from "./protocol.js";
import { LocalTrack } from "./tracks.js";
import { Signaling } from "./signaling.js";
import { RateMeter } from "./stats.js";

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const IMPLEMENTATION = "moqqy-meet/1";

/**
 * Opens a MoQ session to the call's relay before joining: a real check that
 * this browser and network can reach it, and a head start for the call.
 * Hand the result to a Room as its `relaySession` option and the Room uses
 * this session in place of opening its own, if it is still open by then.
 *
 *   const relay = openRelaySession(info.relay);   // info from GET /api/meet/<room>
 *   relay.ready.then(() => hideWarning(), () => showWarning());
 *   const room = new Room({ url, name, relaySession: relay });
 *
 * @param {string} url  the relay URL, as the room's info gives it
 * @param {object} [options]
 * @param {object} [options.media]  the same `media` option a Room takes (only `connect` is used)
 * @param {number} [options.timeoutMs]  how long to wait for the session, default 15000
 */
export function openRelaySession(url, { media, timeoutMs } = {}) {
  const connect = media?.connect ?? defaultMedia.connect;
  const relay = { url: String(url ?? ""), state: "connecting", error: null, session: null, ready: null, used: false };
  relay.ready = Promise.resolve().then(() => connect(relay.url, { implementation: IMPLEMENTATION, timeoutMs }));
  relay.ready.then(
    (session) => {
      relay.session = session;
      if (relay.state !== "closed") relay.state = "open";
      const ended = () => { relay.state = "closed"; };
      session.closed?.then?.(ended, ended);
    },
    (error) => { relay.state = "failed"; relay.error = error; },
  );
  /** Closes the session, unless a Room has taken it. */
  relay.close = () => {
    if (relay.used) return;
    relay.state = "closed";
    relay.ready.then((session) => session.close?.(0, "not used"), () => {});
  };
  return relay;
}

/** An error with a machine-readable reason, from join() and the error event. */
export class MeetError extends Error {
  constructor(reason, message, cause) {
    super(message, cause ? { cause } : undefined);
    this.name = "MeetError";
    this.reason = reason;
  }
}

const ENDED_TEXT = {
  "not-found": "This room does not exist.",
  forbidden: "The server did not allow joining this room.",
  removed: "You were removed from the room.",
  replaced: "This call was opened again on another connection.",
  full: "The room is full.",
  "closed-by-server": "The server ended the connection.",
  unreachable: "Could not reach the room's server.",
  left: "You left the room.",
};

/**
 * Events (listener arguments in brackets):
 *   connectionStateChanged (state)       "idle", "connecting", "connected", "reconnecting", "disconnected"
 *   disconnected (reason)                 the call is over: left, not-found, forbidden, removed, full, replaced, closed-by-server, unreachable
 *   mediaStateChanged (state)             "off", "connecting", "connected", "reconnecting", "failed", "unsupported"
 *                                         ("failed": the relay could not be reached; the Room keeps trying)
 *   participantJoined (participant)
 *   participantLeft (participant)
 *   participantUpdated (participant, changed)   changed: names of fields, like ["isCameraEnabled"],
 *                                         ["mediaState"] (their relay connection) or ["isAway"] (their room connection dropped)
 *   trackPublished (track, participant)   someone's track has a new run; it is being subscribed to
 *   trackStarted (track, participant)     the first picture was drawn, or the sound is playing
 *   trackUnpublished (track, participant) the run ended (camera off, left, connection lost)
 *   localTrackPublished (track)           your track is live for others
 *   localTrackUnpublished (track)
 *   message (message)                     a chat line: { id, at, kind: "text"|"join"|"leave", from, name, text }
 *   signal (data, participant)            app data sent with sendSignal()
 *   error (error)                         something failed that the Room got past (a device, a track, the media connection)
 */
export class Room extends Emitter {
  #signaling = null;
  #moq = { session: null, starting: null, lastRun: 0, announced: null, startedAt: -Infinity };
  #pubs = new Map(); // kind -> { run, pub, live, track }
  #leaving = false;
  #joinWaiters = [];
  #resumeToken = null; // from the welcome; proves a reconnect is this Room
  #unwatchNetwork = null;
  #deviceOps = { audio: 0, video: 0, screen: 0 };
  #networkTimer = null;
  #networkChangedAt = -Infinity;
  #mediaRetry = null;
  #connectTimeoutMs;
  #stallTimeoutMs;
  #mediaWatch = null;
  #mediaConnected = false; // media has connected at least once in this call
  #stallArmed = true; // a stall may restart media (once, until media arrives again)
  #awayTimers = new Map(); // id -> timer that drops someone away too long
  #relaySession = null; // opened before joining, until the first media start takes it
  #rates = new RateMeter(); // for getStats()
  #mediaConnectedAt = null; // performance.now() when the current media session connected

  /**
   * @param {object} options
   * @param {string|URL} options.url  the room's WebSocket URL (ws, wss, http or https; relative to the page is fine)
   * @param {string} [options.name]
   * @param {object} [options.metadata]  app data shown to everyone (JSON, at most 1 KB)
   * @param {object} [options.camera]  camera encoding: maxWidth, maxHeight, fps, bitrate, keyframeInterval
   * @param {object} [options.screen]  screen encoding, the same fields
   * @param {object} [options.audio]   microphone encoding: bitrate
   * @param {number} [options.maxReconnects]  failed connects in a row before giving up on joining (default 12)
   * @param {number} [options.reconnectForMs] once in the call, how long to keep trying to reconnect while the
   *                                           browser is online before giving up (default 10 minutes; offline time never counts)
   * @param {number} [options.mediaConnectTimeoutMs] media startup deadline, default 15000
   * @param {number} [options.mediaStallTimeoutMs] expected incoming media idle limit, default 15000
   * @param {object} [options.relaySession]  a session from openRelaySession(), used for media if it is still open
   *                                          and for the relay this room hands out
   * @param {object} [options.media]  replaces moqqy's media building blocks (see media.js), for tests or custom codecs
   * @param {Function} [options.WebSocket]
   * @param {MediaDevices} [options.mediaDevices]
   */
  constructor(options = {}) {
    super();
    if (!options.url) throw new TypeError("A Room needs the URL of its server.");
    this.options = options;
    this.#connectTimeoutMs = connectionTimeout(options.mediaConnectTimeoutMs);
    this.#stallTimeoutMs = connectionTimeout(options.mediaStallTimeoutMs);
    this.url = options.url;
    this.#relaySession = options.relaySession ?? null;
    this.media = { ...defaultMedia, ...(options.media ?? {}) };
    this.mediaSupported = isMediaSupported() || typeof options.media?.connect === "function";
    this.encoding = {
      video: { ...CAMERA_ENCODING, ...(options.camera ?? {}) },
      screen: { ...SCREEN_ENCODING, ...(options.screen ?? {}) },
      audio: { ...AUDIO_ENCODING, ...(options.audio ?? {}) },
    };
    this.localParticipant = new LocalParticipant(this, { name: options.name ?? "", metadata: options.metadata ?? {} });
    /** id -> RemoteParticipant */
    this.participants = new Map();
    /** The chat, oldest first (the last 200 lines when you joined, and every line since). */
    this.messages = [];
    this.roomId = null;
    this.namespace = null;
    this.connectionState = "idle";
    this.mediaState = this.mediaSupported ? "off" : "unsupported";
    this.localParticipant.mediaState = this.mediaState;
    /** Failed media connects in a row; 0 once one works. */
    this.mediaFailures = 0;
    /** Why the last media connect failed, or null. */
    this.mediaError = null;
    this.relay = null;
    this.prefix = null;
    /** Times media connected again after it had connected in this call. */
    this.mediaReconnects = 0;
  }

  // --- Statistics ------------------------------------------------------------

  /**
   * What a stats view shows: the relay connection, what you send and what
   * you receive from each person. Rates (bits and frames per second, recent
   * loss) are since the previous call, so call it on a timer, about once a
   * second; on the first call they are null. Fields a browser or a custom
   * media implementation does not report are null.
   */
  async getStats() {
    const now = performance.now();
    const session = this.#moq.session;
    const net = session && typeof session.getStats === "function" ? await session.getStats().catch(() => null) : null;
    let relayHost = null;
    try {
      relayHost = this.relay ? new URL(this.relay).host : null;
    } catch {
      relayHost = null;
    }
    const netRates = net ? this.#rates.rates(session, { sent: net.packetsSent, lost: net.packetsLost }, now) : {};
    const recentLoss = netRates.sent > 0 && netRates.lost !== null ? netRates.lost / netRates.sent : netRates.sent === 0 ? 0 : null;
    const connection = {
      state: this.mediaState,
      relayUrl: this.relay,
      relayHost,
      draft: "draft-18",
      transport: session ? "WebTransport" : null,
      relaySoftware: session?.peerImplementation ?? null,
      connectedForMs: this.#mediaConnectedAt === null ? null : Math.round(now - this.#mediaConnectedAt),
      reconnects: this.mediaReconnects,
      rttMs: net?.rttMs ?? null,
      minRttMs: net?.minRttMs ?? null,
      packetsSent: net?.packetsSent ?? null,
      packetsLost: net?.packetsLost ?? null,
      lossRate: net?.packetsSent > 0 && net?.packetsLost !== null ? net.packetsLost / net.packetsSent : null,
      recentLossRate: recentLoss,
      sendRate: net?.sendRate ?? null,
      queuedBytes: net?.queuedBytes ?? session?.queuedBytes ?? null,
      droppedGroups: net?.droppedGroups ?? session?.droppedGroups ?? null,
    };
    const send = {};
    for (const [kind, entry] of this.#pubs) {
      if (!entry.live) continue;
      const st = entry.pub.stats ?? {};
      const r = this.#rates.rates(st, { bytes: st.bytes, frames: st.frames, dropped: st.dropped }, now);
      send[kind] = {
        codec: st.codec ?? null,
        width: st.width || null,
        height: st.height || null,
        fps: kind === "audio" ? null : r.frames,
        bitrate: r.bytes === null ? null : r.bytes * 8,
        frames: st.frames ?? null,
        dropped: st.dropped ?? null,
        droppedPerSecond: r.dropped,
        encodeQueue: st.encodeQueue ?? null,
      };
    }
    const receive = [];
    for (const p of this.participants.values()) {
      const tracks = {};
      for (const kind of TRACKS) {
        const track = p.tracks.get(kind);
        const st = track?.player?.stats;
        if (!track?.run || !st) continue;
        const r = this.#rates.rates(st, { bytes: st.bytes, frames: st.frames ?? st.played, received: st.received }, now);
        tracks[kind] = {
          state: track.state,
          codec: st.codec ?? null,
          width: st.width || null,
          height: st.height || null,
          fps: kind === "audio" ? null : (r.frames ?? st.fps ?? null),
          bitrate: r.bytes === null ? null : r.bytes * 8,
          delayMs: st.delayMs ?? null,
          lateGroups: st.lateGroups ?? null,
          skippedGroups: st.skippedGroups ?? null,
          late: st.late ?? null,
          dropped: st.dropped ?? null,
          freezes: st.freezes ?? null,
          freezeMs: st.freezeMs ?? null,
          buffered: st.buffered ?? null,
        };
      }
      receive.push({ id: p.id, name: p.name, tracks });
    }
    return { at: now, connection, send, receive };
  }

  // --- Joining and leaving -----------------------------------------------

  /** Joins the room. Resolves once in; rejects with a MeetError if the room cannot be joined. */
  join() {
    if (this.connectionState === "connected") return Promise.resolve();
    const joined = new Promise((resolve, reject) => this.#joinWaiters.push({ resolve, reject }));
    if (!this.#signaling) {
      this.#leaving = false;
      this.#mediaConnected = false;
      this.#stallArmed = true;
      this.mediaFailures = 0;
      this.mediaError = null;
      const s = new Signaling({
        url: this.url,
        WebSocket: this.options.WebSocket,
        maxFailures: this.options.maxReconnects ?? 12,
        giveUpMs: this.options.reconnectForMs ?? 10 * 60_000,
        hello: () => this.#hello(),
      });
      this.#signaling = s;
      s.on("state", (state) => this.#setConnectionState(state));
      s.on("welcome", (m) => this.#onWelcome(m));
      s.on("message", (m) => this.#onMessage(m));
      s.on("ended", (reason) => this.#onEnded(reason));
      s.connect();
      this.#watchNetwork();
    }
    return joined;
  }

  /**
   * When the network changes (Wi-Fi to mobile data, say), the WebSocket can
   * look open after it stops working. Probe signaling on foreground return
   * and replace media when the browser comes back online or changes interfaces.
   */
  #watchNetwork() {
    this.#unwatchNetwork?.();
    const check = () => {
      this.#networkChangedAt = performance.now();
      this.#signaling?.check();
      // Coalesce online + NetworkInformation.change for the same switch.
      clearTimeout(this.#networkTimer);
      this.#networkTimer = setTimeout(() => {
        this.#networkTimer = null;
        if (this.#leaving) return;
        // A new network is a fresh chance: not "failed" until it fails too.
        this.mediaFailures = 0;
        this.#stallArmed = true;
        this.#restartMedia();
      }, 250);
    };
    const connection = globalThis.navigator?.connection;
    let interfaceType = connection?.type;
    const changed = () => {
      const next = connection.type;
      if (next && next !== "unknown" && next !== "none" && next !== interfaceType) check();
      interfaceType = next;
    };
    const visible = () => {
      if (globalThis.document?.visibilityState === "visible") this.#signaling?.check();
    };
    const targets = [
      [globalThis.addEventListener ? globalThis : null, "online", check],
      [connection, "change", changed],
    ].filter(([t]) => typeof t?.addEventListener === "function");
    for (const [t, name, listener] of targets) t.addEventListener(name, listener);
    globalThis.document?.addEventListener?.("visibilitychange", visible);
    this.#unwatchNetwork = () => {
      for (const [t, name, listener] of targets) t.removeEventListener(name, listener);
      globalThis.document?.removeEventListener?.("visibilitychange", visible);
      clearTimeout(this.#networkTimer);
      this.#networkTimer = null;
      this.#unwatchNetwork = null;
    };
  }

  /** Leaves the room and releases the devices the Room opened. */
  async leave() {
    if (this.#leaving) return;
    this.#leaving = true;
    this.#relaySession?.close?.();
    this.#relaySession = null;
    for (const kind of TRACKS) this.#deviceOps[kind]++;
    const signaling = this.#signaling;
    this.#stopMedia("left");
    for (const track of [...this.localParticipant.tracks.values()]) track.stop();
    this.localParticipant.tracks.clear();
    this.#unwatchNetwork?.();
    signaling?.close();
  }

  #hello() {
    const self = this.localParticipant;
    return {
      type: "hello",
      v: PROTOCOL_VERSION,
      name: self.name,
      mic: this.#micOn(),
      cam: this.#camOn(),
      hand: self.handRaised,
      metadata: self.metadata,
      resume: self.id ?? undefined,
      resumeToken: this.#resumeToken ?? undefined,
      joinedAt: self.joinedAt ?? undefined,
      media: this.#currentMedia(),
      mediaState: this.mediaState,
    };
  }

  #setConnectionState(state) {
    if (this.connectionState === state) return;
    this.connectionState = state;
    this.emit("connectionStateChanged", state);
  }

  #onEnded(reason) {
    this.#leaving = true;
    for (const kind of TRACKS) this.#deviceOps[kind]++;
    this.#stopMedia(reason);
    for (const track of [...this.localParticipant.tracks.values()]) track.stop();
    this.localParticipant.tracks.clear();
    for (const p of [...this.participants.values()]) this.#removeParticipant(p.id);
    this.#signaling = null;
    this.#unwatchNetwork?.();
    const error = new MeetError(reason, ENDED_TEXT[reason] ?? "The call ended.");
    for (const w of this.#joinWaiters.splice(0)) w.reject(error);
    this.emit("disconnected", reason);
  }

  // --- Room messages -----------------------------------------------------

  #onWelcome(m) {
    const self = this.localParticipant;
    const previous = self.id;
    const changed = self.apply({ ...m.self, mic: undefined, cam: undefined, media: undefined, mediaState: undefined, away: undefined });
    this.roomId = m.room ?? this.roomId;
    this.namespace = m.namespace;
    this.prefix = m.prefix;
    this.relay = m.relay || null;
    this.#resumeToken = typeof m.resumeToken === "string" ? m.resumeToken : null;
    // Never yourself as someone else: an older server can still list your
    // old connection after a network change, under your old id.
    const peers = (m.peers ?? []).filter((p) => p?.id && p.id !== self.id && p.id !== previous);
    const present = new Set(peers.map((p) => p.id));
    for (const id of [...this.participants.keys()]) if (!present.has(id)) this.#removeParticipant(id);
    for (const info of peers) this.#upsertParticipant(info);
    this.messages = [...(m.chat ?? [])];
    if (changed.length) self.emit("updated", changed);
    for (const w of this.#joinWaiters.splice(0)) w.resolve();
    // A recovered WebSocket does not prove the old media path still works,
    // unless media was started over after the network change that dropped
    // the WebSocket: doing it twice only blanks everyone's picture again.
    const moq = this.#moq;
    const fresh = (moq.session || moq.starting) && moq.startedAt >= this.#networkChangedAt && performance.now() - this.#networkChangedAt < 10_000;
    if (!previous) this.#startMedia();
    // A new id (the server no longer held the old one) is a new media
    // prefix: what was published under the old one must start over.
    else if (!fresh || self.id !== previous) this.#restartMedia();
    // What changed while away (a mute, say) goes up again.
    this.#send({
      type: "update", mic: this.#micOn(), cam: this.#camOn(), hand: self.handRaised, media: this.#currentMedia(), mediaState: this.mediaState,
    });
  }

  #onMessage(m) {
    switch (m.type) {
      case "join":
        if (m.peer?.id === this.localParticipant.id) return;
        this.#upsertParticipant(m.peer);
        break;
      case "update":
        if (m.peer?.id === this.localParticipant.id) {
          const changed = this.localParticipant.apply({ name: m.peer.name, metadata: m.peer.metadata, hand: m.peer.hand });
          if (changed.length) this.localParticipant.emit("updated", changed);
          return;
        }
        this.#upsertParticipant(m.peer);
        break;
      case "leave":
        // away: their connection dropped; they keep their place for a while.
        if (m.away) this.#markAway(m.id, m.graceMs);
        else this.#removeParticipant(m.id);
        break;
      case "chat":
        if (m.message && !this.messages.some((x) => x.id === m.message.id)) {
          this.messages.push(m.message);
          if (this.messages.length > LIMITS.keepChat) this.messages.splice(0, this.messages.length - LIMITS.keepChat);
          this.emit("message", m.message);
        }
        break;
      case "signal":
        this.emit("signal", m.data, this.participants.get(m.from) ?? null);
        break;
      case "error":
        this.emit("error", new MeetError(m.code ?? "server", `The room's server said: ${m.message}`));
        break;
    }
  }

  #upsertParticipant(info) {
    if (!info?.id) return;
    // Any word of them but an away listing means they are here.
    info = { ...info, away: !!info.away };
    let p = this.participants.get(info.id);
    if (!p) {
      p = new RemoteParticipant(info, this.media);
      this.participants.set(info.id, p);
      this.emit("participantJoined", p);
    } else {
      const changed = p.apply(info);
      if (changed.length) {
        p.emit("updated", changed);
        this.emit("participantUpdated", p, changed);
      }
    }
    if (info.away) this.#markAway(p.id, info.graceMs);
    else this.#clearAway(p.id);
    this.#syncSubscriptions(p);
  }

  /**
   * Someone's room connection dropped. They stay, marked away, until they
   * come back or the room says they left; if the room never says, they go
   * a little after the grace time it gave.
   */
  #markAway(id, graceMs) {
    const p = this.participants.get(id);
    if (!p) return;
    if (!p.isAway) {
      p.isAway = true;
      p.emit("updated", ["isAway"]);
      this.emit("participantUpdated", p, ["isAway"]);
    }
    const grace = Number.isFinite(graceMs) ? Math.min(Math.max(graceMs, 0), 120_000) : 15_000;
    clearTimeout(this.#awayTimers.get(id));
    this.#awayTimers.set(id, setTimeout(() => {
      this.#awayTimers.delete(id);
      if (this.participants.get(id)?.isAway) this.#removeParticipant(id);
    }, grace + 5_000));
  }

  #clearAway(id) {
    clearTimeout(this.#awayTimers.get(id));
    this.#awayTimers.delete(id);
  }

  #removeParticipant(id) {
    this.#clearAway(id);
    const p = this.participants.get(id);
    if (!p) return;
    this.participants.delete(id);
    for (const kind of TRACKS) this.#stopSub(p, kind);
    this.emit("participantLeft", p);
  }

  #send(message) {
    return this.#signaling?.send(message) ?? false;
  }

  // --- Chat and signals --------------------------------------------------

  /** Sends a chat line to everyone, kept by the room. Returns false if not connected right now. */
  sendMessage(text) {
    const clean = cleanText(text);
    if (!clean) return false;
    return this.#send({ type: "chat", text: clean });
  }

  /**
   * Sends app data (any JSON, at most 4 KB) to everyone else, or to one
   * participant (`to`: an id or a RemoteParticipant). Not kept by the room.
   * For reactions, cursors, "please unmute" and the like.
   */
  sendSignal(data, { to } = {}) {
    const target = typeof to === "string" ? to : to?.id;
    return this.#send({ type: "signal", data, ...(target ? { to: target } : {}) });
  }

  // --- Your own state ----------------------------------------------------

  #micOn() {
    const t = this.localParticipant.tracks.get("audio");
    return !!t && t.mediaStreamTrack.enabled;
  }

  #camOn() {
    return this.localParticipant.tracks.has("video");
  }

  #syncSelf() {
    const self = this.localParticipant;
    const changed = self.apply({ mic: this.#micOn(), cam: this.#camOn(), media: this.#currentMedia(), mediaState: this.mediaState });
    if (changed.length) self.emit("updated", changed);
  }

  /** Name, metadata and hand go to the room; the room's answer confirms them. */
  _updateSelf(patch) {
    const changed = this.localParticipant.apply(patch);
    if (changed.length) this.localParticipant.emit("updated", changed);
    this.#send({ type: "update", ...patch });
  }

  async #acquire(kind, open) {
    const operation = ++this.#deviceOps[kind];
    const track = await open();
    if (operation !== this.#deviceOps[kind]) {
      track.stop();
      return null;
    }
    return { track, operation };
  }

  async _setMicrophone(enabled, { deviceId, track } = {}) {
    const current = this.localParticipant.tracks.get("audio");
    if (!enabled) this.#deviceOps.audio++;
    if (enabled && (track || deviceId || !current)) {
      const acquired = track ? { track } : await this.#acquire("audio", () => this.#open("audio", deviceId));
      if (!acquired) return;
      await this._publishTrack("audio", acquired.track, { owned: !track, operation: acquired.operation });
    } else if (current) {
      this.#deviceOps.audio++;
      current.mediaStreamTrack.enabled = !!enabled;
    }
    this.#syncSelf();
    this.#send({ type: "update", mic: this.#micOn() });
  }

  async _setCamera(enabled, { deviceId, track } = {}) {
    if (!enabled) return this._unpublishTrack("video");
    if (this.localParticipant.tracks.has("video") && !track && !deviceId) return;
    const acquired = track ? { track } : await this.#acquire("video", () => this.#open("video", deviceId));
    if (!acquired) return;
    await this._publishTrack("video", acquired.track, { owned: !track, operation: acquired.operation });
  }

  async _setScreen(enabled, { track } = {}) {
    if (!enabled) return this._unpublishTrack("screen");
    if (this.localParticipant.tracks.has("screen") && !track) return;
    const acquired = track ? { track } : await this.#acquire("screen", () => openScreen({ mediaDevices: this.options.mediaDevices }));
    if (!acquired) return;
    await this._publishTrack("screen", acquired.track, { owned: !track, operation: acquired.operation });
  }

  async _switchDevice(kind, deviceId) {
    const current = this.localParticipant.tracks.get(kind);
    if (!current) return kind === "audio" ? this._setMicrophone(true, { deviceId }) : this._setCamera(true, { deviceId });
    const enabled = current.mediaStreamTrack.enabled;
    const acquired = await this.#acquire(kind, () => this.#open(kind, deviceId));
    if (!acquired) return;
    acquired.track.enabled = enabled;
    await this._publishTrack(kind, acquired.track, { owned: true, operation: acquired.operation });
  }

  async #open(kind, deviceId) {
    const mediaDevices = this.options.mediaDevices;
    try {
      return kind === "audio" ? await openMicrophone({ deviceId, mediaDevices }) : await openCamera({ deviceId, mediaDevices });
    } catch (e) {
      const error = new MeetError("device", `Could not open the ${kind === "audio" ? "microphone" : "camera"}: ${e?.message ?? e}`, e);
      this.emit("error", error);
      throw error;
    }
  }

  /** Puts a MediaStreamTrack in as `kind`, replacing any there, and publishes it if media is up. */
  async _publishTrack(kind, mediaStreamTrack, { owned = false, operation } = {}) {
    if (!TRACKS.includes(kind)) throw new TypeError(`Unknown track kind: ${kind}`);
    if (!mediaStreamTrack) throw new TypeError("publishTrack needs a MediaStreamTrack.");
    if ((kind === "audio") !== (mediaStreamTrack.kind === "audio")) throw new TypeError(`A ${mediaStreamTrack.kind} track cannot be published as ${kind}.`);
    // Acquisition and its caller are separated by an await. Validate again at
    // installation, without yielding between this check and storing the track.
    if (operation !== undefined && operation !== this.#deviceOps[kind]) {
      if (owned) mediaStreamTrack.stop();
      return null;
    }
    this.#deviceOps[kind]++;
    const self = this.localParticipant;
    const old = self.tracks.get(kind);
    const track = new LocalTrack(kind, mediaStreamTrack, { owned, media: this.media });
    if (old?.element && kind !== "audio") track.attach(old.element);
    self.tracks.set(kind, track);
    mediaStreamTrack.addEventListener?.("ended", () => {
      if (self.tracks.get(kind) === track) this._unpublishTrack(kind);
    });
    if (old) {
      this.#retire(kind);
      old.element = null;
      old.stop();
    }
    this.#syncSelf();
    this.#send({ type: "update", mic: this.#micOn(), cam: this.#camOn() });
    if (this.#moq.session) await this.#publish(kind, track);
    return track;
  }

  async _unpublishTrack(kind) {
    this.#deviceOps[kind]++;
    const track = this.localParticipant.tracks.get(kind);
    if (!track) return;
    this.localParticipant.tracks.delete(kind);
    this.#retire(kind);
    track.stop();
    this.#syncSelf();
    this.#send({ type: "update", mic: this.#micOn(), cam: this.#camOn(), media: this.#currentMedia() });
  }

  // --- Media over MoQ ----------------------------------------------------

  #setMediaState(state) {
    if (this.mediaState === state || this.mediaState === "unsupported") return;
    this.mediaState = state;
    const changed = this.localParticipant.apply({ mediaState: state });
    if (changed.length) this.localParticipant.emit("updated", changed);
    // Others mark you while you cannot be seen or heard.
    this.#send({ type: "update", mediaState: state });
    this.emit("mediaStateChanged", state);
  }

  /** A media connect failed: "failed" at once the first time, else after three in a row. */
  #connectFailed(error) {
    this.mediaFailures++;
    this.mediaError = error;
    this.emit("error", error);
    if (this.#leaving) return;
    this.#setMediaState(this.mediaFailures >= (this.#mediaConnected ? 3 : 1) ? "failed" : "reconnecting");
    this.#retryMedia();
  }

  /** A run number for a track: the clock time in ms, always above the last. */
  #newRun() {
    this.#moq.lastRun = Math.max(Date.now(), this.#moq.lastRun + 1);
    return this.#moq.lastRun;
  }

  #currentMedia() {
    const out = {};
    for (const [kind, entry] of this.#pubs) if (entry.live) out[kind] = entry.run;
    return out;
  }

  #sendMedia() {
    this.#syncSelf();
    this.#send({ type: "update", media: this.#currentMedia() });
  }

  async #startMedia() {
    if (!this.mediaSupported || !this.relay || !this.prefix || this.connectionState !== "connected") return;
    const moq = this.#moq;
    if (moq.session || moq.starting || this.#leaving) return;
    clearTimeout(this.#mediaRetry);
    this.#mediaRetry = null;
    const attempt = { controller: new AbortController(), session: null };
    moq.starting = attempt;
    moq.startedAt = performance.now();
    const current = () => moq.starting === attempt && !this.#leaving && !attempt.controller.signal.aborted;
    if (this.mediaState !== "failed") this.#setMediaState(this.#mediaConnected ? "reconnecting" : "connecting");
    try {
      await withDeadline(async () => {
        const session = (await this.#takeRelaySession(current)) ?? await this.media.connect(this.relay, {
          implementation: IMPLEMENTATION, signal: attempt.controller.signal, timeoutMs: this.#connectTimeoutMs,
        });
        // Custom media implementations may ignore cancellation and finish late.
        if (!current()) { session.close(0, "obsolete connection"); return; }
        attempt.session = session;
        session.closed?.then(reason => this.#mediaLost(session, reason), error => this.#mediaLost(session, String(error)));
        const announced = await session.publishNamespace(this.prefix);
        if (!current()) { session.close(0, "obsolete connection"); return; }
        moq.announced = announced;
        moq.session = session;
        if (this.#mediaConnected) this.mediaReconnects++;
        this.#mediaConnectedAt = performance.now();
        this.#mediaConnected = true;
        this.mediaFailures = 0;
        this.mediaError = null;
        this.#setMediaState("connected");
        if (!current()) return; // a state listener may have left the room
        this.#watchMedia(session);
        const jobs = [...this.localParticipant.tracks.values()].map(t => this.#publish(t.kind, t));
        for (const p of this.participants.values()) this.#syncSubscriptions(p);
        await Promise.all(jobs);
      }, { signal: attempt.controller.signal, timeoutMs: this.#connectTimeoutMs, onCancel: () => attempt.controller.abort() });
    } catch (e) {
      if (moq.starting !== attempt || this.#leaving) return;
      this.#dropMedia();
      this.#sendMedia();
      if (this.#leaving) return;
      this.#connectFailed(new MeetError("media", `The media connection failed: ${e?.message ?? e}. Trying again.`, e));
    } finally {
      if (moq.starting === attempt) moq.starting = null;
    }
  }

  /**
   * The session opened before joining, once: when it went to this room's
   * relay and is still open. Anything else is closed, and the Room opens its own.
   */
  async #takeRelaySession(current) {
    const pre = this.#relaySession;
    this.#relaySession = null;
    if (!pre) return null;
    if (pre.url !== this.relay) {
      pre.close?.();
      return null;
    }
    let session;
    try {
      session = await pre.ready;
    } catch {
      return null;
    }
    if (pre.state !== "open" || !current()) {
      pre.close?.();
      return null;
    }
    pre.used = true;
    return session;
  }

  #watchMedia(session) {
    clearInterval(this.#mediaWatch);
    let previous = null, changedAt = performance.now();
    this.#mediaWatch = setInterval(() => {
      if (this.#moq.session !== session || this.#leaving) return;
      // Camera and audio send continuously. Screen-only streams can be idle;
      // a room with no remote media must not reconnect just for being quiet.
      // Someone away, or not connected to the relay, sends nothing: that is
      // their trouble, not this connection's.
      const progress = [];
      for (const p of this.participants.values()) {
        if (p.isAway || (p.mediaState !== null && p.mediaState !== "connected")) continue;
        for (const kind of ["audio", "video"]) {
          const track = p.tracks.get(kind);
          if (!track.run) continue;
          const stats = track.player?.stats;
          const count = stats?.received ?? stats?.frames;
          if (track.player && !Number.isFinite(count)) continue; // custom player without counters
          if (count > 0) this.#stallArmed = true; // media arrives on this connection
          progress.push([p.id, kind, track.run, count ?? -1]);
        }
      }
      const current = JSON.stringify(progress);
      const now = performance.now();
      if (globalThis.document?.visibilityState === "hidden" || !progress.length || current !== previous) {
        previous = current;
        changedAt = now;
        return;
      }
      // One restart per stall: if a fresh connection gets nothing either, the
      // senders are the ones in trouble (a peer whose network is gone but
      // whose room connection has not timed out yet, say), and restarting
      // again would only take this person's own picture and sound away.
      if (now - changedAt >= this.#stallTimeoutMs && this.#stallArmed) {
        this.#stallArmed = false;
        this.emit("error", new MeetError("media", "Media stopped arriving. Reconnecting."));
        this.#restartMedia();
      }
    }, Math.min(2000, this.#stallTimeoutMs / 2));
  }

  #retryMedia() {
    if (this.#leaving) return;
    clearTimeout(this.#mediaRetry);
    // 1.5 s, then longer while the relay stays out of reach (at most 8 s).
    const delay = Math.min(1500 * 2 ** Math.max(0, this.mediaFailures - 1), 8000);
    this.#mediaRetry = setTimeout(() => {
      this.#mediaRetry = null;
      this.#startMedia();
    }, delay);
  }

  /** Cancels both startup and established media, retaining device tracks. */
  #dropMedia() {
    const moq = this.#moq;
    const attempt = moq.starting;
    const session = moq.session;
    clearTimeout(this.#mediaRetry);
    clearInterval(this.#mediaWatch);
    this.#mediaWatch = null;
    this.#mediaRetry = null;
    moq.session = null;
    moq.announced = null;
    moq.starting = null; // invalidate before abort/close callbacks run
    this.#mediaConnectedAt = null;
    // Retire producers before closing their transport: teardown errors must
    // not be mistaken for capture failures that release the user's devices.
    for (const kind of [...this.#pubs.keys()]) this.#retire(kind, { quiet: true });
    for (const p of this.participants.values()) for (const kind of TRACKS) this.#stopSub(p, kind);
    attempt?.controller.abort();
    session?.close(0, "media reset");
    if (attempt?.session && attempt.session !== session) attempt.session.close(0, "media reset");
  }

  #stopMedia() {
    this.#dropMedia();
    this.#setMediaState("off");
  }

  #mediaLost(session, reason) {
    if ((this.#moq.session !== session && this.#moq.starting?.session !== session) || this.#leaving) return;
    this.#dropMedia();
    this.#sendMedia();
    this.emit("error", new MeetError("media", `The media connection closed (${reason || "no reason given"}). Reconnecting.`));
    if (this.#leaving) return;
    this.#setMediaState(this.mediaFailures > 0 && this.mediaState === "failed" ? "failed" : "reconnecting");
    this.#retryMedia();
  }

  async #restartMedia() {
    if (this.#leaving) return;
    this.#dropMedia();
    this.#sendMedia();
    if (this.mediaSupported && this.relay && !(this.mediaState === "failed" && this.mediaFailures > 0)) {
      this.#setMediaState(this.#mediaConnected ? "reconnecting" : "connecting");
    }
    await this.#startMedia();
  }

  async #publish(kind, track) {
    const session = this.#moq.session;
    if (!session || this.localParticipant.tracks.get(kind) !== track) return;
    // The same track name again: ending the old run frees the name at once.
    this.#retire(kind, { quiet: true });
    const run = this.#newRun();
    const options = { ...this.encoding[kind], track: kind, firstGroup: run };
    const pub = kind === "audio" ? new this.media.AudioPublisher(session, this.prefix, options) : new this.media.VideoPublisher(session, this.prefix, options);
    const entry = { run, pub, live: false, track };
    this.#pubs.set(kind, entry);
    track.publisher = pub;
    pub.onerror = (e) => {
      if (this.#pubs.get(kind) !== entry) return;
      this.emit("error", new MeetError("track", `Your ${track.source} stopped sending: ${e?.message ?? e}`, e));
      this._unpublishTrack(kind);
    };
    try {
      await pub.start(track.mediaStreamTrack);
    } catch (e) {
      if (this.#pubs.get(kind) !== entry) { pub.stop().catch(() => {}); return; }
      this.#pubs.delete(kind);
      track.publisher = null;
      pub.stop().catch(() => {});
      this.emit("error", new MeetError("track", `Could not send your ${track.source}: ${e?.message ?? e}`, e));
      return;
    }
    if (this.#pubs.get(kind) !== entry) { pub.stop().catch(() => {}); return; } // retired while starting
    entry.live = true;
    track.run = run;
    track.published = true;
    this.#sendMedia();
    this.emit("localTrackPublished", track);
  }

  /** Ends a kind's current run, if any. */
  #retire(kind, { quiet = false } = {}) {
    const entry = this.#pubs.get(kind);
    if (!entry) return;
    this.#pubs.delete(kind);
    entry.pub.stop().catch(() => {});
    const { track } = entry;
    const wasLive = entry.live;
    track.publisher = null;
    track.run = null;
    track.published = false;
    if (wasLive) {
      if (!quiet) this.#sendMedia();
      this.emit("localTrackUnpublished", track);
    }
  }

  /** Subscribes to the tracks a person publishes now, and drops the ones they stopped. */
  #syncSubscriptions(p) {
    for (const kind of TRACKS) {
      const want = this.#moq.session ? (p.media?.[kind] ?? null) : null;
      const track = p.tracks.get(kind);
      if (track.run === want) continue;
      if (track.run !== null) this.#stopSub(p, kind);
      if (want) this.#startSub(p, kind, want);
    }
  }

  async #startSub(p, kind, run) {
    const track = p.tracks.get(kind);
    const session = this.#moq.session;
    const namespace = `${this.namespace}/${p.id}`;
    track.run = run;
    track.setState("subscribing");
    track.emit("published", run);
    this.emit("trackPublished", track, p);
    const current = () => !this.#leaving && this.#moq.session === session && track.run === run && this.participants.get(p.id) === p;
    for (let attempt = 0; ; attempt++) {
      if (!current()) return;
      let player;
      try {
        if (kind === "audio") {
          player = new this.media.AudioPlayer({ playout: p.playout });
        } else {
          player = new this.media.VideoPlayer(track.attach(), { playout: kind === "video" ? p.playout : null });
          player.onframe = () => {
            if (track.player === player && track.state !== "live") {
              track.setState("live");
              this.emit("trackStarted", track, p);
            }
          };
        }
        const sub = await player.play(session, namespace, kind);
        if (!current()) {
          player.stop().catch(() => {});
          return;
        }
        track.player = player;
        track.applyVolume();
        if (kind === "audio") {
          track.setState("live");
          this.emit("trackStarted", track, p);
        }
        if (!sub?.done) return;
        await sub.done;
        await player.stop().catch(() => {});
        if (!current() || track.player !== player) return;
        track.player = null;
        track.setState("subscribing");
        attempt = 0;
        await sleep(250);
      } catch (e) {
        player?.stop().catch(() => {});
        // The relay may not have the track yet: try again for a while.
        if (attempt >= 14) {
          if (current()) this.emit("error", new MeetError("subscribe", `Could not get ${p.name}'s ${track.source}: ${e?.message ?? e}`, e));
          return;
        }
        await sleep(Math.min(250 * 2 ** attempt, 3000));
      }
    }
  }

  #stopSub(p, kind) {
    const track = p.tracks.get(kind);
    if (track.run === null) return;
    track.run = null;
    const player = track.player;
    track.player = null;
    player?.stop().catch(() => {});
    track.setState("off");
    track.emit("unpublished");
    this.emit("trackUnpublished", track, p);
  }

  /**
   * Starts everyone's sound after a click or key press, where the browser
   * held it back (autoplay rules). Call it from a click handler, like the
   * Join button's.
   */
  async startAudio() {
    const jobs = [];
    for (const p of this.participants.values()) {
      const player = p.audioTrack.player;
      if (player?.resume) jobs.push(Promise.resolve(player.resume()).catch(() => {}));
    }
    await Promise.all(jobs);
  }

  /** Whether some sound is held back until startAudio() is called from a click. */
  get audioBlocked() {
    for (const p of this.participants.values()) if (p.audioTrack.player?.state === "suspended") return true;
    return false;
  }
}
