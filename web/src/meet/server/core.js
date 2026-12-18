// The room server's logic, with no I/O of its own (sans-io).
//
// RoomCore knows who is in a room, what each person publishes, and the
// chat. It talks to the world only through two things it is given:
//
//   - storage: a small key-value store with an alarm, the same shape as a
//     Cloudflare Durable Object's storage (get, put, delete, list,
//     deleteAll, setAlarm, deleteAlarm). MemoryStorage is one in memory.
//   - host: the room's connections (WebSockets or anything like them):
//     connections(), getState(conn), setState(conn, state), send(conn, text),
//     close(conn, code, reason).
//
// The Durable Object in cloudflare.js and the in-memory server in memory.js
// are thin wrappers that pass events in.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import {
  CloseCodes,
  LIMITS,
  PEER_ID,
  PROTOCOL_VERSION,
  RESUME_TOKEN,
  byteLength,
  cleanMedia,
  cleanMediaState,
  cleanMetadata,
  cleanName,
  cleanText,
  peerId,
  resumeToken,
} from "../protocol.js";
import { toBase64 } from "../../cipher.js";

const HOUR = 3600_000;

export const DEFAULTS = Object.freeze({
  /** Media namespaces start with this, then the room id, then each person's id. */
  namespacePrefix: "moqqy/meet",
  /** People in a room at once; 0 for no limit. */
  maxParticipants: 0,
  /** "Left" shows in the chat only if they do not come back this soon (a reload, a dropped network). */
  leaveGraceMs: 15_000,
  /** Chat is cleared this long after the last person leaves. */
  chatKeptMs: 24 * HOUR,
  /** A room nobody has joined for this long is deleted. */
  roomKeptMs: 30 * 24 * HOUR,
  /**
   * How often one person may send each kind of message, as [burst, ms per
   * refill]: chat 5 at once then one every 2 s, and so on. Past it, the
   * message is dropped and the sender gets a "rate-limited" error. Chat
   * lines are kept in storage, so `roomChat` also caps the whole room's
   * text lines, however many people send them. null turns one off.
   */
  rateLimits: { chat: [5, 2000], update: [30, 200], signal: [30, 100], roomChat: [20, 1000] },
  /**
   * Hand everyone in the room a media key, so pictures and sound are
   * encrypted end to end: a relay token in the wrong hands cannot watch a
   * call, or send pictures into it. Removing someone changes the key.
   */
  encryptMedia: true,
});

/** A new random media key, as base64url text. */
function newMediaKey() {
  return toBase64(globalThis.crypto.getRandomValues(new Uint8Array(32)));
}

/**
 * A token bucket: `burst` messages at once, then one more every `refillMs`.
 * Takes one and returns true, or returns false when empty.
 */
function takeToken(buckets, key, limit, now) {
  if (!limit) return true;
  const [burst, refillMs] = limit;
  let b = buckets.get(key);
  if (!b) buckets.set(key, (b = { tokens: burst, at: now }));
  b.tokens = Math.min(burst, b.tokens + (now - b.at) / refillMs);
  b.at = now;
  if (b.tokens < 1) return false;
  b.tokens -= 1;
  return true;
}

const chatKey = (id) => `chat:${String(id).padStart(12, "0")}`;

/** What everyone else sees of a person in the call. */
export function publicPeer(a) {
  return {
    id: a.id,
    name: a.name,
    mic: a.mic,
    cam: a.cam,
    hand: a.hand,
    media: a.media,
    mediaState: a.mediaState ?? null,
    metadata: a.metadata ?? {},
    joinedAt: a.joinedAt,
  };
}

/**
 * Whether a close code says the person meant to go (or was sent away), so
 * others should drop them at once. Anything else is a dropped connection:
 * a network change, a reload, a sleeping laptop. They may well be back.
 */
export function leftOnPurpose(code) {
  return code === 1000 || (code >= 4400 && code < 4500);
}

export class RoomCore {
  /**
   * @param {object} init
   * @param {object} init.storage  key-value storage with an alarm
   * @param {object} init.host     the room's connections
   * @param {object} [init.options] see DEFAULTS
   * @param {() => number} [init.now]
   */
  constructor({ storage, host, options = {}, now = Date.now }) {
    this.storage = storage;
    this.host = host;
    this.options = { ...DEFAULTS, ...options, rateLimits: { ...DEFAULTS.rateLimits, ...(options.rateLimits ?? {}) } };
    this.now = now;
  }

  /** Message budgets, by "<person id>:<kind>". In memory: a restart refills them. */
  #buckets = new Map();

  #allowed(state, kind) {
    return takeToken(this.#buckets, `${state.id}:${kind}`, this.options.rateLimits[kind], this.now());
  }

  #limited(conn, kind) {
    this.send(conn, { type: "error", code: "rate-limited", message: `You are sending ${kind} messages too fast; some were dropped.` });
  }

  // --- Lifecycle ---------------------------------------------------------

  async exists() {
    return (await this.storage.get("meta:created")) !== undefined;
  }

  /** Makes the room. Returns false if it was already there. */
  async create(roomId) {
    if (await this.exists()) return false;
    const now = this.now();
    await this.storage.put("meta:room", String(roomId));
    await this.storage.put("meta:created", now);
    await this.storage.put("meta:used", now);
    await this.storage.setAlarm(now + this.options.roomKeptMs);
    return true;
  }

  /** The room's current media key, { epoch, key }, made on first use; null when media is not encrypted. */
  async mediaKey() {
    if (!this.options.encryptMedia) return null;
    let k = await this.storage.get("meta:key");
    if (!k?.key) {
      k = { epoch: 0, key: newMediaKey() };
      await this.storage.put("meta:key", k);
    }
    return k;
  }

  /** Makes a new media key and gives it to everyone still here (but `except`). */
  async rotateMediaKey(except = null) {
    if (!this.options.encryptMedia) return null;
    const old = await this.mediaKey();
    const k = { epoch: (old.epoch + 1) >>> 0, key: newMediaKey() };
    await this.storage.put("meta:key", k);
    this.broadcast({ type: "key", ...k }, except);
    return k;
  }

  async roomId() {
    return (await this.storage.get("meta:room")) ?? "";
  }

  async namespace() {
    return `${this.options.namespacePrefix}/${await this.roomId()}`;
  }

  /** Whether the room exists, and who is in it (names of up to 12 people). */
  async info() {
    if (!(await this.exists())) return { exists: false };
    const people = this.people().map(({ state }) => state.name);
    return { exists: true, count: people.length, people: people.slice(0, 12) };
  }

  // --- Connections -------------------------------------------------------

  /** Everyone who has said hello and not left, except `except`. */
  people(except = null) {
    const out = [];
    for (const conn of this.host.connections()) {
      if (conn === except) continue;
      const state = this.host.getState(conn);
      if (state?.id && !state.left) out.push({ conn, state });
    }
    return out;
  }

  send(conn, message) {
    try {
      this.host.send(conn, JSON.stringify(message));
    } catch {
      // Closing already; its close event tells the others.
    }
  }

  broadcast(message, except = null) {
    const text = JSON.stringify(message);
    for (const { conn } of this.people(except)) {
      try {
        this.host.send(conn, text);
      } catch {
        // As above.
      }
    }
  }

  /**
   * A new connection. `relay` is the MoQ relay URL to hand this person,
   * `identity` what the server's join check said about them ({ name,
   * metadata }, both optional; given ones cannot be changed by the person).
   */
  async open(conn, { relay = null, identity = null } = {}) {
    if (!(await this.exists())) {
      this.host.close(conn, CloseCodes.NOT_FOUND, "no such room");
      return false;
    }
    this.host.setState(conn, { relay: relay || null, identity: identity || null, id: null });
    return true;
  }

  /** A message from a connection, as text. */
  #mutations = Promise.resolve();
  #chatWrites = Promise.resolve();

  #serialize(fn) {
    const result = this.#mutations.then(fn);
    this.#mutations = result.catch(() => {});
    return result;
  }

  message(conn, data) {
    return this.#serialize(() => this.#message(conn, data));
  }

  async #message(conn, data) {
    if (data === "ping") return this.host.send(conn, "pong");
    if (typeof data !== "string") return this.send(conn, { type: "error", code: "bad-message", message: "Messages must be text." });
    if (byteLength(data) > LIMITS.message) return this.send(conn, { type: "error", code: "too-long", message: "That message is too long." });
    let m;
    try {
      m = JSON.parse(data);
    } catch {
      return this.send(conn, { type: "error", code: "bad-message", message: "That message was not JSON." });
    }
    if (!m || typeof m !== "object") return;
    const state = this.host.getState(conn) ?? {};
    if (m.type === "hello") return this.hello(conn, state, m);
    if (!state.id || state.left) return this.send(conn, { type: "error", code: "no-hello", message: "Say hello first." });
    const kind = m.type === "update" || m.type === "chat" || m.type === "signal" ? m.type : null;
    if (!kind) return;
    if (!this.#allowed(state, kind)) return this.#limited(conn, kind);
    if (kind === "update") return this.update(conn, state, m);
    if (kind === "chat") return this.chat(conn, state, m);
    return this.signal(conn, state, m);
  }

  async hello(conn, state, m) {
    if (state.id) return;
    const wantsId = typeof m.resume === "string" && PEER_ID.test(m.resume) ? m.resume : null;
    const token = typeof m.resumeToken === "string" && RESUME_TOKEN.test(m.resumeToken) ? m.resumeToken : null;
    // After a network change the old connection can still look open here
    // for minutes. A reconnect with the old connection's id and token takes
    // its place, so the person is not in the room twice.
    const old = wantsId && token ? this.people(conn).find(({ state: s }) => s.id === wantsId && s.resumeToken === token) : null;
    if (old) this.replace(old.conn, old.state);
    const others = this.people(conn);
    if (this.options.maxParticipants > 0 && others.length >= this.options.maxParticipants) {
      this.host.close(conn, CloseCodes.FULL, "the room is full");
      return;
    }
    const taken = new Set(others.map(({ state }) => state.id));
    // Someone who just left keeps their id for the grace time; only their own
    // Room, which has their token, can take it back.
    const leaving = wantsId ? await this.storage.get(`leaving:${wantsId}`) : undefined;
    const held = !!leaving?.token && leaving.token !== token;
    // A reconnecting tab keeps its id, so its media namespace stays valid.
    const resumed = !!wantsId && !taken.has(wantsId) && !held;
    let id = resumed ? wantsId : peerId();
    while (taken.has(id)) id = peerId();
    const namespace = await this.namespace();
    const identity = state.identity ?? {};
    const next = {
      ...state,
      id,
      prefix: `${namespace}/${id}`,
      name: cleanName(identity.name ?? m.name),
      mic: !!m.mic,
      cam: !!m.cam,
      hand: !!m.hand,
      media: resumed ? cleanMedia(m.media) : {},
      mediaState: cleanMediaState(m.mediaState),
      metadata: cleanMetadata(identity.metadata ?? m.metadata),
      joinedAt: resumed && Number.isFinite(m.joinedAt) ? m.joinedAt : this.now(),
      resumeToken: resumeToken(),
    };
    this.host.setState(conn, next);
    await this.storage.put("meta:used", this.now());
    // Back within the grace time, or in place of their old connection: no
    // "left" and no second "joined".
    const back = !!old || (resumed && leaving !== undefined);
    if (resumed && leaving !== undefined) await this.storage.delete(`leaving:${id}`);
    this.send(conn, {
      type: "welcome",
      v: PROTOCOL_VERSION,
      room: await this.roomId(),
      self: publicPeer(next),
      namespace,
      prefix: next.prefix,
      relay: next.relay,
      resumeToken: next.resumeToken,
      ...(this.options.encryptMedia ? { mediaKey: await this.mediaKey() } : {}),
      peers: [...this.people(conn).map(({ state }) => publicPeer(state)), ...(await this.away(id))],
      chat: await this.recentChat(),
    });
    this.broadcast({ type: "join", peer: publicPeer(next), back }, conn);
    if (!back) await this.say("join", id, next.name);
    await this.schedule();
  }

  /**
   * Retires a connection that a reconnect of the same person replaces. Nobody
   * is told they left: the new connection's join (with back: true) says they
   * are still here.
   */
  replace(conn, state) {
    state.left = true;
    state.replaced = true;
    try {
      this.host.setState(conn, state);
    } catch {
      // A dead socket may refuse it; the flag is only a guard.
    }
    try {
      this.host.close(conn, CloseCodes.REPLACED, "replaced by a new connection");
    } catch {
      // Gone already.
    }
  }

  update(conn, state, m) {
    const identity = state.identity ?? {};
    if ("name" in m && identity.name === undefined) state.name = cleanName(m.name);
    for (const key of ["mic", "cam", "hand"]) if (key in m) state[key] = !!m[key];
    if ("media" in m) state.media = cleanMedia(m.media);
    if ("mediaState" in m) state.mediaState = cleanMediaState(m.mediaState);
    if ("metadata" in m && identity.metadata === undefined) state.metadata = cleanMetadata(m.metadata);
    this.host.setState(conn, state);
    this.broadcast({ type: "update", peer: publicPeer(state) });
  }

  async chat(conn, state, m) {
    const text = cleanText(m.text);
    if (!text) return;
    // Each line is written to storage: cap the room as a whole too, so
    // several connections cannot use up the deployment's writes.
    if (!takeToken(this.#buckets, "room:chat", this.options.rateLimits.roomChat, this.now())) return this.#limited(conn, "chat");
    await this.say("text", state.id, state.name, text);
  }

  /** Passes app data to one person (`to`) or everyone else. Not kept. */
  signal(conn, state, m) {
    let text;
    try {
      text = JSON.stringify(m.data ?? null);
    } catch {
      return;
    }
    if (byteLength(text) > LIMITS.signal) return this.send(conn, { type: "error", code: "too-long", message: "That signal is too long." });
    const message = { type: "signal", from: state.id, data: JSON.parse(text) };
    if (typeof m.to === "string") {
      const target = this.people(conn).find(({ state }) => state.id === m.to);
      if (target) this.send(target.conn, message);
      return;
    }
    this.broadcast(message, conn);
  }

  /**
   * A connection closed or failed. `code` is the WebSocket close code, if
   * known: a dropped connection (not 1000 and not a 44xx refusal) leaves the
   * person shown as away for the grace time, in case they come back.
   */
  closed(conn, code) {
    return this.#serialize(() => this.#closed(conn, code));
  }

  async #closed(conn, code) {
    const state = this.host.getState(conn);
    if (!state?.id || state.left) return;
    state.left = true;
    try {
      this.host.setState(conn, state);
    } catch {
      // A closed socket may refuse it; the flag is only a guard.
    }
    const away = !leftOnPurpose(code);
    this.broadcast(away ? { type: "leave", id: state.id, away: true, graceMs: this.options.leaveGraceMs } : { type: "leave", id: state.id }, conn);
    const now = this.now();
    await this.storage.put(`leaving:${state.id}`, {
      name: state.name,
      at: now,
      token: state.resumeToken ?? null,
      ...(away ? { peer: publicPeer(state) } : {}),
    });
    if (this.people(conn).length === 0) await this.storage.put("meta:used", now);
    await this.schedule();
  }

  /**
   * Takes a person out of the room; their client does not reconnect.
   * Everyone else gets a new media key, so what they send from now on is
   * closed to the person removed. Returns whether they were there.
   */
  remove(id, reason = "removed") {
    const target = this.people().find(({ state }) => state.id === id);
    if (!target) return false;
    this.host.close(target.conn, CloseCodes.REMOVED, reason);
    /** Settles once the new key is made and sent (cloudflare.js waits for it). */
    this.keyChange = this.#serialize(() => this.rotateMediaKey(target.conn)).catch(() => {});
    return true;
  }

  /**
   * People whose connection dropped within the grace time and who are not
   * back yet, for a welcome: each with `away: true` and `graceMs` left.
   */
  async away(except = null) {
    const present = new Set(this.people().map(({ state }) => state.id));
    const now = this.now();
    const out = [];
    for (const [key, l] of await this.storage.list({ prefix: "leaving:" })) {
      const id = key.slice(8);
      if (!l?.peer || id === except || present.has(id)) continue;
      const graceMs = Math.max(0, l.at + this.options.leaveGraceMs - now);
      out.push({ ...l.peer, away: true, graceMs });
    }
    return out;
  }

  // --- Chat --------------------------------------------------------------

  async recentChat() {
    const rows = await this.storage.list({ prefix: "chat:", reverse: true, limit: LIMITS.sendChat });
    return [...rows.entries()].reverse().map(([key, r]) => ({ id: Number(key.slice(5)), ...r }));
  }

  /** Adds a line to the chat and sends it to everyone. kind: text, join or leave. */
  say(kind, from, name, text = "") {
    const result = this.#chatWrites.then(() => this.#say(kind, from, name, text));
    this.#chatWrites = result.catch(() => {});
    return result;
  }

  async #say(kind, from, name, text) {
    const id = ((await this.storage.get("meta:chatSeq")) ?? 0) + 1;
    const line = { at: this.now(), kind, from, name, text };
    await this.storage.put("meta:chatSeq", id);
    await this.storage.put(chatKey(id), line);
    if (id > LIMITS.keepChat) await this.storage.delete(chatKey(id - LIMITS.keepChat));
    this.broadcast({ type: "chat", message: { id, ...line } });
  }

  async clearChat() {
    const keys = [...(await this.storage.list({ prefix: "chat:" })).keys()];
    if (keys.length) await this.storage.delete(keys);
  }

  // --- Time --------------------------------------------------------------

  /**
   * Sets the one alarm to the next thing due: a "left" line, the chat
   * clear-out of an empty room, or the deletion of an unused one.
   */
  async schedule() {
    const leaving = [...(await this.storage.list({ prefix: "leaving:" })).values()];
    if (leaving.length) return this.storage.setAlarm(Math.min(...leaving.map((l) => l.at)) + this.options.leaveGraceMs);
    if (this.people().length) return this.storage.deleteAlarm();
    const used = Number((await this.storage.get("meta:used")) ?? this.now());
    const chat = await this.storage.list({ prefix: "chat:", limit: 1 });
    return this.storage.setAlarm(chat.size ? used + this.options.chatKeptMs : used + this.options.roomKeptMs);
  }

  /** Writes "left" lines whose grace time is over. */
  async flushLeaving(now) {
    const present = new Set(this.people().map(({ state }) => state.id));
    const leaving = [...(await this.storage.list({ prefix: "leaving:" })).entries()].sort((a, b) => a[1].at - b[1].at);
    for (const [key, { name, at, peer }] of leaving) {
      if (at > now - this.options.leaveGraceMs) continue;
      await this.storage.delete(key);
      const id = key.slice(8);
      if (present.has(id)) continue;
      for (const kind of ["chat", "update", "signal"]) this.#buckets.delete(`${id}:${kind}`);
      // Someone shown as away did not come back: now they have left.
      if (peer) this.broadcast({ type: "leave", id });
      await this.say("leave", id, name);
    }
  }

  /** The storage alarm went off. */
  alarm() {
    return this.#serialize(() => this.#alarm());
  }

  async #alarm() {
    const now = this.now();
    await this.flushLeaving(now);
    const leaving = await this.storage.list({ prefix: "leaving:", limit: 1 });
    if (!this.people().length && !leaving.size) {
      const used = Number((await this.storage.get("meta:used")) ?? 0);
      if (now - used >= this.options.roomKeptMs) {
        await this.storage.deleteAlarm();
        await this.storage.deleteAll();
        return;
      }
      if (now - used >= this.options.chatKeptMs) await this.clearChat();
    }
    if (await this.exists()) await this.schedule();
  }
}
