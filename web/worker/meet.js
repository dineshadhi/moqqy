// Moqqy Meet: video calls at moqqy.com/meet.
//
// Each meeting is one Durable Object (MeetRoom), named by its code. It is
// the call's signalling: who is in the call, what each person publishes, and
// the chat, passed to everyone over WebSockets. Pictures and sound do not go
// through it. They go over MoQ, through the relay:
//
//   meeting namespace      moqqy/meet/<code>
//   one person's namespace moqqy/meet/<code>/<person>
//   that person's tracks   audio, video, screen
//
// The room is the meeting's catalog: for each person it lists which of the
// three tracks are live, with a number for each run of a track (its first
// group id), so a camera turned off and on again is a new run to subscribe to.
//
//   POST /api/meet             create a meeting, after a Turnstile check
//   GET  /api/meet/config      whether creating needs a check, and its site key
//   GET  /api/meet/<code>      whether the meeting exists, and who is in it
//   GET  /api/meet/<code>/ws   join: a WebSocket to the meeting's room
//   GET  /meet/<code>          the meeting page (the same page as /meet/)
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

/**
 * Letters for meeting codes: lowercase, without i, l and o, which are easy
 * to mistake for 1, I and 0.
 */
export const CODE_LETTERS = "abcdefghjkmnpqrstuvwxyz";

/** A meeting code: nine letters in threes, like "kfr-tmb-wad" (23^9, about 1.8 trillion). */
export const CODE_PATTERN = /^[a-hjkmnp-z]{3}-[a-hjkmnp-z]{3}-[a-hjkmnp-z]{3}$/;

export function meetingCode() {
  // 23 does not divide 2^32 evenly; the bias this leaves is far too small to matter.
  const n = crypto.getRandomValues(new Uint32Array(9));
  const letters = [...n].map((v) => CODE_LETTERS[v % CODE_LETTERS.length]).join("");
  return `${letters.slice(0, 3)}-${letters.slice(3, 6)}-${letters.slice(6)}`;
}

/**
 * A meeting code from whatever someone typed or pasted: a link, capitals,
 * spaces or no dashes. Returns null if it is not a code.
 */
export function parseCode(input) {
  let text = String(input ?? "").trim().toLowerCase();
  const inLink = text.match(/\/meet\/([^/?#\s]+)/);
  if (inLink) text = inLink[1];
  const letters = text.replace(/[^a-z]/g, "");
  if (letters.length !== 9) return null;
  const code = `${letters.slice(0, 3)}-${letters.slice(3, 6)}-${letters.slice(6)}`;
  return CODE_PATTERN.test(code) ? code : null;
}

/** The Turnstile action a meeting's check must carry. */
export const CREATE_ACTION = "create-meeting";

export const LIMITS = {
  name: 60, // characters in a display name
  text: 2000, // characters in a chat message
  message: 8192, // bytes in one WebSocket message
  keepChat: 500, // chat messages a room keeps
  sendChat: 200, // chat messages a joiner gets
};

const HOUR = 3600_000;
/** "Left" shows in the chat only if they do not come back this soon (a reload, a dropped network). */
export const LEAVE_GRACE_MS = 15_000;
/** Chat is cleared this long after the last person leaves. */
export const CHAT_KEPT_MS = 24 * HOUR;
/** A meeting nobody has joined for this long is deleted; its link stops working. */
export const ROOM_KEPT_MS = 30 * 24 * HOUR;

const WS_OPEN = 1;
/** The tracks in each person's namespace. */
export const TRACKS = ["audio", "video", "screen"];

function json(body, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" },
  });
}

/** A display name: one line, trimmed, not empty. */
export function cleanName(value) {
  const name = String(value ?? "")
    .replace(/[\u0000-\u001f\u007f​-‏‪-‮⁦-⁩]/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, LIMITS.name)
    .trim();
  return name || "Guest";
}

/** A chat message: trimmed, control characters other than newlines removed. */
export function cleanText(value) {
  return String(value ?? "")
    .replace(/\r\n?/g, "\n")
    .replace(/[\u0000-\u0009\u000b-\u001f\u007f‪-‮⁦-⁩]/g, "")
    .replace(/\n{3,}/g, "\n\n")
    .trim()
    .slice(0, LIMITS.text)
    .trim();
}

function peerId() {
  return [...crypto.getRandomValues(new Uint8Array(4))].map((b) => b.toString(16).padStart(2, "0")).join("");
}

/**
 * Which of a person's tracks are live: { audio, video, screen }, each the
 * run's number (its first group id, a positive whole number) or absent.
 */
export function cleanMedia(media) {
  const out = {};
  for (const track of TRACKS) {
    const run = media?.[track];
    if (Number.isSafeInteger(run) && run > 0) out[track] = run;
  }
  return out;
}

/** What everyone else sees of a person in the call. */
function publicPeer(a) {
  return { id: a.id, name: a.name, mic: a.mic, cam: a.cam, hand: a.hand, media: a.media, joinedAt: a.joinedAt };
}

/**
 * One meeting. Uses the WebSocket Hibernation API, so a quiet meeting costs
 * nothing while people sit in it; each socket's attachment holds that
 * person's state, so it survives the object being evicted.
 */
export class MeetRoom {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this.sql = ctx.storage.sql;
    this.sql.exec(`CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)`);
    this.sql.exec(
      `CREATE TABLE IF NOT EXISTS chat (id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER NOT NULL, kind TEXT NOT NULL DEFAULT 'text', sender TEXT NOT NULL, name TEXT NOT NULL, text TEXT NOT NULL)`,
    );
    // People who left, whose "left" line waits out LEAVE_GRACE_MS.
    this.sql.exec(`CREATE TABLE IF NOT EXISTS leaving (id TEXT PRIMARY KEY, name TEXT NOT NULL, at INTEGER NOT NULL)`);
    // Keep-alive pings are answered without waking the object.
    if (typeof WebSocketRequestResponsePair === "function") {
      ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    }
  }

  meta(key) {
    const row = this.sql.exec(`SELECT value FROM meta WHERE key = ?`, key).toArray()[0];
    return row ? row.value : null;
  }

  setMeta(key, value) {
    this.sql.exec(`INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`, key, String(value));
  }

  get exists() {
    return this.meta("created") !== null;
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/create" && request.method === "POST") {
      if (this.exists) return json({ error: "exists" }, 409);
      const code = request.headers.get("X-Meet-Code") ?? "";
      if (!CODE_PATTERN.test(code)) return json({ error: "bad code" }, 400);
      const now = Date.now();
      this.setMeta("code", code);
      this.setMeta("created", now);
      this.setMeta("used", now);
      await this.ctx.storage.setAlarm(now + ROOM_KEPT_MS);
      return json({ ok: true });
    }
    if (url.pathname === "/info") {
      if (!this.exists) return json({ exists: false });
      const people = this.people().map(({ attachment }) => attachment.name);
      return json({ exists: true, count: people.length, people: people.slice(0, 12) });
    }
    if (url.pathname === "/ws") {
      if (!this.exists) return json({ error: "This meeting does not exist." }, 404);
      if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") return json({ error: "Expected a WebSocket." }, 426);
      const [client, server] = Object.values(new WebSocketPair());
      this.ctx.acceptWebSocket(server);
      server.serializeAttachment({ relay: request.headers.get("X-Meet-Relay") || "", id: null });
      return new Response(null, { status: 101, webSocket: client });
    }
    return json({ error: "not found" }, 404);
  }

  /** Everyone who has said hello and not left, except `except`. */
  people(except = null) {
    const out = [];
    for (const ws of this.ctx.getWebSockets()) {
      if (ws === except) continue;
      if (ws.readyState !== undefined && ws.readyState !== WS_OPEN) continue;
      const attachment = ws.deserializeAttachment();
      if (attachment?.id && !attachment.left) out.push({ ws, attachment });
    }
    return out;
  }

  send(ws, message) {
    try {
      ws.send(JSON.stringify(message));
    } catch {
      // Closing already; its close handler tells the others.
    }
  }

  broadcast(message, except = null) {
    const text = JSON.stringify(message);
    for (const { ws } of this.people(except)) {
      try {
        ws.send(text);
      } catch {
        // As above.
      }
    }
  }

  recentChat() {
    return this.sql
      .exec(`SELECT id, at, kind, sender, name, text FROM chat ORDER BY id DESC LIMIT ?`, LIMITS.sendChat)
      .toArray()
      .reverse()
      .map((r) => ({ id: r.id, at: r.at, kind: r.kind, from: r.sender, name: r.name, text: r.text }));
  }

  /** Adds a line to the chat and sends it to everyone. kind: text, join or leave. */
  say(kind, from, name, text = "") {
    const at = Date.now();
    const row = this.sql
      .exec(`INSERT INTO chat (at, kind, sender, name, text) VALUES (?, ?, ?, ?, ?) RETURNING id`, at, kind, from, name, text)
      .toArray()[0];
    this.sql.exec(`DELETE FROM chat WHERE id <= ?`, row.id - LIMITS.keepChat);
    this.broadcast({ type: "chat", message: { id: row.id, at, kind, from, name, text } });
  }

  async webSocketMessage(ws, data) {
    if (typeof data !== "string") return this.send(ws, { type: "error", message: "Messages must be text." });
    if (data.length > LIMITS.message) return this.send(ws, { type: "error", message: "That message is too long." });
    let m;
    try {
      m = JSON.parse(data);
    } catch {
      return this.send(ws, { type: "error", message: "That message was not JSON." });
    }
    if (!m || typeof m !== "object") return;
    const a = ws.deserializeAttachment() ?? {};
    if (m.type === "hello") return this.hello(ws, a, m);
    if (!a.id || a.left) return this.send(ws, { type: "error", message: "Say hello first." });
    if (m.type === "update") return this.update(ws, a, m);
    if (m.type === "chat") return this.chat(ws, a, m);
  }

  async hello(ws, a, m) {
    if (a.id) return;
    const taken = new Set(this.people(ws).map(({ attachment }) => attachment.id));
    // A reconnecting tab keeps its id, so its media namespaces stay valid.
    const id = typeof m.resume === "string" && /^[0-9a-f]{8}$/.test(m.resume) && !taken.has(m.resume) ? m.resume : peerId();
    const prefix = `moqqy/meet/${this.meta("code")}/${id}`;
    const state = {
      ...a,
      id,
      prefix,
      name: cleanName(m.name),
      mic: !!m.mic,
      cam: !!m.cam,
      hand: !!m.hand,
      media: {},
      joinedAt: Number.isFinite(m.joinedAt) && m.resume === id ? m.joinedAt : Date.now(),
    };
    if (m.media && m.resume === id) state.media = cleanMedia(m.media);
    ws.serializeAttachment(state);
    this.setMeta("used", Date.now());
    // Back within the grace time: no "left" and no second "joined".
    const back = this.sql.exec(`DELETE FROM leaving WHERE id = ? RETURNING id`, id).toArray().length > 0;
    this.send(ws, {
      type: "welcome",
      self: publicPeer(state),
      namespace: `moqqy/meet/${this.meta("code")}`,
      prefix,
      relay: a.relay || null,
      peers: this.people(ws).map(({ attachment }) => publicPeer(attachment)),
      chat: this.recentChat(),
    });
    this.broadcast({ type: "join", peer: publicPeer(state), back }, ws);
    if (!back) this.say("join", id, state.name);
    await this.schedule();
  }

  update(ws, a, m) {
    if ("name" in m) a.name = cleanName(m.name);
    for (const key of ["mic", "cam", "hand"]) if (key in m) a[key] = !!m[key];
    if ("media" in m) a.media = cleanMedia(m.media);
    ws.serializeAttachment(a);
    this.broadcast({ type: "update", peer: publicPeer(a) });
  }

  chat(ws, a, m) {
    const text = cleanText(m.text);
    if (text) this.say("text", a.id, a.name, text);
  }

  async leave(ws) {
    const a = ws.deserializeAttachment();
    if (!a?.id || a.left) return;
    a.left = true;
    try {
      ws.serializeAttachment(a);
    } catch {
      // A closed socket may refuse it; the flag is only a guard.
    }
    this.broadcast({ type: "leave", id: a.id }, ws);
    const now = Date.now();
    this.sql.exec(`INSERT OR REPLACE INTO leaving (id, name, at) VALUES (?, ?, ?)`, a.id, a.name, now);
    if (this.people(ws).length === 0) this.setMeta("used", now);
    await this.schedule();
  }

  /** Writes the "left" lines whose grace time is over. */
  flushLeaving(now = Date.now()) {
    const present = new Set(this.people().map(({ attachment }) => attachment.id));
    const due = this.sql.exec(`SELECT id, name FROM leaving WHERE at <= ? ORDER BY at`, now - LEAVE_GRACE_MS).toArray();
    for (const { id, name } of due) {
      this.sql.exec(`DELETE FROM leaving WHERE id = ?`, id);
      if (!present.has(id)) this.say("leave", id, name);
    }
  }

  /**
   * Sets the one alarm to the next thing due: a "left" line, the chat
   * clear-out of an empty meeting, or the deletion of an unused one.
   */
  async schedule() {
    const next = this.sql.exec(`SELECT MIN(at) AS at FROM leaving`).toArray()[0]?.at;
    if (next != null) return this.ctx.storage.setAlarm(next + LEAVE_GRACE_MS);
    if (this.people().length) return this.ctx.storage.deleteAlarm();
    const used = Number(this.meta("used") ?? Date.now());
    const chat = this.sql.exec(`SELECT COUNT(*) AS n FROM chat`).toArray()[0]?.n ?? 0;
    return this.ctx.storage.setAlarm(chat ? used + CHAT_KEPT_MS : used + ROOM_KEPT_MS);
  }

  async webSocketClose(ws, code) {
    await this.leave(ws);
    try {
      ws.close(code === 1005 || code === 1006 ? 1000 : code, "bye");
    } catch {
      // Already closed.
    }
  }

  async webSocketError(ws) {
    await this.leave(ws);
  }

  /** Writes due "left" lines, clears an empty meeting's chat, and deletes a meeting left unused. */
  async alarm() {
    const now = Date.now();
    this.flushLeaving(now);
    if (!this.people().length && !this.sql.exec(`SELECT 1 FROM leaving LIMIT 1`).toArray().length) {
      const used = Number(this.meta("used") ?? 0);
      if (now - used >= ROOM_KEPT_MS) {
        await this.ctx.storage.deleteAlarm();
        await this.ctx.storage.deleteAll();
        return;
      }
      if (now - used >= CHAT_KEPT_MS) this.sql.exec(`DELETE FROM chat`);
    }
    await this.schedule();
  }
}

/**
 * The Worker's side of Meet: the /api/meet routes and the meeting pages.
 * Returns null for any other path.
 *
 * `tools` comes from the main Worker: json (a Response with its security
 * headers), verify (a Turnstile check), relayUrl (the publish-and-subscribe
 * relay URL, or null) and createCheck (whether creating needs a check, and
 * its site key).
 */
export async function meetFetch(request, env, url, tools) {
  const { pathname } = url;
  if (pathname === "/meet" || pathname === "/meet/index.html") {
    return Response.redirect(new URL("/meet/", url).toString(), 301);
  }
  const segment = pathname.startsWith("/meet/") ? pathname.slice(6).replace(/\/$/, "") : "";
  if (segment && !segment.includes("/") && !CODE_PATTERN.test(segment) && !/\.[a-z0-9]+$/i.test(segment)) {
    // A typed link with capitals or without dashes goes to the real one.
    const code = parseCode(segment);
    if (code) return Response.redirect(new URL(`/meet/${code}`, url).toString(), 301);
  }
  if (CODE_PATTERN.test(segment)) {
    if (request.method !== "GET" && request.method !== "HEAD") return tools.json({ error: "method not allowed" }, 405, { Allow: "GET" });
    const page = await env.ASSETS.fetch(new Request(new URL("/meet/", url), { headers: request.headers }));
    return tools.page(page);
  }
  if (!pathname.startsWith("/api/meet")) return null;

  const rooms = env.MEET_ROOM;
  const unavailable = () => tools.json({ error: "Meetings are not available on this server." }, 503);

  if (pathname === "/api/meet/config") {
    const check = tools.createCheck();
    return tools.json({ rooms: !!rooms, media: !!tools.relayUrl(), create: check ? { turnstileSiteKey: check } : null });
  }

  if (pathname === "/api/meet") {
    if (request.method !== "POST") return tools.json({ error: "method not allowed" }, 405, { Allow: "POST" });
    if (!rooms) return unavailable();
    if (!tools.createCheck()) return tools.json({ error: "Creating meetings is not set up on this server." }, 503);
    let token = "";
    try {
      token = String((await request.json()).turnstile ?? "");
    } catch {
      // Handled below as a missing token.
    }
    if (!token || token.length > 2048) return tools.json({ error: "The bot check did not run. Reload the page and try again." }, 400);
    if (!(await tools.verify(token, request.headers.get("CF-Connecting-IP") || ""))) {
      return tools.json({ error: "The bot check failed. Reload the page and try again." }, 403);
    }
    // A clash is unlikely (23^9 codes), but a taken code gets another.
    for (let i = 0; i < 5; i++) {
      const code = meetingCode();
      const r = await rooms.get(rooms.idFromName(code)).fetch("https://room/create", { method: "POST", headers: { "X-Meet-Code": code } });
      if (r.ok) return tools.json({ code, url: new URL(`/meet/${code}`, url).toString() }, 201);
    }
    return tools.json({ error: "Could not make a meeting. Try again." }, 500);
  }

  const match = pathname.match(/^\/api\/meet\/([a-z-]+)(\/ws)?$/);
  if (!match || !CODE_PATTERN.test(match[1])) return tools.json({ error: "not found" }, 404);
  if (!rooms) return unavailable();
  const stub = rooms.get(rooms.idFromName(match[1]));
  if (match[2]) {
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") return tools.json({ error: "Expected a WebSocket." }, 426);
    const headers = new Headers({ Upgrade: "websocket", "X-Meet-Relay": tools.relayUrl() || "" });
    for (const name of ["Sec-WebSocket-Key", "Sec-WebSocket-Version", "Sec-WebSocket-Extensions", "Sec-WebSocket-Protocol"]) {
      const v = request.headers.get(name);
      if (v) headers.set(name, v);
    }
    return stub.fetch(new Request("https://room/ws", { headers }));
  }
  if (request.method !== "GET") return tools.json({ error: "method not allowed" }, 405, { Allow: "GET" });
  const info = await stub.fetch("https://room/info");
  return tools.json(await info.json(), info.status);
}
