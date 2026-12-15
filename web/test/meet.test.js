// Moqqy Meet: meeting codes, the MeetRoom Durable Object (with an in-memory
// stand-in for its SQLite storage and WebSockets) and the /api/meet routes.

import { test } from "node:test";
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import worker from "../worker/index.js";
import {
  CHAT_KEPT_MS,
  CODE_PATTERN,
  LEAVE_GRACE_MS,
  MeetRoom,
  ROOM_KEPT_MS,
  cleanMedia,
  cleanName,
  cleanText,
  meetFetch,
  meetingCode,
  parseCode,
} from "../worker/meet.js";

// ---------------------------------------------------------------------
// Codes and cleaning
// ---------------------------------------------------------------------

test("meeting codes are nine easy letters in threes", () => {
  const seen = new Set();
  for (let i = 0; i < 500; i++) {
    const code = meetingCode();
    assert.match(code, CODE_PATTERN);
    assert.doesNotMatch(code, /[ilo]/);
    seen.add(code);
  }
  assert.equal(seen.size, 500);
});

test("typed codes and links become the code", () => {
  assert.equal(parseCode("kfr-tmb-wad"), "kfr-tmb-wad");
  assert.equal(parseCode("  KFR TMB WAD "), "kfr-tmb-wad");
  assert.equal(parseCode("kfrtmbwad"), "kfr-tmb-wad");
  assert.equal(parseCode("https://moqqy.com/meet/kfr-tmb-wad?x=1"), "kfr-tmb-wad");
  assert.equal(parseCode("moqqy.com/meet/KFRTMBWAD"), "kfr-tmb-wad");
  assert.equal(parseCode("kfr-tmb-wa"), null);
  assert.equal(parseCode("kil-tmb-wad"), null, "i, l and o are never in a code");
  assert.equal(parseCode(""), null);
  assert.equal(parseCode(undefined), null);
});

test("names and messages are cleaned", () => {
  assert.equal(cleanName("  Ada\n  Lovelace "), "Ada Lovelace");
  assert.equal(cleanName(""), "Guest");
  assert.equal(cleanName("x".repeat(200)).length, 60);
  assert.equal(cleanName("a‮b"), "a b");
  assert.equal(cleanText("  hi\r\nthere\n\n\n\nyou \u0007"), "hi\nthere\n\nyou");
  assert.equal(cleanText("x".repeat(5000)).length, 2000);
});

test("media lists only the three tracks, each with a run number", () => {
  assert.deepEqual(cleanMedia({ audio: 1734000000000, video: 5, screen: 0, other: 3 }), { audio: 1734000000000, video: 5 });
  assert.deepEqual(cleanMedia({ audio: "1", video: -1, screen: 1.5 }), {});
  assert.deepEqual(cleanMedia(null), {});
});

// ---------------------------------------------------------------------
// A stand-in Durable Object: real SQLite, fake sockets and alarms
// ---------------------------------------------------------------------

function sqlStorage() {
  const db = new DatabaseSync(":memory:");
  return {
    exec(query, ...params) {
      const stmt = db.prepare(query);
      if (/^\s*(SELECT|INSERT[\s\S]*RETURNING|DELETE[\s\S]*RETURNING)/i.test(query)) {
        const rows = stmt.all(...params);
        return { toArray: () => rows };
      }
      stmt.run(...params);
      return { toArray: () => [] };
    },
  };
}

class FakeSocket {
  constructor(ctx) {
    this.ctx = ctx;
    this.readyState = 1;
    this.sent = [];
    this.attachment = null;
  }
  send(text) {
    if (this.readyState !== 1) throw new Error("closed");
    this.sent.push(text === "pong" ? text : JSON.parse(text));
  }
  serializeAttachment(v) {
    this.attachment = structuredClone(v);
  }
  deserializeAttachment() {
    return structuredClone(this.attachment);
  }
  close() {
    this.readyState = 3;
  }
  of(type) {
    return this.sent.filter((m) => m.type === type);
  }
}

function room() {
  const sockets = new Set();
  const storage = {
    sql: sqlStorage(),
    alarm: null,
    async setAlarm(at) {
      this.alarm = at;
    },
    async deleteAlarm() {
      this.alarm = null;
    },
    async deleteAll() {
      this.deleted = true;
    },
  };
  const ctx = {
    storage,
    acceptWebSocket: (ws) => sockets.add(ws),
    getWebSockets: () => [...sockets],
    setWebSocketAutoResponse() {},
  };
  const r = new MeetRoom(ctx, {});
  r.sockets = sockets;
  r.join = async (hello = {}) => {
    const ws = new FakeSocket(ctx);
    sockets.add(ws);
    ws.serializeAttachment({ relay: "https://relay.example/pubsub", id: null });
    await r.webSocketMessage(ws, JSON.stringify({ type: "hello", name: "Guest", mic: true, cam: true, ...hello }));
    return ws;
  };
  r.drop = async (ws) => {
    ws.readyState = 3;
    await r.webSocketClose(ws, 1006);
    sockets.delete(ws);
  };
  return r;
}

async function created(code = "kfr-tmb-wad") {
  const r = room();
  const res = await r.fetch(new Request("https://room/create", { method: "POST", headers: { "X-Meet-Code": code } }));
  assert.equal(res.status, 200);
  return r;
}

// ---------------------------------------------------------------------
// MeetRoom
// ---------------------------------------------------------------------

test("a room exists only once created, and only once", async () => {
  const r = room();
  assert.deepEqual(await (await r.fetch(new Request("https://room/info"))).json(), { exists: false });
  assert.equal((await r.fetch(new Request("https://room/ws", { headers: { Upgrade: "websocket" } }))).status, 404);
  const bad = await r.fetch(new Request("https://room/create", { method: "POST", headers: { "X-Meet-Code": "nope" } }));
  assert.equal(bad.status, 400);
  await r.fetch(new Request("https://room/create", { method: "POST", headers: { "X-Meet-Code": "kfr-tmb-wad" } }));
  assert.equal(r.ctx.storage.alarm > Date.now() + ROOM_KEPT_MS - 5000, true);
  const again = await r.fetch(new Request("https://room/create", { method: "POST", headers: { "X-Meet-Code": "kfr-tmb-wad" } }));
  assert.equal(again.status, 409);
});

test("joining: welcome with the namespaces, and everyone else hears of it", async () => {
  const r = await created();
  const ada = await r.join({ name: "Ada" });
  const [welcome] = ada.of("welcome");
  assert.equal(welcome.namespace, "moqqy/meet/kfr-tmb-wad");
  assert.equal(welcome.prefix, `moqqy/meet/kfr-tmb-wad/${welcome.self.id}`);
  assert.equal(welcome.relay, "https://relay.example/pubsub");
  assert.deepEqual(welcome.peers, []);
  assert.equal(welcome.self.name, "Ada");

  const bob = await r.join({ name: "Bob", cam: false });
  const bobWelcome = bob.of("welcome")[0];
  assert.deepEqual(bobWelcome.peers.map((p) => p.name), ["Ada"]);
  const [join] = ada.of("join");
  assert.equal(join.peer.name, "Bob");
  assert.equal(join.peer.cam, false);
  assert.equal(join.back, false);

  // "Bob joined" is a chat line, kept for people who come later.
  const lines = ada.of("chat").map((m) => m.message);
  assert.deepEqual(lines.map((m) => [m.kind, m.name]), [["join", "Ada"], ["join", "Bob"]]);
  const info = await (await r.fetch(new Request("https://room/info"))).json();
  assert.deepEqual(info, { exists: true, count: 2, people: ["Ada", "Bob"] });
});

test("updates and media go to everyone; bad media is dropped", async () => {
  const r = await created();
  const ada = await r.join({ name: "Ada" });
  const bob = await r.join({ name: "Bob" });
  await r.webSocketMessage(ada, JSON.stringify({ type: "update", mic: false, hand: true, media: { audio: 11, video: 12, evil: "x" } }));
  const [update] = bob.of("update");
  assert.equal(update.peer.mic, false);
  assert.equal(update.peer.hand, true);
  assert.deepEqual(update.peer.media, { audio: 11, video: 12 });
  // The sender hears it too, to confirm.
  assert.equal(ada.of("update").length, 1);
});

test("chat: kept, cleaned, sent to everyone and to later joiners", async () => {
  const r = await created();
  const ada = await r.join({ name: "Ada" });
  await r.webSocketMessage(ada, JSON.stringify({ type: "chat", text: "  hello  " }));
  await r.webSocketMessage(ada, JSON.stringify({ type: "chat", text: "   " }));
  const texts = ada.of("chat").map((m) => m.message).filter((m) => m.kind === "text");
  assert.deepEqual(texts.map((m) => m.text), ["hello"]);
  const bob = await r.join({ name: "Bob" });
  const history = bob.of("welcome")[0].chat;
  assert.deepEqual(history.map((m) => [m.kind, m.name, m.text]), [["join", "Ada", ""], ["text", "Ada", "hello"]]);
});

test("nothing but hello before hello, and bad input is refused", async () => {
  const r = await created();
  const ws = new FakeSocket(r.ctx);
  r.sockets.add(ws);
  ws.serializeAttachment({ relay: "", id: null });
  await r.webSocketMessage(ws, JSON.stringify({ type: "chat", text: "hi" }));
  await r.webSocketMessage(ws, "not json");
  await r.webSocketMessage(ws, "x".repeat(9000));
  await r.webSocketMessage(ws, new ArrayBuffer(4));
  assert.equal(ws.of("error").length, 4);
  assert.equal(ws.of("chat").length, 0);
});

test("leaving: tiles go at once, the chat line after the grace time", async () => {
  const r = await created();
  const ada = await r.join({ name: "Ada" });
  const bob = await r.join({ name: "Bob" });
  const bobId = bob.of("welcome")[0].self.id;
  await r.drop(bob);
  assert.deepEqual(ada.of("leave"), [{ type: "leave", id: bobId }]);
  assert.equal(ada.of("chat").some((m) => m.message.kind === "leave"), false);
  const due = r.ctx.storage.alarm;
  assert.ok(due >= Date.now() + LEAVE_GRACE_MS - 1000 && due <= Date.now() + LEAVE_GRACE_MS + 1000);

  // Too soon: nothing yet.
  await r.alarm();
  assert.equal(ada.of("chat").some((m) => m.message.kind === "leave"), false);
  // Later: "Bob left".
  r.sql.exec(`UPDATE leaving SET at = at - ?`, LEAVE_GRACE_MS + 1);
  await r.alarm();
  const left = ada.of("chat").map((m) => m.message).filter((m) => m.kind === "leave");
  assert.deepEqual(left.map((m) => m.name), ["Bob"]);
});

test("a reload within the grace time is not a leave and a join", async () => {
  const r = await created();
  const ada = await r.join({ name: "Ada" });
  const bob = await r.join({ name: "Bob" });
  const bobId = bob.of("welcome")[0].self.id;
  await r.drop(bob);
  const back = await r.join({ name: "Bob", resume: bobId, joinedAt: 123, media: { video: 9 } });
  const welcome = back.of("welcome")[0];
  assert.equal(welcome.self.id, bobId, "the same id, so the same namespace");
  assert.equal(welcome.self.joinedAt, 123);
  assert.deepEqual(welcome.self.media, { video: 9 });
  assert.equal(ada.of("join").at(-1).back, true);
  r.sql.exec(`UPDATE leaving SET at = at - ?`, LEAVE_GRACE_MS + 1);
  await r.alarm();
  const kinds = ada.of("chat").map((m) => [m.message.kind, m.message.name]);
  assert.deepEqual(kinds, [["join", "Ada"], ["join", "Bob"]]);
});

test("an id in use cannot be taken by someone else", async () => {
  const r = await created();
  const ada = await r.join({ name: "Ada" });
  const adaId = ada.of("welcome")[0].self.id;
  const eve = await r.join({ name: "Eve", resume: adaId });
  assert.notEqual(eve.of("welcome")[0].self.id, adaId);
});

test("an empty room clears its chat after a day and is deleted after thirty days unused", async () => {
  const r = await created();
  const ada = await r.join({ name: "Ada" });
  await r.webSocketMessage(ada, JSON.stringify({ type: "chat", text: "hi" }));
  await r.drop(ada);
  r.sql.exec(`UPDATE leaving SET at = at - ?`, LEAVE_GRACE_MS + 1);
  await r.alarm();
  // The chat waits a day.
  assert.ok(Math.abs(r.ctx.storage.alarm - (Date.now() + CHAT_KEPT_MS)) < 5000);
  r.setMeta("used", Date.now() - CHAT_KEPT_MS - 1);
  await r.alarm();
  assert.equal(r.sql.exec(`SELECT COUNT(*) AS n FROM chat`).toArray()[0].n, 0);
  assert.ok(r.ctx.storage.alarm > Date.now() + ROOM_KEPT_MS - CHAT_KEPT_MS - 5000);
  r.setMeta("used", Date.now() - ROOM_KEPT_MS - 1);
  await r.alarm();
  assert.equal(r.ctx.storage.deleted, true);
});

test("a room with people in it is never cleared", async () => {
  const r = await created();
  await r.join({ name: "Ada" });
  r.setMeta("used", Date.now() - ROOM_KEPT_MS - 1);
  await r.alarm();
  assert.notEqual(r.ctx.storage.deleted, true);
  assert.equal(r.ctx.storage.alarm, null);
});

// ---------------------------------------------------------------------
// Routes
// ---------------------------------------------------------------------

function namespaceStub() {
  const rooms = new Map();
  return {
    rooms,
    idFromName: (name) => name,
    get: (id) => {
      if (!rooms.has(id)) rooms.set(id, room());
      const r = rooms.get(id);
      return { fetch: (input, init) => r.fetch(input instanceof Request ? input : new Request(input, init)) };
    },
  };
}

const assets = { fetch: async (req) => new Response(`asset ${new URL(req.url).pathname}`, { headers: { "Content-Type": "text/html" } }) };

function env(extra = {}) {
  return {
    ASSETS: assets,
    MEET_ROOM: namespaceStub(),
    MOQQY_RELAY_BASE: "https://relay.example",
    MOQQY_RELAY_PUB_SUB_TOKEN: "pubsub",
    TURNSTILE_SITE_KEY: "site-key",
    TURNSTILE_SECRET_KEY: "secret-key",
    ...extra,
  };
}

/** Turnstile's siteverify, answered here. */
async function withSiteverify(answer, fn) {
  const real = globalThis.fetch;
  const calls = [];
  globalThis.fetch = async (url, init) => {
    if (String(url).startsWith("https://challenges.cloudflare.com/turnstile/v0/siteverify")) {
      calls.push(init);
      return Response.json(answer);
    }
    return real(url, init);
  };
  try {
    return await fn(calls);
  } finally {
    globalThis.fetch = real;
  }
}

const create = (e, body = { turnstile: "token" }) =>
  worker.fetch(new Request("https://moqqy.com/api/meet", { method: "POST", body: JSON.stringify(body), headers: { "Content-Type": "application/json" } }), e);

test("/meet pages: the app at /meet/ and at every code, typed codes fixed", async () => {
  const e = env();
  const bare = await worker.fetch(new Request("https://moqqy.com/meet"), e);
  assert.equal(bare.status, 301);
  assert.equal(bare.headers.get("Location"), "https://moqqy.com/meet/");
  const page = await worker.fetch(new Request("https://moqqy.com/meet/kfr-tmb-wad"), e);
  assert.equal(await page.text(), "asset /meet/");
  assert.match(page.headers.get("Content-Security-Policy"), /script-src 'self'/);
  const typed = await worker.fetch(new Request("https://moqqy.com/meet/KFRTMBWAD"), e);
  assert.equal(typed.headers.get("Location"), "https://moqqy.com/meet/kfr-tmb-wad");
  const file = await worker.fetch(new Request("https://moqqy.com/meet/meet.js"), e);
  assert.equal(await file.text(), "asset /meet/meet.js");
});

test("/api/meet/config says what works", async () => {
  const on = await (await worker.fetch(new Request("https://moqqy.com/api/meet/config"), env())).json();
  assert.deepEqual(on, { rooms: true, media: true, create: { turnstileSiteKey: "site-key" } });
  const off = await (await worker.fetch(new Request("https://moqqy.com/api/meet/config"), { ASSETS: assets })).json();
  assert.deepEqual(off, { rooms: false, media: false, create: null });
});

test("creating a meeting needs a passing Turnstile check with the create action", async () => {
  const e = env();
  await withSiteverify({ success: true, action: "create-meeting" }, async (calls) => {
    const r = await create(e);
    assert.equal(r.status, 201);
    const { code, url } = await r.json();
    assert.match(code, CODE_PATTERN);
    assert.equal(url, `https://moqqy.com/meet/${code}`);
    assert.equal(calls.length, 1);
    const info = await (await worker.fetch(new Request(`https://moqqy.com/api/meet/${code}`), e)).json();
    assert.deepEqual(info, { exists: true, count: 0, people: [] });
  });
  await withSiteverify({ success: true, action: "publish" }, async () => {
    assert.equal((await create(e)).status, 403, "a token made for the demo does not create meetings");
  });
  await withSiteverify({ success: false }, async () => {
    assert.equal((await create(e)).status, 403);
  });
  assert.equal((await create(e, {})).status, 400);
  assert.equal((await create(env({ TURNSTILE_SECRET_KEY: undefined }))).status, 503);
  assert.equal((await create({ ASSETS: assets })).status, 503);
  const get = await worker.fetch(new Request("https://moqqy.com/api/meet"), e);
  assert.equal(get.status, 405);
});

test("joining needs no check, only a meeting that exists", async () => {
  const e = env();
  const missing = await (await worker.fetch(new Request("https://moqqy.com/api/meet/kfr-tmb-wad"), e)).json();
  assert.deepEqual(missing, { exists: false });
  const notWs = await worker.fetch(new Request("https://moqqy.com/api/meet/kfr-tmb-wad/ws"), e);
  assert.equal(notWs.status, 426);
  const badCode = await worker.fetch(new Request("https://moqqy.com/api/meet/abc/ws"), e);
  assert.equal(badCode.status, 404);
});

test("the socket request carries the relay URL to the room, and only there", async () => {
  let seen = null;
  const e = env({
    MEET_ROOM: { idFromName: (n) => n, get: () => ({ fetch: async (req) => ((seen = req), new Response("ok")) }) },
  });
  await worker.fetch(new Request("https://moqqy.com/api/meet/kfr-tmb-wad/ws", { headers: { Upgrade: "websocket", "Sec-WebSocket-Key": "k" } }), e);
  assert.equal(seen.headers.get("X-Meet-Relay"), "https://relay.example/pubsub");
  assert.equal(seen.headers.get("Sec-WebSocket-Key"), "k");
  // A token set only for Meet is used in its place.
  await worker.fetch(new Request("https://moqqy.com/api/meet/kfr-tmb-wad/ws", { headers: { Upgrade: "websocket" } }), env({ ...e, MOQQY_MEET_RELAY_TOKEN: "meet-only" }));
  assert.equal(seen.headers.get("X-Meet-Relay"), "https://relay.example/meet-only");
});

test("meetFetch leaves other paths alone", async () => {
  assert.equal(await meetFetch(new Request("https://moqqy.com/demo/"), {}, new URL("https://moqqy.com/demo/"), {}), null);
});
