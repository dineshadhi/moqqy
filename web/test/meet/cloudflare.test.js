// The Cloudflare side: the MeetRoom Durable Object (with in-memory stand-ins
// for its storage and WebSockets) and the fetch handler's routes.

import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { MeetRoom, createMeetHandler, createMeetRoom, verifyTurnstile } from "../../src/meet/server/cloudflare.js";
import { MemoryStorage } from "../../src/meet/server/memory.js";
import { CloseCodes } from "../../src/meet/protocol.js";

// --- Workers runtime stand-ins -------------------------------------------

class FakeSocket {
  constructor() {
    this.readyState = 1;
    this.attachment = null;
    this.got = [];
    this.closedWith = null;
  }
  accept() {}
  send(text) {
    this.got.push(JSON.parse(text));
  }
  close(code, reason) {
    this.readyState = 3;
    this.closedWith ??= { code, reason };
  }
  serializeAttachment(v) {
    this.attachment = structuredClone(v);
  }
  deserializeAttachment() {
    return structuredClone(this.attachment);
  }
  last(type) {
    return this.got.filter((m) => m.type === type).at(-1);
  }
}

const RealResponse = globalThis.Response;
before(() => {
  globalThis.WebSocketPair = class {
    constructor() {
      this[0] = new FakeSocket();
      this[1] = new FakeSocket();
    }
  };
  // The Workers runtime allows status 101 with a webSocket; Node's Response does not.
  globalThis.Response = class extends RealResponse {
    constructor(body, init = {}) {
      super(body, init.status === 101 ? { ...init, status: 200 } : init);
      if (init.status === 101) {
        Object.defineProperty(this, "status", { value: 101 });
        this.webSocket = init.webSocket;
      }
    }
  };
});
after(() => {
  delete globalThis.WebSocketPair;
  globalThis.Response = RealResponse;
});

function fakeCtx() {
  const sockets = [];
  return {
    storage: new MemoryStorage(),
    sockets,
    acceptWebSocket: (ws) => sockets.push(ws),
    getWebSockets: () => sockets,
    setWebSocketAutoResponse() {},
  };
}

/** A Durable Object namespace whose stubs are real MeetRoom objects. */
function fakeNamespace(Class = MeetRoom) {
  const objects = new Map();
  return {
    objects,
    idFromName: (name) => name,
    get(id) {
      if (!objects.has(id)) objects.set(id, new Class(fakeCtx(), {}));
      const obj = objects.get(id);
      return { fetch: (input, init) => obj.fetch(input instanceof Request ? input : new Request(input, init)) };
    },
  };
}

function wsRequest(url, headers = {}) {
  return new Request(url, { headers: { Upgrade: "websocket", "Sec-WebSocket-Key": "abc", ...headers } });
}

// --- Durable Object -------------------------------------------------------

test("the Durable Object makes a room, takes WebSockets and runs the room", async () => {
  const ctx = fakeCtx();
  const room = new MeetRoom(ctx, {});
  const made = await room.fetch(new Request("https://room/create", { method: "POST", headers: { "X-Meet-Room": "kfr-tmb-wad" } }));
  assert.equal(made.status, 201);
  const again = await room.fetch(new Request("https://room/create", { method: "POST", headers: { "X-Meet-Room": "kfr-tmb-wad" } }));
  assert.equal(again.status, 409);

  const r = await room.fetch(wsRequest("https://room/ws", { "X-Meet-Room": "kfr-tmb-wad", "X-Meet-Relay": "https://relay.test/t", "X-Meet-Identity": JSON.stringify({ name: "Ada" }) }));
  assert.equal(r.status, 101);
  const ada = ctx.sockets[0];
  await room.webSocketMessage(ada, JSON.stringify({ type: "hello", name: "ignored" }));
  const w = ada.last("welcome");
  assert.equal(w.self.name, "Ada");
  assert.equal(w.relay, "https://relay.test/t");
  assert.equal(w.namespace, "moqqy/meet/kfr-tmb-wad");

  const info = await (await room.fetch(new Request("https://room/info"))).json();
  assert.deepEqual(info, { exists: true, count: 1, people: ["Ada"] });

  await room.webSocketClose(ada, 1006);
  assert.equal(ada.closedWith.code, 1000);
  assert.ok((await ctx.storage.list({ prefix: "leaving:" })).size === 1);
  await room.alarm();
});

test("the Durable Object closes sockets to rooms that do not exist with 4404", async () => {
  const ctx = fakeCtx();
  const room = new MeetRoom(ctx, {});
  const Pair = globalThis.WebSocketPair;
  let refused;
  globalThis.WebSocketPair = class extends Pair {
    constructor() {
      super();
      refused = this[1];
    }
  };
  try {
    const response = await room.fetch(wsRequest("https://room/ws", { "X-Meet-Room": "kfr-tmb-wad" }));
    assert.equal(response.status, 101);
    assert.equal(ctx.sockets.length, 0);
    assert.equal(refused.closedWith.code, CloseCodes.NOT_FOUND);
  } finally {
    globalThis.WebSocketPair = Pair;
  }
});

test("room options reach the Durable Object", async () => {
  const Small = createMeetRoom({ maxParticipants: 1, namespacePrefix: "acme" });
  const ctx = fakeCtx();
  const room = new Small(ctx, {});
  await room.fetch(new Request("https://room/create", { method: "POST", headers: { "X-Meet-Room": "r1" } }));
  for (let i = 0; i < 2; i++) {
    await room.fetch(wsRequest("https://room/ws", { "X-Meet-Room": "r1" }));
    await room.webSocketMessage(ctx.sockets[i], JSON.stringify({ type: "hello" }));
  }
  assert.equal(ctx.sockets[0].last("welcome").namespace, "acme/r1");
  assert.equal(ctx.sockets[1].closedWith.code, CloseCodes.FULL);
});

test("room options can come from the Worker's env", async () => {
  const FromEnv = createMeetRoom((env) => ({ maxParticipants: Number(env.MAX), namespacePrefix: env.PREFIX }));
  const ctx = fakeCtx();
  const room = new FromEnv(ctx, { MAX: "1", PREFIX: "team/calls" });
  await room.fetch(new Request("https://room/create", { method: "POST", headers: { "X-Meet-Room": "r1" } }));
  for (let i = 0; i < 2; i++) {
    await room.fetch(wsRequest("https://room/ws", { "X-Meet-Room": "r1" }));
    await room.webSocketMessage(ctx.sockets[i], JSON.stringify({ type: "hello" }));
  }
  assert.equal(ctx.sockets[0].last("welcome").namespace, "team/calls/r1");
  assert.equal(ctx.sockets[1].closedWith.code, CloseCodes.FULL);
});

test("the app can remove someone through the Durable Object", async () => {
  const ctx = fakeCtx();
  const room = new MeetRoom(ctx, {});
  await room.fetch(new Request("https://room/create", { method: "POST", headers: { "X-Meet-Room": "r" } }));
  await room.fetch(wsRequest("https://room/ws", { "X-Meet-Room": "r" }));
  await room.webSocketMessage(ctx.sockets[0], JSON.stringify({ type: "hello" }));
  const id = ctx.sockets[0].last("welcome").self.id;
  const r = await room.fetch(new Request("https://room/remove", { method: "POST", body: JSON.stringify({ id }) }));
  assert.deepEqual(await r.json(), { removed: true });
  assert.equal(ctx.sockets[0].closedWith.code, CloseCodes.REMOVED);
});

// --- Fetch handler --------------------------------------------------------

test("other paths are left to the app", async () => {
  const meet = createMeetHandler();
  assert.equal(await meet(new Request("https://a.test/"), { MEET_ROOM: fakeNamespace() }), null);
  assert.equal(await meet(new Request("https://a.test/api/meeting"), { MEET_ROOM: fakeNamespace() }), null);
});

test("without a binding the routes say so", async () => {
  const meet = createMeetHandler();
  const r = await meet(new Request("https://a.test/api/meet", { method: "POST" }), {});
  assert.equal(r.status, 503);
});

test("POST makes a room with a meeting code, and GET tells whether it exists", async () => {
  const meet = createMeetHandler();
  const env = { MEET_ROOM: fakeNamespace() };
  const r = await meet(new Request("https://a.test/api/meet", { method: "POST" }), env);
  assert.equal(r.status, 201);
  const { room } = await r.json();
  assert.match(room, /^[a-z]{3}-[a-z]{3}-[a-z]{3}$/);
  const info = await meet(new Request(`https://a.test/api/meet/${room}`), env);
  assert.deepEqual(await info.json(), { exists: true, count: 0, people: [] });
  const missing = await meet(new Request("https://a.test/api/meet/zzz-zzz-zzz"), env);
  assert.deepEqual(await missing.json(), { exists: false });
  const bad = await meet(new Request("https://a.test/api/meet/not-a-code"), env);
  assert.equal(bad.status, 404);
  const wrong = await meet(new Request("https://a.test/api/meet"), env);
  assert.equal(wrong.status, 405);
});

test("authorizeCreate can refuse, and custom ids work when allowed", async () => {
  const env = { MEET_ROOM: fakeNamespace() };
  const closed = createMeetHandler({ authorizeCreate: async () => false });
  assert.equal((await closed(new Request("https://a.test/api/meet", { method: "POST" }), env)).status, 403);
  const custom = createMeetHandler({ customIds: true, roomIdPattern: /^[a-z0-9-]{3,40}$/ });
  const post = (id) => custom(new Request("https://a.test/api/meet", { method: "POST", body: JSON.stringify({ id }) }), env);
  const r = await post("team-standup");
  assert.equal(r.status, 201);
  assert.deepEqual(await r.json(), { room: "team-standup" });
  assert.equal((await post("team-standup")).status, 409);
  assert.equal((await post("Bad Id!")).status, 400);
});

test("joining passes the relay URL and the join check's identity to the room", async () => {
  const env = { MEET_ROOM: fakeNamespace(), RELAY: "https://relay.test/secret" };
  const meet = createMeetHandler({
    basePath: "/calls/",
    relayUrl: (env, room) => `${env.RELAY}?room=${room}`,
    authorizeJoin: async (request) => (request.headers.get("Authorization") === "Bearer ok" ? { name: "Verified Ada", metadata: { uid: 7 } } : false),
  });
  const r = await meet(new Request("https://a.test/calls", { method: "POST" }), env);
  const { room } = await r.json();
  const denied = await meet(wsRequest(`https://a.test/calls/${room}/ws`), env);
  assert.equal(denied.status, 101);
  assert.equal(denied.webSocket.readyState, 1); // the client end; the server end closed it
  const ok = await meet(wsRequest(`https://a.test/calls/${room}/ws`, { Authorization: "Bearer ok" }), env);
  assert.equal(ok.status, 101);
  const obj = env.MEET_ROOM.objects.get(room);
  const socket = obj.ctx.sockets.at(-1);
  await obj.webSocketMessage(socket, JSON.stringify({ type: "hello", name: "Mallory" }));
  const w = socket.last("welcome");
  assert.equal(w.relay, `https://relay.test/secret?room=${room}`);
  assert.equal(w.self.name, "Verified Ada");
  assert.deepEqual(w.self.metadata, { uid: 7 });
  const notWs = await meet(new Request(`https://a.test/calls/${room}/ws`), env);
  assert.equal(notWs.status, 426);
});

test("a room's info gives the relay URL to someone allowed in, so the page can reach it before joining", async () => {
  const env = { MEET_ROOM: fakeNamespace(), RELAY: "https://relay.test/secret" };
  const meet = createMeetHandler({
    relayUrl: (env, room) => `${env.RELAY}?room=${room}`,
    authorizeJoin: async (request) => request.headers.get("Authorization") === "Bearer ok",
  });
  const { room } = await (await meet(new Request("https://a.test/api/meet", { method: "POST" }), env)).json();
  const allowed = await (await meet(new Request(`https://a.test/api/meet/${room}`, { headers: { Authorization: "Bearer ok" } }), env)).json();
  assert.equal(allowed.relay, `https://relay.test/secret?room=${room}`);
  const refused = await (await meet(new Request(`https://a.test/api/meet/${room}`), env)).json();
  assert.equal(refused.exists, true);
  assert.equal(refused.relay, undefined);
  const missing = await (await meet(new Request("https://a.test/api/meet/zzz-zzz-zzz", { headers: { Authorization: "Bearer ok" } }), env)).json();
  assert.deepEqual(missing, { exists: false });
});

test("a refused join closes the socket with 4403", async () => {
  let closed = null;
  globalThis.WebSocketPair = class {
    constructor() {
      this[0] = new FakeSocket();
      this[1] = new FakeSocket();
      const server = this[1];
      const close = server.close.bind(server);
      server.close = (code, reason) => {
        closed = code;
        close(code, reason);
      };
    }
  };
  const meet = createMeetHandler({ authorizeJoin: async () => false });
  await meet(wsRequest("https://a.test/api/meet/kfr-tmb-wad/ws"), { MEET_ROOM: fakeNamespace() });
  assert.equal(closed, CloseCodes.FORBIDDEN);
});

test("autoCreate makes the room on first join", async () => {
  const env = { MEET_ROOM: fakeNamespace() };
  const meet = createMeetHandler({ autoCreate: true });
  await meet(wsRequest("https://a.test/api/meet/kfr-tmb-wad/ws"), env);
  const info = await meet(new Request("https://a.test/api/meet/kfr-tmb-wad"), env);
  assert.equal((await info.json()).exists, true);
});

test("Turnstile checks pass the token and action through", async () => {
  const calls = [];
  const fetchFn = async (url, init) => {
    calls.push({ url, body: Object.fromEntries(init.body) });
    return { json: async () => ({ success: true, action: "create-meeting" }) };
  };
  assert.equal(await verifyTurnstile("tok", "sec", { ip: "1.2.3.4", action: "create-meeting", fetch: fetchFn }), true);
  assert.deepEqual(calls[0].body, { secret: "sec", response: "tok", remoteip: "1.2.3.4" });
  assert.equal(await verifyTurnstile("tok", "sec", { action: "other", fetch: fetchFn }), false);
  assert.equal(await verifyTurnstile("", "sec", { fetch: fetchFn }), false);
  assert.equal(await verifyTurnstile("tok", "sec", { fetch: async () => { throw new Error("down"); } }), false);
});
