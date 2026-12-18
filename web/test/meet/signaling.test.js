// The Room's WebSocket: hello, welcome, reconnecting and giving up.

import { test } from "node:test";
import assert from "node:assert/strict";
import { Signaling, socketUrl } from "../../src/meet/signaling.js";
import { CloseCodes } from "../../src/meet/protocol.js";
import { tick, until } from "./fakes.js";

/** A WebSocket class whose sockets the test drives by hand. */
function scripted() {
  const sockets = [];
  class WS {
    constructor(url) {
      this.url = url;
      this.readyState = 0;
      this.sent = [];
      sockets.push(this);
    }
    send(t) {
      this.sent.push(t);
    }
    close() {
      this.readyState = 3;
    }
    // Test controls:
    open() {
      this.readyState = 1;
      this.onopen?.({});
    }
    receive(m) {
      this.onmessage?.({ data: typeof m === "string" ? m : JSON.stringify(m) });
    }
    drop(code = 1006) {
      this.readyState = 3;
      this.onclose?.({ code });
    }
  }
  return { WS, sockets };
}

test("URLs become WebSocket URLs", () => {
  assert.equal(socketUrl("https://a.test/api/meet/x/ws"), "wss://a.test/api/meet/x/ws");
  assert.equal(socketUrl("http://a.test/ws"), "ws://a.test/ws");
  assert.equal(socketUrl("/api/meet/x/ws", "https://b.test/page"), "wss://b.test/api/meet/x/ws");
  assert.equal(socketUrl("wss://c.test/ws"), "wss://c.test/ws");
  assert.throws(() => socketUrl("ftp://d.test/"), /Not a WebSocket URL/);
});

test("it says hello on open and is connected after the welcome", async () => {
  const { WS, sockets } = scripted();
  const states = [];
  const s = new Signaling({ url: "wss://a.test/ws", WebSocket: WS, hello: () => ({ type: "hello", name: "Ada" }) });
  s.on("state", (st) => states.push(st));
  let welcome = null;
  s.on("welcome", (m) => (welcome = m));
  s.connect();
  sockets[0].open();
  assert.deepEqual(JSON.parse(sockets[0].sent[0]), { type: "hello", name: "Ada" });
  assert.equal(s.send({ type: "chat" }), false); // not welcomed yet
  sockets[0].receive({ type: "welcome", self: { id: "abcd0123" } });
  assert.equal(welcome.self.id, "abcd0123");
  assert.equal(s.state, "connected");
  assert.equal(s.send({ type: "chat", text: "hi" }), true);
  sockets[0].receive("pong"); // ignored
  sockets[0].receive("not json"); // ignored
  assert.deepEqual(states, ["connecting", "connected"]);
  s.close();
});

test("a dropped connection reconnects and says hello again", async () => {
  const { WS, sockets } = scripted();
  let hellos = 0;
  const s = new Signaling({ url: "wss://a.test/ws", WebSocket: WS, hello: () => ({ type: "hello", n: ++hellos }), backoff: () => 1 });
  const states = [];
  s.on("state", (st) => states.push(st));
  s.connect();
  sockets[0].open();
  sockets[0].receive({ type: "welcome", self: {} });
  sockets[0].drop();
  assert.equal(s.state, "reconnecting");
  await until(() => sockets.length === 2, "a second socket");
  sockets[1].open();
  assert.equal(JSON.parse(sockets[1].sent[0]).n, 2);
  sockets[1].receive({ type: "welcome", self: {} });
  assert.deepEqual(states, ["connecting", "connected", "reconnecting", "connected"]);
  s.close();
});

test("server close codes end it for good", async () => {
  for (const [code, reason] of [
    [CloseCodes.NOT_FOUND, "not-found"],
    [CloseCodes.FORBIDDEN, "forbidden"],
    [CloseCodes.REMOVED, "removed"],
    [CloseCodes.FULL, "full"],
  ]) {
    const { WS, sockets } = scripted();
    const s = new Signaling({ url: "wss://a.test/ws", WebSocket: WS, hello: () => ({}), backoff: () => 1 });
    let ended = null;
    s.on("ended", (r) => (ended = r));
    s.connect();
    sockets[0].drop(code);
    assert.equal(ended, reason);
    assert.equal(s.state, "disconnected");
    await tick(5);
    assert.equal(sockets.length, 1, "no reconnect");
  }
});

test("it gives up after too many failures in a row", async () => {
  const { WS, sockets } = scripted();
  const s = new Signaling({ url: "wss://a.test/ws", WebSocket: WS, hello: () => ({}), backoff: () => 1, maxFailures: 3 });
  let ended = null;
  s.on("ended", (r) => (ended = r));
  s.connect();
  for (let i = 0; i < 4; i++) {
    await until(() => sockets.length === i + 1, `socket ${i + 1}`);
    sockets[i].drop();
  }
  assert.equal(ended, "unreachable");
});

test("once in the call it keeps reconnecting while offline, and gives up only after giveUpMs online", async () => {
  const { WS, sockets } = scripted();
  let online = false;
  const s = new Signaling({
    url: "wss://a.test/ws", WebSocket: WS, hello: () => ({}), backoff: () => 1,
    maxFailures: 2, giveUpMs: 1000, isOnline: () => online,
  });
  let clock = 0;
  s.now = () => clock;
  let ended = null;
  s.on("ended", (r) => (ended = r));
  s.connect();
  sockets[0].open();
  sockets[0].receive({ type: "welcome" });
  sockets[0].drop();
  // Twenty failed connects in a tunnel, a minute apart: still trying.
  for (let i = 1; i <= 20; i++) {
    await until(() => sockets.length === i + 1, `socket ${i + 1}`);
    clock += 60_000;
    sockets[i].drop();
  }
  assert.equal(ended, null);
  assert.equal(s.state, "reconnecting");
  // Online again but the server still cannot be reached: gives up after giveUpMs.
  online = true;
  let n = sockets.length;
  await until(() => sockets.length === n + 1, "next socket");
  sockets[n].drop();
  assert.equal(ended, null, "not at once");
  clock += 1000;
  n = sockets.length;
  await until(() => sockets.length === n + 1, "next socket");
  sockets[n].drop();
  assert.equal(ended, "unreachable");
});

test("check() reconnects at once while waiting out a backoff", async () => {
  const { WS, sockets } = scripted();
  const s = new Signaling({ url: "wss://a.test/ws", WebSocket: WS, hello: () => ({}), backoff: () => 60_000 });
  s.connect();
  sockets[0].open();
  sockets[0].receive({ type: "welcome" });
  sockets[0].drop();
  await tick(5);
  assert.equal(sockets.length, 1, "waiting out the backoff");
  s.check(); // the browser says it is online again
  assert.equal(sockets.length, 2);
  s.close();
});

test("closing is a leave and stops reconnecting", async () => {
  const { WS, sockets } = scripted();
  const s = new Signaling({ url: "wss://a.test/ws", WebSocket: WS, hello: () => ({}), backoff: () => 1 });
  let ended = null;
  s.on("ended", (r) => (ended = r));
  s.connect();
  sockets[0].open();
  s.close();
  assert.equal(ended, "left");
  sockets[0].drop();
  await tick(5);
  assert.equal(sockets.length, 1);
});

test("a connection that stops answering pings is dropped and reconnected", async () => {
  const { WS, sockets } = scripted();
  let clock = 0;
  const s = new Signaling({ url: "wss://a.test/ws", WebSocket: WS, hello: () => ({ type: "hello" }), backoff: () => 1, pingMs: 10_000 });
  s.now = () => clock;
  s.connect();
  sockets[0].open();
  assert.equal(sockets[0].sent[1], "ping", "a first ping right after hello");
  sockets[0].receive({ type: "welcome", self: { id: "abcd0123" } });
  sockets[0].receive("pong");
  // The network changes: nothing comes back any more.
  clock = 25_000;
  s.ping(sockets[0]);
  assert.equal(s.state, "reconnecting");
  await until(() => sockets.length === 2, "a new connection");
  s.close();
});

test("a server that never answers pings is not dropped for it", () => {
  const { WS, sockets } = scripted();
  let clock = 0;
  const s = new Signaling({ url: "wss://a.test/ws", WebSocket: WS, hello: () => ({ type: "hello" }), pingMs: 10_000 });
  s.now = () => clock;
  s.connect();
  sockets[0].open();
  sockets[0].receive({ type: "welcome", self: { id: "abcd0123" } });
  clock = 60_000;
  s.ping(sockets[0]);
  assert.equal(s.state, "connected");
  assert.equal(sockets.length, 1);
  s.close();
});

test("check() reconnects at once when the network changed under an open connection", async () => {
  const { WS, sockets } = scripted();
  const s = new Signaling({ url: "wss://a.test/ws", WebSocket: WS, hello: () => ({ type: "hello" }), backoff: () => 1 });
  s.connect();
  sockets[0].open();
  sockets[0].receive({ type: "welcome", self: { id: "abcd0123" } });
  sockets[0].receive("pong");
  s.check(5);
  await until(() => sockets.length === 2, "a new connection");
  // And a connection that answers in time stays.
  sockets[1].open();
  sockets[1].receive({ type: "welcome", self: { id: "abcd0123" } });
  sockets[1].receive("pong");
  s.check(20);
  sockets[1].receive("pong");
  await tick(40);
  assert.equal(sockets.length, 2);
  assert.equal(s.state, "connected");
  s.close();
});

test("a replaced connection ends for good", () => {
  const { WS, sockets } = scripted();
  const s = new Signaling({ url: "wss://a.test/ws", WebSocket: WS, hello: () => ({}) });
  let ended = null;
  s.on("ended", (r) => (ended = r));
  s.connect();
  sockets[0].open();
  sockets[0].receive({ type: "welcome", self: { id: "abcd0123" } });
  sockets[0].drop(CloseCodes.REPLACED);
  assert.equal(ended, "replaced");
  assert.equal(sockets.length, 1);
});

test("recovery retries a stalled socket and an open socket without a welcome", async () => {
  const { WS, sockets } = scripted();
  const s = new Signaling({
    url: "wss://a.test/ws", WebSocket: WS, hello: () => ({ type: "hello" }),
    reconnectTimeoutMs: 80, backoff: () => 1,
  });
  try {
    s.connect();
    sockets[0].open();
    sockets[0].receive({ type: "welcome" });
    sockets[0].drop();
    await until(() => sockets.length === 2);
    await until(() => sockets.length === 3);
    assert.equal(sockets[1].readyState, 3);
    sockets[2].open();
    sockets[2].receive("pong");
    await until(() => sockets.length === 4);
    sockets[2].receive({ type: "welcome" });
    assert.equal(s.state, "reconnecting");
    sockets[3].open();
    sockets[3].receive({ type: "welcome" });
    await tick(100);
    assert.equal(s.state, "connected");
    assert.equal(sockets.length, 4);
  } finally {
    s.close();
  }
});
