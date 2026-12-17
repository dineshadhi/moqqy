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
