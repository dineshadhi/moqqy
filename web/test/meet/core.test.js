// The room server's logic (RoomCore) on in-memory storage.

import { test } from "node:test";
import assert from "node:assert/strict";
import { MemoryRoom } from "../../src/meet/server/memory.js";
import { CloseCodes, LIMITS } from "../../src/meet/protocol.js";
import { DEFAULTS } from "../../src/meet/server/core.js";

/** A connection that records what it is sent. */
function conn() {
  return {
    got: [],
    closedWith: null,
    send(text) {
      this.got.push(JSON.parse(text));
    },
    close(code, reason) {
      this.closedWith = { code, reason };
    },
    last(type) {
      return this.got.filter((m) => m.type === type).at(-1);
    },
    all(type) {
      return this.got.filter((m) => m.type === type);
    },
  };
}

async function room({ options, at = 1_000_000 } = {}) {
  const clock = { now: at };
  const r = new MemoryRoom({ options, now: () => clock.now });
  await r.core.create("kfr-tmb-wad");
  r.clock = clock;
  return r;
}

async function join(r, hello = {}, init = { relay: "https://relay.test/t" }) {
  const c = conn();
  assert.ok(await r.open(c, init));
  await r.message(c, JSON.stringify({ type: "hello", name: "Someone", ...hello }));
  return c;
}

test("a room is made once and reports who is in it", async () => {
  const r = await room();
  assert.equal(await r.core.create("kfr-tmb-wad"), false);
  assert.deepEqual(await r.core.info(), { exists: true, count: 0, people: [] });
  await join(r, { name: "Ada" });
  assert.deepEqual(await r.core.info(), { exists: true, count: 1, people: ["Ada"] });
});

test("joining a room that does not exist closes with 4404", async () => {
  const r = new MemoryRoom();
  const c = conn();
  assert.equal(await r.open(c), false);
  assert.equal(c.closedWith.code, CloseCodes.NOT_FOUND);
});

test("hello gets a welcome with the namespace, relay, people and chat", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada", mic: true, metadata: { color: "red" } });
  const w = ada.last("welcome");
  assert.equal(w.room, "kfr-tmb-wad");
  assert.equal(w.namespace, "moqqy/meet/kfr-tmb-wad");
  assert.equal(w.prefix, `moqqy/meet/kfr-tmb-wad/${w.self.id}`);
  assert.equal(w.relay, "https://relay.test/t");
  assert.equal(w.self.name, "Ada");
  assert.equal(w.self.mic, true);
  assert.deepEqual(w.self.metadata, { color: "red" });
  assert.deepEqual(w.peers, []);
  // Your own "joined" line comes right after the welcome.
  assert.deepEqual(w.chat, []);
  assert.equal(ada.last("chat").message.kind, "join");

  const bob = await join(r, { name: "Bob" });
  const wb = bob.last("welcome");
  assert.deepEqual(wb.peers.map((p) => p.name), ["Ada"]);
  assert.equal(ada.last("join").peer.name, "Bob");
  assert.equal(ada.last("chat").message.kind, "join");
});

test("the namespace prefix can be changed", async () => {
  const r = await room({ options: { namespacePrefix: "acme/calls" } });
  const ada = await join(r);
  assert.equal(ada.last("welcome").namespace, "acme/calls/kfr-tmb-wad");
});

test("messages before hello are refused, and bad ones are answered", async () => {
  const r = await room();
  const c = conn();
  await r.open(c);
  await r.message(c, JSON.stringify({ type: "chat", text: "hi" }));
  assert.equal(c.last("error").code, "no-hello");
  await r.message(c, "{nope");
  assert.equal(c.last("error").code, "bad-message");
  await r.message(c, "x".repeat(LIMITS.message + 1));
  assert.equal(c.last("error").code, "too-long");
  await r.message(c, new Uint8Array(2));
  assert.equal(c.last("error").code, "bad-message");
});

test("updates go to everyone, cleaned", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const bob = await join(r, { name: "Bob" });
  await r.message(ada, JSON.stringify({ type: "update", cam: 1, media: { video: 1234, bogus: 1 }, name: " Ada L ", metadata: { a: 1 } }));
  const u = bob.last("update").peer;
  assert.equal(u.cam, true);
  assert.deepEqual(u.media, { video: 1234 });
  assert.equal(u.name, "Ada L");
  assert.deepEqual(u.metadata, { a: 1 });
  // The sender hears it too, as the room's confirmation.
  assert.equal(ada.last("update").peer.name, "Ada L");
});

test("an identity from the join check cannot be changed", async () => {
  const r = await room();
  const ada = await join(r, { name: "Mallory", metadata: { role: "admin" } }, { identity: { name: "Ada", metadata: { role: "guest" } } });
  assert.equal(ada.last("welcome").self.name, "Ada");
  assert.deepEqual(ada.last("welcome").self.metadata, { role: "guest" });
  await r.message(ada, JSON.stringify({ type: "update", name: "Mallory", metadata: { role: "admin" }, hand: true }));
  const u = ada.last("update").peer;
  assert.equal(u.name, "Ada");
  assert.deepEqual(u.metadata, { role: "guest" });
  assert.equal(u.hand, true);
});

test("chat is kept, trimmed and sent to people who join later", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  await r.message(ada, JSON.stringify({ type: "chat", text: "  hello  " }));
  await r.message(ada, JSON.stringify({ type: "chat", text: "   " }));
  assert.equal(ada.last("chat").message.text, "hello");
  assert.equal(ada.all("chat").length, 2); // "joined" and "hello"
  for (let i = 0; i < LIMITS.keepChat + 10; i++) {
    r.clock.now += 2000; // slower than the chat rate limit
    await r.message(ada, JSON.stringify({ type: "chat", text: `m${i}` }));
  }
  const stored = await r.storage.list({ prefix: "chat:" });
  assert.equal(stored.size, LIMITS.keepChat);
  const bob = await join(r, { name: "Bob" });
  const chat = bob.last("welcome").chat;
  assert.equal(chat.length, LIMITS.sendChat);
  assert.equal(chat.at(-1).text, `m${LIMITS.keepChat + 9}`);
  assert.ok(chat.every((m, i) => i === 0 || m.id === chat[i - 1].id + 1));
});

test("chat, updates and signals are rate limited per person, and chat per room", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const bob = await join(r, { name: "Bob" });
  const before = (await r.storage.list({ prefix: "chat:" })).size;
  for (let i = 0; i < 50; i++) await r.message(ada, JSON.stringify({ type: "chat", text: `spam ${i}` }));
  const [burst, refillMs] = DEFAULTS.rateLimits.chat;
  assert.equal((await r.storage.list({ prefix: "chat:" })).size - before, burst, "only the burst is kept");
  assert.equal(bob.all("chat").filter((m) => m.message.kind === "text").length, burst);
  assert.equal(ada.last("error").code, "rate-limited");
  r.clock.now += refillMs;
  await r.message(ada, JSON.stringify({ type: "chat", text: "later" }));
  assert.equal(bob.last("chat").message.text, "later", "the budget refills");

  const updates = bob.all("update").length;
  for (let i = 0; i < 100; i++) await r.message(ada, JSON.stringify({ type: "update", hand: i % 2 === 0 }));
  assert.equal(bob.all("update").length - updates, DEFAULTS.rateLimits.update[0]);
  const signals = bob.all("signal").length;
  for (let i = 0; i < 100; i++) await r.message(ada, JSON.stringify({ type: "signal", data: i }));
  assert.equal(bob.all("signal").length - signals, DEFAULTS.rateLimits.signal[0]);

  // Many people at once still cannot write chat faster than the room allows.
  const crowd = [];
  for (let i = 0; i < 8; i++) crowd.push(await join(r, { name: `P${i}` }));
  r.clock.now += 60_000;
  const lines = (await r.storage.list({ prefix: "chat:" })).size;
  for (const c of crowd) for (let i = 0; i < 5; i++) await r.message(c, JSON.stringify({ type: "chat", text: "hi" }));
  assert.equal((await r.storage.list({ prefix: "chat:" })).size - lines, DEFAULTS.rateLimits.roomChat[0]);
});

test("rate limits can be changed or turned off", async () => {
  const r = await room({ options: { rateLimits: { chat: null, roomChat: null } } });
  const ada = await join(r, { name: "Ada" });
  for (let i = 0; i < 40; i++) await r.message(ada, JSON.stringify({ type: "chat", text: `m${i}` }));
  assert.equal(ada.all("chat").filter((m) => m.message.kind === "text").length, 40);
  assert.equal(ada.last("error"), undefined);
});

test("signals go to one person or everyone else, and are not kept", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const bob = await join(r, { name: "Bob" });
  const cy = await join(r, { name: "Cy" });
  const adaId = ada.last("welcome").self.id;
  const bobId = bob.last("welcome").self.id;
  await r.message(ada, JSON.stringify({ type: "signal", data: { emoji: "👏" } }));
  assert.deepEqual(bob.last("signal"), { type: "signal", from: adaId, data: { emoji: "👏" } });
  assert.deepEqual(cy.last("signal").data, { emoji: "👏" });
  assert.equal(ada.last("signal"), undefined);
  await r.message(cy, JSON.stringify({ type: "signal", to: bobId, data: "psst" }));
  assert.equal(bob.last("signal").data, "psst");
  assert.equal(ada.last("signal"), undefined);
  await r.message(ada, JSON.stringify({ type: "signal", data: "z".repeat(LIMITS.signal + 1) }));
  assert.equal(ada.last("error").code, "too-long");
  assert.equal((await r.storage.list({ prefix: "chat:" })).size, 3);
});

test("leaving tells everyone at once and says 'left' after the grace time", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const bob = await join(r, { name: "Bob" });
  const bobId = bob.last("welcome").self.id;
  await r.closed(bob, 1000);
  assert.deepEqual(ada.last("leave"), { type: "leave", id: bobId });
  assert.notEqual(ada.last("chat").message.kind, "leave");
  assert.equal(r.storage.alarmAt, r.clock.now + DEFAULTS.leaveGraceMs);
  r.clock.now += DEFAULTS.leaveGraceMs;
  await r.tick(r.clock.now);
  assert.equal(ada.last("chat").message.kind, "leave");
  assert.equal(ada.last("chat").message.name, "Bob");
});

test("coming back within the grace time keeps the id and media, with no left or joined lines", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const bob = await join(r, { name: "Bob" });
  const self = bob.last("welcome").self;
  await r.message(bob, JSON.stringify({ type: "update", media: { video: 77 } }));
  await r.closed(bob);
  const chatBefore = ada.all("chat").length;
  const token = bob.last("welcome").resumeToken;
  const again = await join(r, { name: "Bob", resume: self.id, resumeToken: token, joinedAt: self.joinedAt, media: { video: 77 } });
  const w = again.last("welcome");
  assert.equal(w.self.id, self.id);
  assert.equal(w.self.joinedAt, self.joinedAt);
  assert.deepEqual(w.self.media, { video: 77 });
  assert.equal(ada.last("join").back, true);
  r.clock.now += DEFAULTS.leaveGraceMs * 2;
  await r.tick(r.clock.now);
  assert.equal(ada.all("chat").length, chatBefore);
});

test("someone else cannot take the id of a person who just left", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const bob = await join(r, { name: "Bob" });
  const id = bob.last("welcome").self.id;
  await r.closed(bob);
  const copy = await join(r, { name: "Copy", resume: id, resumeToken: "0".repeat(32), media: { video: 5 } });
  assert.notEqual(copy.last("welcome").self.id, id);
  assert.equal(ada.last("join").back, false);
});

test("the resume token goes only to its own connection", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const bob = await join(r, { name: "Bob" });
  const token = bob.last("welcome").resumeToken;
  assert.match(token, /^[0-9a-f]{32}$/);
  assert.notEqual(token, ada.last("welcome").resumeToken);
  assert.ok(!JSON.stringify(ada.got).includes(token), "Ada never sees Bob's token");
  assert.equal(bob.last("welcome").peers[0].resumeToken, undefined);
});

test("a reconnect after a network change replaces the old connection that still looks open", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const bob = await join(r, { name: "Bob" });
  const w = bob.last("welcome");
  await r.message(bob, JSON.stringify({ type: "update", media: { video: 7 } }));
  const chatBefore = ada.all("chat").length;
  // Bob's phone moves from Wi-Fi to mobile data. His old connection never
  // closes on the server's side, and his Room connects again.
  const again = await join(r, { name: "Bob", resume: w.self.id, resumeToken: w.resumeToken, joinedAt: w.self.joinedAt, media: { video: 7 } });
  const back = again.last("welcome");
  assert.equal(back.self.id, w.self.id, "the same id, so the same media namespace");
  assert.deepEqual(back.self.media, { video: 7 });
  assert.notEqual(back.resumeToken, w.resumeToken, "a new token for the new connection");
  assert.deepEqual(back.peers.map((p) => p.name), ["Ada"], "Bob is not listed as someone else");
  assert.equal(bob.closedWith.code, CloseCodes.REPLACED);
  assert.deepEqual(await r.core.info(), { exists: true, count: 2, people: ["Ada", "Bob"] });
  assert.equal(ada.all("leave").length, 0);
  assert.equal(ada.last("join").peer.id, w.self.id);
  assert.equal(ada.last("join").back, true);
  r.clock.now += DEFAULTS.leaveGraceMs * 2;
  await r.tick(r.clock.now);
  assert.equal(ada.all("chat").length, chatBefore, "no left or joined lines");
  // The old connection's late close changes nothing.
  await r.closed(bob);
  assert.equal(ada.all("leave").length, 0);
  assert.equal((await r.core.info()).count, 2);
});

test("a resume with someone's id but not their token does not replace them", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const id = ada.last("welcome").self.id;
  const copy = await join(r, { name: "Copy", resume: id, resumeToken: "f".repeat(32) });
  assert.notEqual(copy.last("welcome").self.id, id);
  assert.equal(ada.closedWith, null);
  assert.equal((await r.core.info()).count, 2);
});

test("a ping gets a pong", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const sent = [];
  ada.send = (text) => sent.push(text);
  await r.message(ada, "ping");
  assert.deepEqual(sent, ["pong"]);
});

test("a resume id already in use gets a new id", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const id = ada.last("welcome").self.id;
  const copy = await join(r, { name: "Copy", resume: id, media: { video: 5 } });
  const w = copy.last("welcome").self;
  assert.notEqual(w.id, id);
  assert.deepEqual(w.media, {});
});

test("a full room refuses with 4429", async () => {
  const r = await room({ options: { maxParticipants: 2 } });
  await join(r);
  await join(r);
  const c = await join(r);
  assert.equal(c.closedWith.code, CloseCodes.FULL);
  assert.equal(c.last("welcome"), undefined);
});

test("the app can remove someone", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const bob = await join(r, { name: "Bob" });
  assert.equal(r.core.remove(bob.last("welcome").self.id), true);
  await r.closed(bob);
  assert.equal(bob.closedWith.code, CloseCodes.REMOVED);
  assert.equal(ada.last("leave").id, bob.last("welcome").self.id);
  assert.equal(r.core.remove("00000000"), false);
});

test("an empty room's chat is cleared after a day, and the room deleted after 30 days", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  await r.message(ada, JSON.stringify({ type: "chat", text: "hi" }));
  await r.closed(ada);
  r.clock.now += DEFAULTS.leaveGraceMs;
  await r.tick(r.clock.now);
  // The "left" line is written; next is the chat clear-out.
  assert.equal(r.storage.alarmAt, r.clock.now - DEFAULTS.leaveGraceMs + DEFAULTS.chatKeptMs);
  r.clock.now = r.storage.alarmAt;
  await r.tick(r.clock.now);
  assert.equal((await r.storage.list({ prefix: "chat:" })).size, 0);
  assert.ok(await r.core.exists());
  r.clock.now = r.storage.alarmAt;
  await r.tick(r.clock.now);
  assert.equal(await r.core.exists(), false);
  assert.equal(r.storage.data.size, 0);
});

test("a room in use keeps no alarm", async () => {
  const r = await room();
  await join(r);
  assert.equal(r.storage.alarmAt, null);
});


test("simultaneous hellos enforce capacity and chat writes keep distinct ids", async () => {
  const r = await room({ options: { maxParticipants: 1 } });
  const a = conn(), b = conn();
  await r.open(a); await r.open(b);
  await Promise.all([r.message(a, JSON.stringify({type: "hello"})), r.message(b, JSON.stringify({type: "hello"}))]);
  assert.equal(r.core.people().length, 1);
  assert.equal(b.closedWith.code, CloseCodes.FULL);
  await Promise.all([r.core.say("text", "a", "A", "first"), r.core.say("text", "b", "B", "second")]);
  const lines = (await r.core.recentChat()).filter(x => x.kind === "text");
  assert.deepEqual(lines.map(x => x.text), ["first", "second"]);
  assert.notEqual(lines[0].id, lines[1].id);
});

test("a dropped connection shows the person as away until they are back or the grace time ends", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const bob = await join(r, { name: "Bob", mediaState: "connected" });
  const bobId = bob.last("welcome").self.id;
  await r.closed(bob, 1006);
  assert.deepEqual(ada.last("leave"), { type: "leave", id: bobId, away: true, graceMs: DEFAULTS.leaveGraceMs });
  // Someone joining meanwhile sees Bob too, as away, with the time left.
  r.clock.now += 5_000;
  const cat = await join(r, { name: "Cat" });
  const listed = cat.last("welcome").peers.find((p) => p.id === bobId);
  assert.equal(listed.away, true);
  assert.equal(listed.name, "Bob");
  assert.equal(listed.mediaState, "connected");
  assert.equal(listed.graceMs, DEFAULTS.leaveGraceMs - 5_000);
  // Not back in time: everyone is told Bob left, and the chat says so.
  const leavesBefore = ada.all("leave").length;
  r.clock.now += DEFAULTS.leaveGraceMs;
  await r.tick(r.clock.now);
  assert.equal(ada.all("leave").length, leavesBefore + 1);
  assert.deepEqual(ada.last("leave"), { type: "leave", id: bobId });
  assert.deepEqual(cat.last("leave"), { type: "leave", id: bobId });
  assert.equal(ada.last("chat").message.kind, "leave");
  // And a later joiner does not see Bob at all.
  const dan = await join(r, { name: "Dan" });
  assert.ok(!dan.last("welcome").peers.some((p) => p.id === bobId));
});

test("someone away who comes back is listed once, not as away", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const bob = await join(r, { name: "Bob" });
  const self = bob.last("welcome").self;
  await r.closed(bob, 1001);
  assert.equal(ada.last("leave").away, true);
  const again = await join(r, { name: "Bob", resume: self.id, resumeToken: bob.last("welcome").resumeToken });
  assert.equal(again.last("welcome").self.id, self.id);
  assert.equal(ada.last("join").back, true);
  const cat = await join(r, { name: "Cat" });
  const listed = cat.last("welcome").peers.filter((p) => p.id === self.id);
  assert.equal(listed.length, 1);
  assert.equal(listed[0].away, undefined);
  // The grace time passes with no second leave.
  const leaves = ada.all("leave").length;
  r.clock.now += DEFAULTS.leaveGraceMs * 2;
  await r.tick(r.clock.now);
  assert.equal(ada.all("leave").length, leaves);
});

test("removed or refused people are not shown as away", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const bob = await join(r, { name: "Bob" });
  const bobId = bob.last("welcome").self.id;
  assert.equal(r.core.remove(bobId), true);
  assert.equal(bob.closedWith.code, CloseCodes.REMOVED);
  await r.closed(bob, CloseCodes.REMOVED); // its close event, after the server's own
  assert.deepEqual(ada.last("leave"), { type: "leave", id: bobId });
});

test("each person's media state is shown to others, and only known states", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const bob = await join(r, { name: "Bob", mediaState: "connecting" });
  const bobId = bob.last("welcome").self.id;
  assert.equal(ada.last("join").peer.mediaState, "connecting");
  await r.message(bob, JSON.stringify({ type: "update", mediaState: "failed" }));
  assert.equal(ada.last("update").peer.mediaState, "failed");
  await r.message(bob, JSON.stringify({ type: "update", mediaState: "hacked" }));
  assert.equal(ada.last("update").peer.mediaState, null);
  // An older client that never says has null.
  const cat = await join(r, { name: "Cat" });
  assert.equal(cat.last("welcome").self.mediaState, null);
  assert.equal(cat.last("welcome").peers.find((p) => p.id === bobId).mediaState, null);
});

test("everyone gets the room's media key, and removing someone gives the others a new one", async () => {
  const r = await room();
  const ada = await join(r, { name: "Ada" });
  const bob = await join(r, { name: "Bob" });
  const key = ada.last("welcome").mediaKey;
  assert.equal(key.epoch, 0);
  assert.equal(typeof key.key, "string");
  assert.equal(Buffer.from(key.key, "base64url").length, 32);
  assert.deepEqual(bob.last("welcome").mediaKey, key);

  const cy = await join(r, { name: "Cy" });
  assert.equal(r.core.remove(bob.last("welcome").self.id), true);
  await r.closed(bob);
  const next = ada.last("key");
  assert.equal(next.epoch, 1);
  assert.notEqual(next.key, key.key);
  assert.deepEqual(cy.last("key"), next);
  assert.equal(bob.last("key"), undefined);
  // Someone joining later gets the new key.
  const dee = await join(r, { name: "Dee" });
  assert.deepEqual(dee.last("welcome").mediaKey, { epoch: 1, key: next.key });
});

test("media keys can be turned off", async () => {
  const r = await room({ options: { encryptMedia: false } });
  const ada = await join(r, { name: "Ada" });
  const bob = await join(r, { name: "Bob" });
  assert.equal(ada.last("welcome").mediaKey, undefined);
  r.core.remove(bob.last("welcome").self.id);
  await r.closed(bob);
  assert.equal(ada.last("key"), undefined);
});
