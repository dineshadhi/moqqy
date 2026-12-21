// Call statistics: the relay's location, rates from counters, and what
// Room.getStats() reports in a call on the pretend relay.

import { test } from "node:test";
import assert from "node:assert/strict";
import { RateMeter, Room, coloFromRay, coloName, findRelayLocation, parseTrace, timeRelay } from "../../src/meet/index.js";
import { FakeRelay, fakeDevices, fakeMedia, memoryServer, until } from "./fakes.js";

const TRACE = "fl=123f45\nh=relay.example\nip=203.0.113.9\nts=1766300000.123\nvisit_scheme=https\nuag=test\ncolo=MAA\nsliver=none\nhttp=http/3\nloc=IN\ntls=TLSv1.3\nsni=plaintext\nwarp=off\ngateway=off\n";

test("the data center comes from /cdn-cgi/trace and cf-ray", () => {
  assert.equal(parseTrace(TRACE), "MAA");
  assert.equal(parseTrace("ip=1.2.3.4\n"), null);
  assert.equal(parseTrace("colo=not-a-code\n"), null);
  assert.equal(coloFromRay("8f1c2d3e4f5a6b7c-SIN"), "SIN");
  assert.equal(coloFromRay("8f1c2d3e4f5a6b7c"), null);
  assert.equal(coloName("MAA"), "MAA, Chennai");
  assert.equal(coloName("ZZZ"), "ZZZ");
  assert.equal(coloName(null), null);
});

function fakeFetch(answers) {
  const asked = [];
  const fetch = async (url) => {
    asked.push(url);
    const answer = answers[new URL(url).origin];
    if (answer instanceof Error) throw answer;
    if (answer === undefined) return { ok: false, status: 404, text: async () => "" };
    return { ok: true, status: 200, text: async () => answer };
  };
  return { fetch, asked };
}

test("findRelayLocation asks the relay's host first", async () => {
  const { fetch, asked } = fakeFetch({ "https://relay.example": TRACE });
  const where = await findRelayLocation("https://relay.example/token-not-sent", { fetch, pageOrigin: "https://meet.example" });
  assert.deepEqual(where, { colo: "MAA", city: "Chennai", name: "MAA, Chennai", source: "relay" });
  assert.deepEqual(asked, ["https://relay.example/cdn-cgi/trace"], "only the origin, never the token path");
});

test("findRelayLocation falls back to the page's host, and says so", async () => {
  const blocked = new TypeError("Failed to fetch"); // what a CORS refusal looks like
  const { fetch, asked } = fakeFetch({ "https://relay.example": blocked, "https://meet.example": TRACE.replace("MAA", "BOM") });
  const where = await findRelayLocation("https://relay.example/x", { fetch, pageOrigin: "https://meet.example" });
  assert.equal(where.source, "page");
  assert.equal(where.name, "BOM, Mumbai");
  assert.equal(asked.length, 2);
  const none = await findRelayLocation("https://relay.example/x", { fetch: fakeFetch({}).fetch, pageOrigin: "https://meet.example" });
  assert.equal(none, null);
  assert.equal(await findRelayLocation("not a url", { fetch }), null);
});

test("timeRelay times a second request to the relay's host", async () => {
  let clock = 0;
  const { fetch, asked } = fakeFetch({ "https://relay.example": TRACE });
  const timed = async (url, init) => {
    clock += 37; // each request takes 37 ms
    return fetch(url, init);
  };
  assert.equal(await timeRelay("https://relay.example/token", { fetch: timed, now: () => clock }), 37);
  assert.deepEqual(asked, ["https://relay.example/cdn-cgi/trace", "https://relay.example/cdn-cgi/trace"]);
  assert.equal(await timeRelay("https://relay.example/x", { fetch: fakeFetch({}).fetch }), null);
  assert.equal(await timeRelay("nope", { fetch }), null);
});

test("RateMeter turns counters into per-second rates", () => {
  const meter = new RateMeter();
  const key = {};
  assert.deepEqual(meter.rates(key, { bytes: 1000, frames: 10 }, 0), { bytes: null, frames: null });
  assert.deepEqual(meter.rates(key, { bytes: 3000, frames: 40 }, 2000), { bytes: 1000, frames: 15 });
  // A counter that went backwards belongs to something new: no rate.
  assert.deepEqual(meter.rates(key, { bytes: 10, frames: 41 }, 3000), { bytes: null, frames: 1 });
  assert.deepEqual(meter.rates({}, { bytes: 5 }, 4000), { bytes: null }, "another object starts afresh");
  // A second look moments later gets the same rates, not a near-empty interval.
  assert.deepEqual(meter.rates(key, { bytes: 1010, frames: 41 }, 3100), { bytes: null, frames: 1 });
  assert.deepEqual(meter.rates(key, { bytes: 2010, frames: 51 }, 4000), { bytes: 2000, frames: 10 });
});

async function call() {
  const server = memoryServer({ relay: "https://relay.example/token" });
  const moq = new FakeRelay();
  const id = await server.create();
  const make = (name) =>
    new Room({ url: `wss://meet.test/api/meet/${id}/ws`, name, WebSocket: server.WebSocket, media: fakeMedia(moq), mediaDevices: fakeDevices() });
  return { moq, make };
}

test("Room.getStats reports the connection, what you send and what you receive", async () => {
  const { moq, make } = await call();
  const ada = make("Ada");
  const bob = make("Bob");
  const before = await ada.getStats();
  assert.equal(before.connection.state, "off");
  assert.equal(before.connection.transport, null);
  assert.equal(before.connection.connectedForMs, null);

  await ada.join();
  await bob.join();
  await until(() => ada.mediaState === "connected" && bob.mediaState === "connected", "media");
  // The pretend session reports what a browser's WebTransport would.
  for (const s of moq.sessions) {
    s.peerImplementation = "test-relay/1";
    s.queuedBytes = 0;
    s.droppedGroups = 0;
    s.sent = 1000;
    s.getStats = async () => ({ rttMs: 42, minRttMs: 30, packetsSent: (s.sent += 1000), packetsLost: 10, sendRate: 4_000_000, queuedBytes: 1200, droppedGroups: 1 });
  }
  await ada.localParticipant.setCameraEnabled(true);
  await until(() => [...bob.participants.values()][0]?.videoTrack.state === "live", "Bob to see Ada's camera");
  const adaSends = [...ada.localParticipant.tracks.values()][0].publisher;
  Object.assign(adaSends.stats, { codec: "vp8", width: 960, height: 540, frames: 10, bytes: 10_000, dropped: 0, encodeQueue: 1 });
  const bobGets = [...bob.participants.values()][0].videoTrack.player;
  Object.assign(bobGets.stats, { codec: "vp8", width: 960, height: 540, frames: 10, bytes: 10_000, received: 10, delayMs: 120, lateGroups: 0, skippedGroups: 2, freezes: 1, freezeMs: 700, buffered: 1 });

  const a1 = await ada.getStats();
  const b1 = await bob.getStats();
  assert.equal(a1.connection.state, "connected");
  assert.equal(a1.connection.relayHost, "relay.example");
  assert.equal(a1.connection.relayUrl, "https://relay.example/token");
  assert.equal(a1.connection.draft, "draft-18");
  assert.equal(a1.connection.transport, "WebTransport");
  assert.equal(a1.connection.relaySoftware, "test-relay/1");
  assert.equal(a1.connection.rttMs, 42);
  assert.equal(a1.connection.sendRate, 4_000_000);
  assert.equal(a1.connection.queuedBytes, 1200);
  assert.equal(a1.connection.reconnects, 0);
  assert.ok(a1.connection.connectedForMs >= 0);
  assert.equal(a1.connection.recentLossRate, null, "no rate before a second look");
  assert.equal(a1.send.video.codec, "vp8");
  assert.equal(a1.send.video.bitrate, null);
  assert.equal(b1.receive.length, 1);
  assert.equal(b1.receive[0].name, "Ada");
  assert.equal(b1.receive[0].tracks.video.delayMs, 120);
  assert.equal(b1.receive[0].tracks.video.skippedGroups, 2);

  adaSends.stats.frames += 30;
  adaSends.stats.bytes += 100_000;
  bobGets.stats.frames += 30;
  bobGets.stats.bytes += 100_000;
  await new Promise((r) => setTimeout(r, 550));
  const a2 = await ada.getStats();
  const b2 = await bob.getStats();
  assert.ok(a2.send.video.bitrate > 0 && a2.send.video.fps > 0, JSON.stringify(a2.send.video));
  assert.ok(b2.receive[0].tracks.video.bitrate > 0 && b2.receive[0].tracks.video.fps > 0);
  assert.equal(a2.connection.recentLossRate, 0, "nothing lost since the last look");
  assert.ok(Math.abs(a2.connection.lossRate - 10 / 3000) < 1e-9);

  // A dropped session reconnects and is counted.
  moq.sessions.find((s) => s.announced[0] === ada.prefix).close(0, "network");
  await until(() => ada.mediaState === "reconnecting", "reconnecting");
  assert.equal((await ada.getStats()).connection.connectedForMs, null);
  await until(() => ada.mediaState === "connected", "connected again", 5000);
  assert.equal(ada.mediaReconnects, 1);
  assert.equal((await ada.getStats()).connection.reconnects, 1);
  await Promise.all([ada.leave(), bob.leave()]);
});
