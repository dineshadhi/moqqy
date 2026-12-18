// A browser MoQ session against another over an in-memory WebTransport:
// SETUP, announcing, subscribing, objects, refusals and endings.

import { test } from "node:test";
import assert from "node:assert/strict";
import { webTransportPair } from "./fake-webtransport.js";
import {
  MoqSession, MoqError, RequestErrorCode, PublishDoneCode, fromUtf8, utf8, getKvp, SetupOption,
  Writer, Param, encodeFilter, encodeMessage, encodeSubgroupHeader, subgroupHeader, MediaCipher,
} from "../src/index.js";

async function connected() {
  const [a, b] = webTransportPair();
  const client = new MoqSession(a, { role: "client", implementation: "client-test" });
  const server = new MoqSession(b, { role: "server", implementation: "server-test" });
  await Promise.all([client.start(), server.start()]);
  return { client, server };
}

const withTimeout = (p, ms = 2000) =>
  Promise.race([p, new Promise((_, reject) => setTimeout(() => reject(new Error("timed out")), ms))]);

test("SETUP is exchanged both ways", async () => {
  const { client, server } = await connected();
  assert.equal(fromUtf8(getKvp(client.peerOptions, SetupOption.MOQT_IMPLEMENTATION)), "server-test");
  assert.equal(fromUtf8(getKvp(server.peerOptions, SetupOption.MOQT_IMPLEMENTATION)), "client-test");
  client.close();
});

test("a publisher's objects reach a subscriber, in order within each group", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const track = publisher.publishTrack("demo/cam", "video");
  await publisher.publishNamespace("demo/cam");

  const sub = await subscriber.subscribe("demo/cam", "video");
  assert.equal(track.subscriberCount, 1);
  assert.equal(sub.requestId % 2, 1, "server request ids are odd");

  for (let g = 0; g < 3; g++) {
    const group = track.appendGroup();
    for (let o = 0; o < 4; o++) group.write(utf8(`g${g}o${o}`));
    group.close();
  }
  const got = [];
  for await (const object of sub) {
    got.push(`${object.group}/${object.objectId}=${fromUtf8(object.payload)}`);
    if (got.length === 12) break;
  }
  // Groups travel on separate streams and may interleave; within a group,
  // objects arrive in order.
  for (let g = 0; g < 3; g++) {
    assert.deepEqual(
      got.filter((s) => s.startsWith(`${g}/`)),
      [0, 1, 2, 3].map((o) => `${g}/${o}=g${g}o${o}`),
    );
  }
  publisher.close();
});

test("onobject delivers objects as they arrive", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const track = publisher.publishTrack(["x"], "t");
  const sub = await subscriber.subscribe(["x"], "t");
  const seen = [];
  const all = new Promise((resolve) => {
    sub.onobject = (o) => {
      seen.push(fromUtf8(o.payload));
      if (seen.length === 2) resolve();
    };
  });
  const group = track.appendGroup();
  group.write(utf8("one"));
  group.write(utf8("two"));
  await withTimeout(all);
  assert.deepEqual(seen, ["one", "two"]);
  publisher.close();
});

test("a subscriber that joins mid-group starts at the next group", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const track = publisher.publishTrack(["live"], "v");
  const g0 = track.appendGroup();
  g0.write(utf8("before"));
  const sub = await subscriber.subscribe(["live"], "v");
  g0.write(utf8("mid-group")); // not sent: this subscriber joined late
  g0.close();
  const g1 = track.appendGroup();
  g1.write(utf8("key"));
  const first = await withTimeout(sub[Symbol.asyncIterator]().next());
  assert.equal(first.value.group, 1);
  assert.equal(fromUtf8(first.value.payload), "key");
  publisher.close();
});

test("onsubscribe lets a publisher start a group for a new viewer", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const track = publisher.publishTrack(["live"], "v");
  let asked = 0;
  track.onsubscribe = () => asked++;
  await subscriber.subscribe(["live"], "v");
  assert.equal(asked, 1);
  publisher.close();
});

test("the largest object is reported in SUBSCRIBE_OK", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const track = publisher.publishTrack(["l"], "v");
  const g = track.appendGroup();
  g.write(utf8("a"));
  g.write(utf8("b"));
  const sub = await subscriber.subscribe(["l"], "v");
  assert.deepEqual(sub.largest, { group: 0, object: 1 });
  publisher.close();
});

test("subscribing to an unknown track is refused", async () => {
  const { client, server } = await connected();
  await assert.rejects(client.subscribe("nobody/here", "video"), (e) => e instanceof MoqError && e.code === RequestErrorCode.DOES_NOT_EXIST);
  client.close();
});

test("a refused announcement rejects with the relay's reason", async () => {
  const { client, server } = await connected();
  server.onannounce = () => false;
  await assert.rejects(client.publishNamespace("demo/cam"), (e) => e instanceof MoqError && e.code === RequestErrorCode.UNAUTHORIZED);
  client.close();
});

test("unsubscribing removes the subscriber and stops delivery", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const track = publisher.publishTrack(["u"], "v");
  const sub = await subscriber.subscribe(["u"], "v");
  await sub.unsubscribe();
  for (let i = 0; i < 50 && track.subscriberCount; i++) await new Promise((r) => setTimeout(r, 5));
  assert.equal(track.subscriberCount, 0);
  const done = await sub.done;
  assert.equal(done.status, PublishDoneCode.SUBSCRIPTION_ENDED);
  publisher.close();
});

test("ending a track sends PUBLISH_DONE", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const track = publisher.publishTrack(["e"], "v");
  const sub = await subscriber.subscribe(["e"], "v");
  await track.end();
  const done = await withTimeout(sub.done);
  assert.equal(done.status, PublishDoneCode.TRACK_ENDED);
  assert.equal(done.reason, "track ended");
  publisher.close();
});

test("closing the session ends its subscriptions", async () => {
  const { client: publisher, server: subscriber } = await connected();
  publisher.publishTrack(["c"], "v");
  const sub = await subscriber.subscribe(["c"], "v");
  publisher.close(0, "bye");
  const done = await withTimeout(sub.done);
  assert.equal(done.status, PublishDoneCode.INTERNAL_ERROR);
  assert.ok(await withTimeout(subscriber.closed));
});

const settled = (p) => p.then(() => "closed", () => "aborted");

test("a reset data stream loses its objects, not the session", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const track = publisher.publishTrack(["r"], "v");
  const sub = await subscriber.subscribe(["r"], "v");
  const g0 = track.appendGroup();
  g0.write(utf8("lost"));
  const [entry] = g0.streams.values();
  await (await entry).writer.abort(new Error("reset"));
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(subscriber.closedReason, null, "the subscriber's session stays open");
  const g1 = track.appendGroup();
  g1.write(utf8("next"));
  g1.close();
  const seen = [];
  for await (const object of sub) {
    seen.push(fromUtf8(object.payload));
    if (seen.at(-1) === "next") break;
  }
  assert.equal(seen.at(-1), "next");
  publisher.close();
});

test("an oversized or malformed data stream is dropped, not the session", async () => {
  const [a, b] = webTransportPair();
  const subscriber = new MoqSession(a, { role: "client" });
  const publisher = new MoqSession(b, { role: "server" });
  await Promise.all([subscriber.start(), publisher.start()]);
  const track = publisher.publishTrack(["r"], "v");
  const sub = await subscriber.subscribe(["r"], "v");
  // Someone else's stream claiming a 17 MB object, then one of garbage.
  const header = encodeSubgroupHeader(subgroupHeader(sub.alias, 9, "zero", 128));
  for (const tail of [[0x00, ...new Writer().varint(17_000_000).finish()], [0x00, 0x05, 1]]) {
    const w = (await b.createUnidirectionalStream()).getWriter();
    await w.write(new Uint8Array([...header, ...tail]));
  }
  const junk = (await b.createUnidirectionalStream()).getWriter();
  await junk.write(new Uint8Array([0x3f]));
  await junk.close().catch(() => {}); // the receiver may have stopped reading it already
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(subscriber.closedReason, null, "the subscriber's session stays open");
  const g = track.appendGroup();
  g.write(utf8("next"));
  g.close();
  for await (const object of sub) {
    assert.equal(fromUtf8(object.payload), "next");
    break;
  }
  publisher.close();
});

test("a SUBSCRIBE whose asker stops reading ends that request, not the publisher's session", async () => {
  const [a, b] = webTransportPair();
  const publisher = new MoqSession(a, { role: "client" });
  const relay = new MoqSession(b, { role: "server" });
  await Promise.all([publisher.start(), relay.start()]);
  const track = publisher.publishTrack(["r"], "v");
  const { readable, writable } = await b.createBidirectionalStream();
  readable.cancel("viewer left");
  await writable.getWriter().write(
    encodeMessage({
      type: "SUBSCRIBE",
      requestId: 1,
      namespace: [utf8("r")],
      name: utf8("v"),
      params: [[Param.SUBSCRIPTION_FILTER, encodeFilter({ type: "next-group" })]],
    }),
  );
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(publisher.closedReason, null, "the publisher's session stays open");
  assert.equal(track.subscriberCount, 0, "the abandoned subscriber is not kept");
  const sub = await relay.subscribe(["r"], "v");
  const g = track.appendGroup();
  g.write(utf8("still here"));
  g.close();
  for await (const object of sub) {
    assert.equal(fromUtf8(object.payload), "still here");
    break;
  }
  publisher.close();
});

test("objects sent before PUBLISH_DONE still arrive", async () => {
  for (let round = 0; round < 20; round++) {
    const { client: publisher, server: subscriber } = await connected();
    const track = publisher.publishTrack(["d"], "v");
    const sub = await subscriber.subscribe(["d"], "v");
    const group = track.appendGroup();
    group.write(new Uint8Array(200_000).fill(7));
    group.write(utf8("last"));
    await track.end();
    const seen = [];
    for await (const object of sub) seen.push(object.objectId);
    assert.deepEqual(seen, [0, 1], `round ${round}`);
    publisher.close();
  }
});

test("PUBLISH_DONE counts the data streams opened for the subscriber", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const track = publisher.publishTrack(["n"], "v");
  const sub = await subscriber.subscribe(["n"], "v");
  for (let g = 0; g < 3; g++) {
    const group = track.appendGroup();
    group.write(utf8(`g${g}`));
    if (g < 2) group.close();
  }
  await track.end();
  const done = await withTimeout(sub.done);
  assert.equal(done.streamCount, 3);
  publisher.close();
});

test("ending a track finishes its open group streams", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const track = publisher.publishTrack(["f"], "v");
  await subscriber.subscribe(["f"], "v");
  const group = track.appendGroup();
  group.write(utf8("open"));
  const [entry] = group.streams.values();
  await track.end();
  assert.equal(await withTimeout(settled((await entry).writer.closed)), "closed");
  publisher.close();
});

test("unsubscribing stops the open group streams", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const track = publisher.publishTrack(["s"], "v");
  const sub = await subscriber.subscribe(["s"], "v");
  const group = track.appendGroup();
  group.write(utf8("open"));
  const [entry] = group.streams.values();
  await sub.unsubscribe();
  for (let i = 0; i < 50 && track.subscriberCount; i++) await new Promise((r) => setTimeout(r, 5));
  assert.equal(await withTimeout(settled((await entry).writer.closed)), "aborted");
  publisher.close();
});

test("withdrawing a namespace cancels its request stream and sends no message", async () => {
  const { client, server } = await connected();
  const ann = await client.publishNamespace("w/cam");
  const written = [];
  const write = ann.writer.write.bind(ann.writer);
  ann.writer.write = (chunk) => (written.push(chunk), write(chunk));
  await ann.done();
  assert.equal(await withTimeout(settled(ann.writer.closed)), "aborted");
  assert.deepEqual(written, [], "draft-18 has no PUBLISH_NAMESPACE_DONE");
  // The session carries on: the namespace can be announced again.
  await client.publishNamespace("w/cam");
  assert.equal(client.closedReason ?? null, null);
  assert.equal(server.closedReason ?? null, null);
  client.close();
});

test("unsubscribing cancels the request stream and sends no message", async () => {
  const { client: publisher, server: subscriber } = await connected();
  publisher.publishTrack(["c"], "v");
  const sub = await subscriber.subscribe(["c"], "v");
  const written = [];
  const write = sub.writer.write.bind(sub.writer);
  sub.writer.write = (chunk) => (written.push(chunk), write(chunk));
  await sub.unsubscribe();
  assert.equal(await withTimeout(settled(sub.writer.closed)), "aborted");
  assert.deepEqual(written, [], "draft-18 has no UNSUBSCRIBE");
  publisher.close();
});

test("an ended track's name can be published again, as a new run", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const first = publisher.publishTrack("meet/abc/p1", "video");
  assert.throws(() => publisher.publishTrack("meet/abc/p1", "video"), /already published/);
  const sub1 = await subscriber.subscribe("meet/abc/p1", "video");
  await first.end();
  await withTimeout(sub1.done);

  // Turned on again: the same name, groups starting above the old run's.
  const second = publisher.publishTrack("meet/abc/p1", "video");
  second.nextGroup = 1_734_000_000_000;
  const sub2 = await subscriber.subscribe("meet/abc/p1", "video");
  const group = second.appendGroup();
  group.write(utf8("again"));
  group.close();
  const got = await withTimeout(sub2[Symbol.asyncIterator]().next());
  assert.equal(got.value.group, 1_734_000_000_000);
  assert.equal(fromUtf8(got.value.payload), "again");
  publisher.close();
});

test("ending an old run does not unpublish the new one", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const first = publisher.publishTrack(["m", "p"], "audio");
  const ending = first.end();
  const second = publisher.publishTrack(["m", "p"], "audio");
  await ending;
  const sub = await subscriber.subscribe(["m", "p"], "audio");
  assert.equal(second.subscriberCount, 1);
  await sub.unsubscribe?.();
  publisher.close();
});

test("connect bounds WebTransport readiness and closes a stalled transport", async () => {
  let transport;
  class WT {
    constructor() { transport = this; this.ready = new Promise(() => {}); this.closed = new Promise(() => {}); }
    close() { this.didClose = true; }
  }
  await assert.rejects(MoqSession.connect("https://relay.test", {WebTransport: WT, timeoutMs: 20}), /timed out/);
  assert.equal(transport.didClose, true);
});

test("connect bounds SETUP and supports cancellation after transport readiness", async () => {
  for (const abort of [false, true]) {
    const [a] = webTransportPair();
    const controller = new AbortController();
    const pending = MoqSession.connect("https://relay.test", {WebTransport: class {constructor() {return a;}}, timeoutMs: 30, signal: controller.signal});
    if (abort) controller.abort();
    await assert.rejects(pending, abort ? /abort/i : /timed out/);
    assert.equal(a.isClosed, true);
  }
});

test("connect succeeds within its deadline and ignores later cancellation", async () => {
  const [a, b] = webTransportPair();
  const controller = new AbortController();
  const server = new MoqSession(b, {role: "server"});
  const [client] = await Promise.all([
    MoqSession.connect("https://relay.test", {WebTransport: class {constructor() {return a;}}, signal: controller.signal, timeoutMs: 500}),
    server.start(),
  ]);
  controller.abort();
  assert.equal(a.isClosed, false);
  client.close();
});


test("a cancelled WebTransport that becomes ready late cannot start SETUP", async () => {
  let ready, transport, starts = 0;
  class WT {
    constructor() { transport = this; this.ready = new Promise(resolve => ready = resolve); this.closed = new Promise(() => {}); }
    close() { this.didClose = true; }
    createUnidirectionalStream() { starts++; throw new Error("obsolete transport started"); }
  }
  await assert.rejects(MoqSession.connect("https://relay.test", {WebTransport: WT, timeoutMs: 20}), /timed out/);
  ready();
  await new Promise(resolve => setTimeout(resolve, 5));
  assert.equal(transport.didClose, true);
  assert.equal(starts, 0);
});

test("pre-cancelled and invalid connect options do not create a transport", async () => {
  let creates = 0;
  class WT { constructor() { creates++; } }
  const controller = new AbortController(); controller.abort();
  await assert.rejects(MoqSession.connect("https://relay.test", {WebTransport: WT, signal: controller.signal}), /abort/i);
  await assert.rejects(MoqSession.connect("https://relay.test", {WebTransport: WT, timeoutMs: 0}), /positive finite/);
  assert.equal(creates, 0);
});

function cipherWith(n) {
  const c = new MediaCipher();
  c.setKey(0, new Uint8Array(32).fill(n));
  return c;
}

test("with a cipher, objects travel sealed and arrive opened, in order", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const track = publisher.publishTrack("demo/cam", "video");
  track.cipher = cipherWith(3);
  await publisher.publishNamespace("demo/cam");
  const sub = await subscriber.subscribe("demo/cam", "video", { cipher: cipherWith(3) });
  const group = track.appendGroup();
  for (let o = 0; o < 20; o++) group.write(utf8(`o${o}`));
  group.close();
  const got = [];
  for await (const object of sub) {
    got.push(fromUtf8(object.payload));
    if (got.length === 20) break;
  }
  assert.deepEqual(got, Array.from({ length: 20 }, (_, o) => `o${o}`));
  assert.equal(sub.rejected, 0);
  publisher.close();
});

test("with the wrong key or no key, a subscriber gets nothing it can play", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const track = publisher.publishTrack("demo/cam", "video");
  track.cipher = cipherWith(3);
  await publisher.publishNamespace("demo/cam");
  const wrong = await subscriber.subscribe("demo/cam", "video", { cipher: cipherWith(4) });
  const plain = await subscriber.subscribe("demo/cam", "video");
  const seen = [];
  plain.onobject = (o) => seen.push(o.payload);
  const group = track.appendGroup();
  for (let o = 0; o < 3; o++) group.write(utf8(`secret ${o}`));
  group.close();
  await withTimeout((async () => {
    while (wrong.rejected < 3 || seen.length < 3) await new Promise((r) => setTimeout(r, 5));
  })());
  for (const payload of seen) {
    assert.equal(payload[0], 0xe5);
    assert.ok(!fromUtf8(payload.subarray(17)).includes("secret"));
  }
  publisher.close();
});

test("a subscriber with a cipher drops plain objects sent into the track", async () => {
  const { client: publisher, server: subscriber } = await connected();
  const track = publisher.publishTrack("demo/cam", "video");
  await publisher.publishNamespace("demo/cam");
  const sub = await subscriber.subscribe("demo/cam", "video", { cipher: cipherWith(3) });
  const group = track.appendGroup();
  group.write(utf8("not sealed"));
  group.close();
  await withTimeout((async () => {
    while (sub.rejected < 1) await new Promise((r) => setTimeout(r, 5));
  })());
  publisher.close();
});
