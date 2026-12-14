// Checks the browser wire format against vectors made by the Rust crate
// (tests/web_vectors.rs), byte for byte, in both directions.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import {
  Reader,
  Writer,
  encodeFilter,
  decodeFilter,
  encodeMessage,
  parseMessage,
  encodeSetup,
  parseSetup,
  utf8,
  NeedMore,
  ProtocolError,
} from "../public/js/moqqy/wire.js";
import { DataStreamDecoder, SubgroupEncoder, encodeSubgroupHeader } from "../public/js/moqqy/data.js";

const vectors = JSON.parse(readFileSync(new URL("./vectors.json", import.meta.url), "utf8"));
const hex = (b) => Buffer.from(b).toString("hex");
const unhex = (h) => new Uint8Array(Buffer.from(h, "hex"));

/** JSON shape -> the library's shape. */
function kvps(list) {
  return list.map(([k, v]) => {
    if (typeof v === "number") return [k, v];
    if (v.bytes !== undefined) return [k, unhex(v.bytes)];
    return [k, { group: v.location[0], object: v.location[1] }];
  });
}

function message(js) {
  const m = { ...js };
  if (m.namespace) m.namespace = m.namespace.map(utf8);
  if (typeof m.name === "string") m.name = utf8(m.name);
  if (m.params) m.params = kvps(m.params);
  if (m.trackProperties) m.trackProperties = kvps(m.trackProperties);
  if (m.uri) m.uri = unhex(m.uri.bytes);
  return m;
}

for (const v of vectors) {
  test(`vector: ${v.name}`, () => {
    switch (v.kind) {
      case "varint": {
        const n = BigInt(v.value);
        const value = n <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(n) : n;
        assert.equal(hex(new Writer().varint(value).finish()), v.hex);
        assert.equal(new Reader(unhex(v.hex)).varint(), value);
        break;
      }
      case "setup": {
        const options = kvps(v.options);
        assert.equal(hex(encodeSetup(options)), v.hex);
        const parsed = parseSetup(unhex(v.hex));
        assert.deepEqual(parsed.options, options);
        assert.equal(parsed.used, v.hex.length / 2);
        break;
      }
      case "filter":
        assert.equal(hex(encodeFilter(v.filter)), v.hex);
        assert.deepEqual(decodeFilter(unhex(v.hex)), v.filter);
        break;
      case "message": {
        const m = message(v.message);
        assert.equal(hex(encodeMessage(m)), v.hex);
        const parsed = parseMessage(unhex(v.hex));
        assert.equal(parsed.used, v.hex.length / 2);
        assert.deepEqual(parsed.message, m);
        break;
      }
      case "subgroup-stream": {
        const enc = new SubgroupEncoder(v.header);
        const parts = [encodeSubgroupHeader(v.header)];
        for (const o of v.objects) {
          const props = kvps(o.properties);
          parts.push(o.status === null ? enc.object(o.id, unhex(o.payload), props) : enc.status(o.id, o.status, props));
        }
        assert.equal(parts.map(hex).join(""), v.hex);

        // Decode it, fed one byte at a time.
        const dec = new DataStreamDecoder();
        const events = [];
        for (const b of unhex(v.hex)) {
          dec.push(Uint8Array.of(b));
          for (let ev = dec.poll(); ev; ev = dec.poll()) events.push(ev);
        }
        dec.finish();
        assert.equal(dec.poll(), null);
        assert.ok(dec.done);
        assert.deepEqual(events[0], { kind: "subgroup", header: v.header });
        assert.deepEqual(
          events.slice(1).map((e) => ({ id: e.objectId, payload: hex(e.payload), properties: e.properties, status: e.status })),
          v.objects.map((o) => ({ id: o.id, payload: o.payload, properties: kvps(o.properties), status: o.status })),
        );
        break;
      }
      default:
        assert.fail(`unknown vector kind ${v.kind}`);
    }
  });
}

test("partial frames wait for more bytes", () => {
  const frame = encodeMessage({ type: "REQUEST_ERROR", code: 1, retryInterval: 0, reason: "no" });
  for (let i = 0; i < frame.length; i++) assert.equal(parseMessage(frame.subarray(0, i)), null);
  assert.equal(parseMessage(frame).used, frame.length);
});

test("malformed messages are protocol errors", () => {
  // REQUEST_OK whose payload claims a parameter it does not carry.
  assert.throws(() => parseMessage(Uint8Array.of(0x07, 0x00, 0x01, 0x01)), ProtocolError);
  // Trailing bytes inside a frame.
  assert.throws(() => parseMessage(Uint8Array.of(0x0a, 0x00, 0x01, 0x00)), ProtocolError);
  // An unknown message type.
  assert.throws(() => parseMessage(Uint8Array.of(0x3f, 0x00, 0x00)), ProtocolError);
});

test("a data stream that ends mid-object is an error", () => {
  const h = { trackAlias: 1, group: 0, subgroup: "zero", priority: 128, hasProperties: false, endOfGroup: false, firstObject: false };
  const enc = new SubgroupEncoder(h);
  const bytes = [...encodeSubgroupHeader(h), ...enc.object(0, utf8("hello"))];
  const dec = new DataStreamDecoder();
  dec.push(Uint8Array.from(bytes.slice(0, -1)));
  dec.poll();
  dec.finish();
  assert.throws(() => dec.poll(), ProtocolError);
});

test("reader reports short input", () => {
  assert.throws(() => new Reader(Uint8Array.of(0xc0, 0x00)).varint(), NeedMore);
});

test("large objects arriving in small chunks decode whole, in order", () => {
  const h = { trackAlias: 3, group: 9, subgroup: "zero", priority: 128, hasProperties: false, endOfGroup: false, firstObject: false };
  const enc = new SubgroupEncoder(h);
  const sizes = [300_000, 5, 70_000, 1];
  const payloads = sizes.map((n, k) => Uint8Array.from({ length: n }, (_, i) => (i * 7 + k) & 0xff));
  const parts = [encodeSubgroupHeader(h), ...payloads.map((p, i) => enc.object(i, p))];
  const all = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
  let at = 0;
  for (const p of parts) {
    all.set(p, at);
    at += p.length;
  }
  const dec = new DataStreamDecoder();
  const objects = [];
  for (let i = 0; i < all.length; i += 1200) {
    dec.push(all.subarray(i, i + 1200));
    for (let ev = dec.poll(); ev; ev = dec.poll()) if (ev.kind === "object") objects.push(ev);
  }
  dec.finish();
  assert.equal(dec.poll(), null);
  assert.ok(dec.done);
  assert.deepEqual(objects.map((o) => o.objectId), [0, 1, 2, 3]);
  objects.forEach((o, i) => assert.deepEqual(o.payload, payloads[i]));
});
