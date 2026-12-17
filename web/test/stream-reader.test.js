import { test } from "node:test";
import assert from "node:assert/strict";
import { StreamReader } from "../src/stream-reader.js";

test("fragmented frames grow geometrically instead of copying the whole prefix per chunk", async () => {
  const size = 65536, allocations = new Set();
  let sent = 0, reader;
  reader = new StreamReader({getReader: () => ({read: async () => {
    allocations.add(reader.storage);
    if (sent === size) return {done: true};
    sent += 128;
    return {value: new Uint8Array(128).fill(7), done: false};
  }})});
  const frame = await reader.next(bytes => bytes.length < size ? null : {used: size, data: bytes});
  allocations.add(reader.storage);
  assert.equal(frame.data.length, size);
  assert.ok(frame.data.every(b => b === 7));
  const allocated = [...allocations].reduce((sum, b) => sum + b.length, 0);
  assert.ok(allocated < size * 4, `allocated ${allocated} bytes for ${size} bytes of input`);
});

test("returned field views survive parsing and filling the next frame", async () => {
  const chunks = [new Uint8Array([1, 2, 3]), new Uint8Array([4, 5])];
  const reader = new StreamReader({getReader: () => ({read: async () => chunks.length ? {value: chunks.shift()} : {done: true}})});
  const parse = b => b.length < 2 ? null : {used: 2, data: b.subarray(0, 2)};
  const first = await reader.next(parse);
  const second = await reader.next(parse);
  assert.deepEqual([...first.data], [1, 2]);
  assert.deepEqual([...second.data], [3, 4]);
  assert.deepEqual([...reader.take()], [5]);
  assert.equal(await reader.next(parse), null);
});

test("truncated framing still rejects at EOF", async () => {
  let sent = false;
  const reader = new StreamReader({getReader: () => ({read: async () => sent ? {done: true} : (sent = true, {value: new Uint8Array([1])})})});
  await assert.rejects(reader.next(() => null), /mid-message/);
});
