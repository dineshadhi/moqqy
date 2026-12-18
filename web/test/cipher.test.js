// End-to-end payload encryption (MediaCipher).

import { test } from "node:test";
import assert from "node:assert/strict";
import { MediaCipher, objectAad, toBase64, fromBase64 } from "../src/cipher.js";

const key = (n) => new Uint8Array(32).fill(n);
const aad = (g = 0, o = 0) => objectAad("moqqy/meet/room/ab", "video", g, o);

test("base64url round trips", () => {
  const bytes = Uint8Array.from({ length: 50 }, (_, i) => i * 5);
  const text = toBase64(bytes);
  assert.doesNotMatch(text, /[+/=]/);
  assert.deepEqual(fromBase64(text), bytes);
});

test("a sealed payload opens with the same key and place, and not otherwise", async () => {
  const a = new MediaCipher();
  const b = new MediaCipher();
  assert.equal(await a.seal(new Uint8Array([1, 2, 3]), aad()), null, "no key yet: nothing is sent");
  a.setKey(0, key(7));
  b.setKey(0, toBase64(key(7)));
  const sealed = await a.seal(new Uint8Array([1, 2, 3]), aad(4, 2));
  assert.equal(sealed[0], 0xe5);
  assert.equal(sealed.length, 1 + 4 + 12 + 3 + 16);
  assert.deepEqual(await b.open(sealed, aad(4, 2)), new Uint8Array([1, 2, 3]));
  assert.equal(await b.open(sealed, aad(4, 3)), null, "moved to another object");
  const tampered = sealed.slice();
  tampered[tampered.length - 1] ^= 1;
  assert.equal(await b.open(tampered, aad(4, 2)), null);
  assert.equal(await b.open(new Uint8Array([1, 2, 3]), aad(4, 2)), null, "plain data");
  const other = new MediaCipher();
  other.setKey(0, key(8));
  assert.equal(await other.open(sealed, aad(4, 2)), null, "another key");
  assert.equal(b.stats.rejected, 3);
});

test("after a key change, objects under the last few keys still open, and older ones do not", async () => {
  const sender = new MediaCipher();
  const receiver = new MediaCipher({ keep: 2 });
  sender.setKey(0, key(1));
  const old = await sender.seal(new Uint8Array([9]), aad());
  sender.setKey(1, key(2));
  const mid = await sender.seal(new Uint8Array([8]), aad());
  receiver.setKey(0, key(1));
  receiver.setKey(1, key(2));
  assert.deepEqual(await receiver.open(old, aad()), new Uint8Array([9]));
  receiver.setKey(2, key(3));
  assert.deepEqual(await receiver.open(mid, aad()), new Uint8Array([8]));
  assert.equal(await receiver.open(old, aad()), null);
});

test("keys must be 16 or 32 bytes with a u32 epoch", () => {
  const c = new MediaCipher();
  assert.throws(() => c.setKey(0, new Uint8Array(5)), RangeError);
  assert.throws(() => c.setKey(-1, key(1)), RangeError);
  assert.equal(c.ready, false);
  c.setKey(0, new Uint8Array(16));
  assert.equal(c.ready, true);
});
