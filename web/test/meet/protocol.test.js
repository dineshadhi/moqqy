import { test } from "node:test";
import assert from "node:assert/strict";
import { CloseCodes, LIMITS, cleanMedia, cleanMetadata, cleanName, cleanText, closeReason, peerId } from "../../src/meet/protocol.js";

test("names are one clean line, never empty", () => {
  assert.equal(cleanName("  Ada \n Lovelace\u200b "), "Ada Lovelace");
  assert.equal(cleanName(""), "Guest");
  assert.equal(cleanName(null), "Guest");
  assert.equal(cleanName("\u202eevil"), "evil");
  assert.equal(cleanName("x".repeat(100)).length, LIMITS.name);
});

test("chat text keeps newlines and drops control characters", () => {
  assert.equal(cleanText(" hi\r\nthere\u0007 "), "hi\nthere");
  assert.equal(cleanText("a\n\n\n\nb"), "a\n\nb");
  assert.equal(cleanText("   "), "");
  assert.equal(cleanText("y".repeat(5000)).length, LIMITS.text);
});

test("media lists only known tracks with positive whole run numbers", () => {
  assert.deepEqual(cleanMedia({ audio: 5, video: 1.5, screen: -1, other: 3 }), { audio: 5 });
  assert.deepEqual(cleanMedia(null), {});
});

test("metadata is a small JSON object or nothing", () => {
  assert.deepEqual(cleanMetadata({ avatar: "a.png", n: 1 }), { avatar: "a.png", n: 1 });
  assert.deepEqual(cleanMetadata([1, 2]), {});
  assert.deepEqual(cleanMetadata("text"), {});
  assert.deepEqual(cleanMetadata({ big: "x".repeat(LIMITS.metadata) }), {});
  const loop = {};
  loop.self = loop;
  assert.deepEqual(cleanMetadata(loop), {});
});

test("close codes in the 4000s end a session for good", () => {
  assert.equal(closeReason(CloseCodes.NOT_FOUND), "not-found");
  assert.equal(closeReason(CloseCodes.FORBIDDEN), "forbidden");
  assert.equal(closeReason(CloseCodes.REMOVED), "removed");
  assert.equal(closeReason(CloseCodes.FULL), "full");
  assert.equal(closeReason(4999), "closed-by-server");
  assert.equal(closeReason(1006), null);
  assert.equal(closeReason(1000), null);
});

test("participant ids are eight hex digits", () => {
  assert.match(peerId(), /^[0-9a-f]{8}$/);
});
