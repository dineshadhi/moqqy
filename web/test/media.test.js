// The video object format and sizing helpers (WebCodecs itself needs a browser).

import { test } from "node:test";
import assert from "node:assert/strict";
import { packFrame, unpackFrame, fitSize, nowMicros, FLAG_KEY, FLAG_CONFIG } from "../public/js/moqqy/media.js";

test("a keyframe with its config round-trips", () => {
  const data = Uint8Array.of(0, 0, 0, 1, 0x67, 0x42);
  const config = { codec: "avc1.42E01F", width: 1280, height: 720 };
  const bytes = packFrame({ keyframe: true, timestamp: 1_765_600_000_000_000, data, config });
  assert.equal(bytes[0], FLAG_KEY | FLAG_CONFIG);
  const f = unpackFrame(bytes);
  assert.equal(f.keyframe, true);
  assert.equal(f.timestamp, 1_765_600_000_000_000);
  assert.deepEqual(f.config, config);
  assert.deepEqual([...f.data], [...data]);
});

test("a delta frame carries no config", () => {
  const bytes = packFrame({ keyframe: false, timestamp: 42, data: Uint8Array.of(9, 9) });
  assert.equal(bytes[0], 0);
  const f = unpackFrame(bytes);
  assert.equal(f.keyframe, false);
  assert.equal(f.config, null);
  assert.deepEqual([...f.data], [9, 9]);
});

test("fitSize keeps the shape and even sizes", () => {
  assert.deepEqual(fitSize(1920, 1080, 1280, 720), { width: 1280, height: 720 });
  assert.deepEqual(fitSize(640, 480, 1280, 720), { width: 640, height: 480 });
  assert.deepEqual(fitSize(1080, 1920, 1280, 720), { width: 406, height: 720 });
  assert.deepEqual(fitSize(1001, 667, 1280, 720), { width: 1002, height: 668 });
});

test("timestamps are microseconds since the epoch", () => {
  const t = nowMicros();
  assert.ok(Math.abs(t / 1000 - Date.now()) < 1000);
  assert.ok(Number.isSafeInteger(t));
});
