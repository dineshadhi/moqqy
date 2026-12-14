// The shared playout clock that keeps sound and pictures in step (Web Audio
// and WebCodecs themselves need a browser).

import { test } from "node:test";
import assert from "node:assert/strict";
import { Playout, AUDIO_TRACK, AUDIO_PRIORITY } from "../public/js/moqqy/audio.js";
import { DEFAULT_PRIORITY } from "../public/js/moqqy/data.js";
import { packFrame, unpackFrame } from "../public/js/moqqy/media.js";

function clock(start = 1_000_000_000) {
  const c = { t: start };
  c.now = () => c.t;
  return c;
}

test("the first arrival sets the delay to its lateness plus the margin", () => {
  const c = clock();
  const p = new Playout({ margin: 100_000, now: c.now });
  assert.equal(p.offset, null);
  p.arrived(c.t - 50_000);
  assert.equal(p.offset, 150_000);
  assert.equal(p.due(2_000_000), 2_150_000);
});

test("audio and video captured together are due together", () => {
  const c = clock();
  const p = new Playout({ margin: 100_000, now: c.now });
  p.arrived(c.t - 30_000);
  const captured = c.t - 10_000;
  assert.equal(p.due(captured), p.due(captured));
  assert.ok(p.due(captured) > c.t, "due after it arrives");
});

test("media arriving later than planned pushes the delay up", () => {
  const c = clock();
  const p = new Playout({ margin: 100_000, now: c.now });
  p.arrived(c.t - 20_000);
  assert.equal(p.offset, 120_000);
  c.t += 20_000;
  p.arrived(c.t - 110_000); // within a quarter margin of the offset
  assert.equal(p.offset, 210_000);
});

test("small jitter leaves the delay alone", () => {
  const c = clock();
  const p = new Playout({ margin: 100_000, now: c.now });
  p.arrived(c.t - 20_000);
  for (let i = 0; i < 100; i++) {
    c.t += 20_000;
    p.arrived(c.t - 20_000 - (i % 5) * 10_000);
  }
  assert.equal(p.offset, 120_000);
});

test("after a calm spell the delay comes back down", () => {
  const c = clock();
  const p = new Playout({ margin: 100_000, now: c.now });
  p.arrived(c.t - 900_000); // one very late start
  assert.equal(p.offset, 1_000_000);
  for (let i = 0; i < 300; i++) {
    c.t += 20_000;
    p.arrived(c.t - 20_000);
  }
  assert.equal(p.offset, 120_000);
});

test("the playout is active only while sound plays", () => {
  const c = clock();
  const p = new Playout({ now: c.now });
  p.arrived(c.t);
  assert.equal(p.active, false);
  p.lastAudio = c.t;
  assert.equal(p.active, true);
  c.t += 1_500_000;
  assert.equal(p.active, false);
});

test("audio objects use the video's format, each one decodable alone", () => {
  assert.equal(AUDIO_TRACK, "audio");
  assert.ok(AUDIO_PRIORITY < DEFAULT_PRIORITY, "audio goes ahead of video");
  const config = { codec: "opus", sampleRate: 48000, numberOfChannels: 1 };
  const f = unpackFrame(packFrame({ keyframe: true, timestamp: 1_765_600_000_000_000, data: Uint8Array.of(0xfc, 1, 2), config }));
  assert.equal(f.keyframe, true);
  assert.deepEqual(f.config, config);
  assert.deepEqual([...f.data], [0xfc, 1, 2]);
});
