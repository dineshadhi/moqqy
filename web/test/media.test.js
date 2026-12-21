// The video object format and sizing helpers (WebCodecs itself needs a browser).

import { test } from "node:test";
import assert from "node:assert/strict";
import {
  packFrame,
  unpackFrame,
  fitSize,
  nowMicros,
  FLAG_KEY,
  FLAG_CONFIG,
  codecName,
  isAnnexB,
  annexBNalTypes,
  avccParameterSets,
  normalizeAnnexB,
  VideoPlayer,
} from "../src/media.js";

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

const SPS = Uint8Array.of(0x67, 0x42, 0xe0, 0x1f, 0xaa);
const PPS = Uint8Array.of(0x68, 0xce, 0x3c, 0x80);
const IDR = Uint8Array.of(0x65, 0x88, 0x84, 0x00);
const SLICE = Uint8Array.of(0x41, 0x9a, 0x02);
const sc = (...units) => Uint8Array.from(units.flatMap((u) => [0, 0, 0, 1, ...u]));
const lp = (...units) => Uint8Array.from(units.flatMap((u) => [0, 0, (u.length >> 8) & 0xff, u.length & 0xff, ...u]));
// avcC: version, profile, compat, level, 0xff (4-byte lengths), 0xe1 (1 SPS), SPS, 1 PPS, PPS.
const AVCC = Uint8Array.of(1, 0x42, 0xe0, 0x1f, 0xff, 0xe1, 0, SPS.length, ...SPS, 1, 0, PPS.length, ...PPS);

test("codecName gives everyday names", () => {
  assert.equal(codecName("avc1.42E01F"), "H.264");
  assert.equal(codecName("vp8"), "VP8");
  assert.equal(codecName("vp09.00.10.08"), "VP9");
  assert.equal(codecName("hev1.1.6.L93.B0"), "hev1.1.6.L93.B0");
});

test("Annex B helpers find start codes and NAL types", () => {
  assert.ok(isAnnexB(sc(IDR)));
  assert.ok(isAnnexB(Uint8Array.of(0, 0, 1, 0x65)));
  assert.ok(!isAnnexB(lp(IDR)));
  assert.deepEqual(annexBNalTypes(sc(SPS, PPS, IDR)), [7, 8, 5]);
});

test("avccParameterSets reads the SPS and PPS", () => {
  assert.deepEqual(avccParameterSets(AVCC), [SPS, PPS]);
  assert.deepEqual(avccParameterSets(Uint8Array.of(0, 1, 2)), []);
});

test("normalizeAnnexB leaves good Annex B alone", () => {
  const key = sc(SPS, PPS, IDR);
  assert.equal(normalizeAnnexB(key, { keyframe: true, parameterSets: [SPS, PPS] }), key);
  const delta = sc(SLICE);
  assert.equal(normalizeAnnexB(delta, { parameterSets: [SPS, PPS] }), delta);
});

test("normalizeAnnexB adds missing parameter sets to keyframes", () => {
  assert.deepEqual(normalizeAnnexB(sc(IDR), { keyframe: true, parameterSets: [SPS, PPS] }), sc(SPS, PPS, IDR));
});

test("normalizeAnnexB rewrites length-prefixed frames", () => {
  assert.deepEqual(normalizeAnnexB(lp(IDR), { keyframe: true, parameterSets: avccParameterSets(AVCC) }), sc(SPS, PPS, IDR));
  assert.deepEqual(normalizeAnnexB(lp(SLICE, SLICE)), sc(SLICE, SLICE));
});

test("a video player counts late and skipped groups and the bytes it got", () => {
  const player = new VideoPlayer({ getContext: () => ({}) });
  const obj = (group, keyframe = true) => ({ status: null, group, payload: packFrame({ keyframe, timestamp: 1, data: new Uint8Array(10) }) });
  player.onObject(obj(5));
  player.onObject(obj(4)); // an older group, late
  player.onObject(obj(8)); // groups 6 and 7 never came
  player.onObject(obj(9, false)); // waits for a keyframe: not decodable
  assert.equal(player.stats.received, 3);
  assert.equal(player.stats.bytes, 3 * obj(5).payload.length);
  assert.equal(player.stats.lateGroups, 1);
  assert.equal(player.stats.skippedGroups, 2);
  assert.equal(player.stats.dropped, 1);
  assert.equal(player.stats.freezes, 0);
});
