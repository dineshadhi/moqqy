import { test } from "node:test";
import assert from "node:assert/strict";
import { fitTiles, TALLEST_UPRIGHT, TALLEST_WIDE, WIDEST } from "../public/meet/fit.js";

const ratio = (f) => f.w / f.h;

test("one person fills the view up to 16:9", () => {
  assert.deepEqual(fitTiles(1, 1400, 700, 10), { cols: 1, rows: 1, w: 1244, h: 700 });
  // A 4:3 area: the tile takes all of it.
  assert.deepEqual(fitTiles(1, 800, 600, 10), { cols: 1, rows: 1, w: 800, h: 600 });
});

test("one person fills a phone held upright", () => {
  assert.deepEqual(fitTiles(1, 375, 560, 8), { cols: 1, rows: 1, w: 375, h: 560 });
  // But never taller than 9:16.
  const f = fitTiles(1, 300, 900, 8);
  assert.ok(Math.abs(ratio(f) - TALLEST_UPRIGHT) < 0.01);
});

test("two people sit side by side on a laptop and stack on a phone", () => {
  assert.deepEqual(fitTiles(2, 1400, 700, 10), { cols: 2, rows: 1, w: 695, h: 700 });
  assert.deepEqual(fitTiles(2, 375, 560, 8), { cols: 1, rows: 2, w: 375, h: 276 });
});

test("more people share the space in a balanced grid", () => {
  assert.deepEqual(fitTiles(4, 1400, 700, 10), { cols: 2, rows: 2, w: 613, h: 345 });
  assert.deepEqual(fitTiles(5, 1400, 700, 10), { cols: 3, rows: 2, w: 460, h: 345 });
  const nine = fitTiles(9, 1400, 700, 10);
  assert.ok(nine.cols * nine.rows >= 9);
});

test("every tile fits inside the area, gaps included, and keeps a sane shape", () => {
  for (let n = 1; n <= 25; n++) {
    for (const [W, H] of [[1400, 700], [1920, 980], [900, 1100], [375, 560], [640, 360], [1024, 1300]]) {
      const f = fitTiles(n, W, H, 10);
      assert.ok(f.cols * f.rows >= n, `${n} in ${W}x${H}`);
      assert.ok(f.cols * f.w + (f.cols - 1) * 10 <= W + 0.5, `width of ${n} in ${W}x${H}`);
      assert.ok(f.rows * f.h + (f.rows - 1) * 10 <= H + 0.5, `height of ${n} in ${W}x${H}`);
      const tallest = W >= H ? TALLEST_WIDE : TALLEST_UPRIGHT;
      assert.ok(ratio(f) <= WIDEST + 0.02 && ratio(f) >= tallest - 0.02, `shape of ${n} in ${W}x${H}: ${ratio(f)}`);
      // No row or column left empty.
      assert.ok((f.rows - 1) * f.cols < n);
    }
  }
});

test("more people never get bigger tiles", () => {
  for (const [W, H] of [[1400, 700], [375, 560], [900, 1100]]) {
    let last = Infinity;
    for (let n = 1; n <= 16; n++) {
      const f = fitTiles(n, W, H, 10);
      assert.ok(f.w * f.h <= last + 1, `${n} in ${W}x${H}`);
      last = f.w * f.h;
    }
  }
});

test("nothing to lay out gives null", () => {
  assert.equal(fitTiles(0, 1400, 700), null);
  assert.equal(fitTiles(2, 0, 700), null);
  assert.equal(fitTiles(2, 1400, 0), null);
});
