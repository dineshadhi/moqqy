// How big the call's video tiles can be.
//
// Pure layout maths, kept apart from the page so it can be tested in Node.

/** The widest shape a person's tile may take (width / height). */
export const WIDEST = 16 / 9;
/** The tallest: 3:4 on a wide area, so faces are not cut too thin; 9:16 on an upright one. */
export const TALLEST_WIDE = 3 / 4;
export const TALLEST_UPRIGHT = 9 / 16;

/**
 * Lay out `n` tiles in a `width` x `height` area with `gap` pixels between
 * them, as large as the area allows. Every tile gets the same size. A tile's
 * shape follows the space it gets, between `tallest` and `widest`, so one
 * person fills a phone held upright and four fill a laptop screen; the
 * video inside is cropped to fit (a shared screen is never cropped).
 *
 * Returns { cols, rows, w, h } in whole pixels, or null when nothing fits.
 */
export function fitTiles(n, width, height, gap = 10, { widest = WIDEST, tallest } = {}) {
  if (!(n > 0) || !(width > 0) || !(height > 0)) return null;
  tallest ??= width >= height ? TALLEST_WIDE : TALLEST_UPRIGHT;
  let best = null;
  for (let cols = 1; cols <= n; cols++) {
    const rows = Math.ceil(n / cols);
    // Skip shapes that leave a whole row or column empty.
    if (cols > 1 && (rows - 1) * cols >= n) continue;
    const cellW = (width - gap * (cols - 1)) / cols;
    const cellH = (height - gap * (rows - 1)) / rows;
    if (cellW <= 0 || cellH <= 0) continue;
    const ratio = Math.min(widest, Math.max(tallest, cellW / cellH));
    const w = Math.min(cellW, cellH * ratio);
    const h = w / ratio;
    const area = w * h;
    if (!best || area > best.area + 0.5) best = { cols, rows, w, h, area };
  }
  if (!best) return null;
  return { cols: best.cols, rows: best.rows, w: Math.floor(best.w), h: Math.floor(best.h) };
}
