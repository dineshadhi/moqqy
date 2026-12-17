// Meeting codes: nine lowercase letters in threes, like "kfr-tmb-wad".
// The same codes moqqy.com/meet uses, so a code can be read out loud.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

/** Letters for codes: lowercase, without i, l and o, which are easy to mistake for 1, I and 0. */
export const CODE_LETTERS = "abcdefghjkmnpqrstuvwxyz";

/** A meeting code (23^9 codes, about 1.8 trillion). */
export const CODE_PATTERN = /^[a-hjkmnp-z]{3}-[a-hjkmnp-z]{3}-[a-hjkmnp-z]{3}$/;

/** A new random meeting code. */
export function meetingCode(random = (n) => crypto.getRandomValues(new Uint32Array(n))) {
  // 23 does not divide 2^32 evenly; the bias this leaves is far too small to matter.
  const letters = [...random(9)].map((v) => CODE_LETTERS[v % CODE_LETTERS.length]).join("");
  return `${letters.slice(0, 3)}-${letters.slice(3, 6)}-${letters.slice(6)}`;
}

/**
 * A meeting code from whatever someone typed or pasted: a link ending in the
 * code, capitals, spaces or no dashes. Returns null if it is not a code.
 */
export function parseCode(input) {
  let text = String(input ?? "").trim().toLowerCase();
  const inLink = text.match(/^[a-z]+:\/\/[^/]+\/(?:.*\/)?([^/?#\s]+)\/?(?:[?#].*)?$/);
  if (inLink) text = inLink[1];
  const letters = text.replace(/[^a-z]/g, "");
  if (letters.length !== 9) return null;
  const code = `${letters.slice(0, 3)}-${letters.slice(3, 6)}-${letters.slice(6)}`;
  return CODE_PATTERN.test(code) ? code : null;
}
