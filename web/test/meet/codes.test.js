import { test } from "node:test";
import assert from "node:assert/strict";
import { CODE_PATTERN, meetingCode, parseCode } from "../../src/meet/codes.js";

test("meeting codes are nine easy letters in threes", () => {
  const seen = new Set();
  for (let i = 0; i < 500; i++) {
    const code = meetingCode();
    assert.match(code, CODE_PATTERN);
    assert.doesNotMatch(code, /[ilo]/);
    seen.add(code);
  }
  assert.equal(seen.size, 500);
});

test("a code can come from any random source", () => {
  assert.equal(meetingCode((n) => new Uint32Array(n)), "aaa-aaa-aaa");
});

test("typed codes and links become the code", () => {
  assert.equal(parseCode("kfr-tmb-wad"), "kfr-tmb-wad");
  assert.equal(parseCode("  KFR TMB WAD "), "kfr-tmb-wad");
  assert.equal(parseCode("kfrtmbwad"), "kfr-tmb-wad");
  assert.equal(parseCode("https://moqqy.com/meet/kfr-tmb-wad"), "kfr-tmb-wad");
  assert.equal(parseCode("https://example.com/rooms/KFRTMBWAD/?x=1#y"), "kfr-tmb-wad");
});

test("things that are not codes give null", () => {
  for (const bad of ["", null, undefined, "kfr-tmb-wa", "kfr-tmb-wadd", "ilo-ilo-ilo", "123-456-789", "https://example.com/"]) {
    assert.equal(parseCode(bad), null, String(bad));
  }
});
