import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { check, readConfig } from "../scripts/check-worker-vars.mjs";

const config = readFileSync(new URL("../wrangler.jsonc", import.meta.url), "utf8");

function api(status, bindings) {
  const calls = [];
  const fetch = async (url, init) => {
    calls.push({ url, init });
    return new Response(JSON.stringify({ success: status === 200, result: { bindings } }), { status });
  };
  return { fetch, calls };
}

const base = { accountId: "acct", token: "tok", script: "moqqy", declared: ["MOQQY_RELAY_BASE"] };

test("readConfig finds the Worker name and its vars", () => {
  assert.deepEqual(readConfig(config), { name: "moqqy", vars: ["MOQQY_RELAY_BASE"] });
});

test("reads the Worker's settings with the token", async () => {
  const { fetch, calls } = api(200, []);
  await check({ ...base, fetch });
  assert.equal(calls[0].url, "https://api.cloudflare.com/client/v4/accounts/acct/workers/scripts/moqqy/settings");
  assert.equal(calls[0].init.headers.Authorization, "Bearer tok");
});

test("declared variables and secrets pass, and plain values are masked", async () => {
  const { fetch } = api(200, [
    { type: "plain_text", name: "MOQQY_RELAY_BASE", text: "https://relay.example" },
    { type: "secret_text", name: "TURNSTILE_SECRET_KEY" },
    { type: "assets", name: "ASSETS" },
  ]);
  const { ok, lines } = await check({ ...base, fetch });
  assert.equal(ok, true);
  assert.deepEqual(lines.filter((l) => l.startsWith("::add-mask::")), ["::add-mask::https://relay.example"]);
});

test("an undeclared plain-text variable fails, naming it but never printing it", async () => {
  const { fetch } = api(200, [
    { type: "plain_text", name: "MOQQY_RELAY_BASE", text: "https://relay.example" },
    { type: "plain_text", name: "TURNSTILE_SECRET_KEY", text: "very-secret-value" },
  ]);
  const { ok, lines } = await check({ ...base, fetch });
  assert.equal(ok, false);
  assert.ok(lines.includes("::add-mask::very-secret-value"));
  const visible = lines.filter((l) => !l.startsWith("::add-mask::")).join("\n");
  assert.match(visible, /TURNSTILE_SECRET_KEY/);
  assert.match(visible, /type Secret/);
  assert.doesNotMatch(visible, /very-secret-value/);
  // The masks come before the error, so the runner hides the value first.
  assert.ok(lines.at(-1).startsWith("::error::"));
});

test("values with workflow-command characters are escaped and split by line", async () => {
  const { fetch } = api(200, [{ type: "plain_text", name: "X", text: "a%b\nc" }]);
  const { lines } = await check({ ...base, fetch });
  assert.deepEqual(lines.filter((l) => l.startsWith("::add-mask::")), ["::add-mask::a%25b", "::add-mask::c"]);
});

test("a Worker that does not exist yet passes", async () => {
  const { fetch } = api(404, []);
  assert.equal((await check({ ...base, fetch })).ok, true);
});

test("an API error stops the deploy", async () => {
  const { fetch } = api(403, []);
  const { ok, lines } = await check({ ...base, fetch });
  assert.equal(ok, false);
  assert.match(lines[0], /HTTP 403/);
});
