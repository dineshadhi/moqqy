// The Worker's routing and headers, with a stand-in for the assets binding.

import { test } from "node:test";
import assert from "node:assert/strict";
import worker, { relayInfo } from "../worker/index.js";

const assets = { fetch: async (req) => new Response(`asset ${new URL(req.url).pathname}`, { headers: { "Content-Type": "text/html" } }) };

test("www redirects to the bare domain", async () => {
  const r = await worker.fetch(new Request("https://www.moqqy.com/demo/?x=1"), { ASSETS: assets });
  assert.equal(r.status, 301);
  assert.equal(r.headers.get("Location"), "https://moqqy.com/demo/?x=1");
});

test("pages get security headers", async () => {
  const r = await worker.fetch(new Request("https://moqqy.com/"), { ASSETS: assets });
  assert.equal(await r.text(), "asset /");
  assert.match(r.headers.get("Content-Security-Policy"), /connect-src 'self' https:/);
  assert.equal(r.headers.get("X-Content-Type-Options"), "nosniff");
});

test("/api/relay shares a watch URL only when a subscribe token is set", async () => {
  assert.deepEqual(relayInfo({}), {
    relay: "https://draft-18.cloudflare.mediaoverquic.com",
    draft: "draft-ietf-moq-transport-18",
    watchUrl: null,
  });
  const info = relayInfo({ MOQQY_RELAY_BASE: "https://relay.example/", MOQQY_RELAY_SUB_TOKEN: "abc" });
  assert.equal(info.watchUrl, "https://relay.example/abc");
  const r = await worker.fetch(new Request("https://moqqy.com/api/relay"), { ASSETS: assets });
  assert.equal(r.headers.get("Cache-Control"), "no-store");
  assert.equal((await r.json()).watchUrl, null);
});

test("unknown API paths are 404s", async () => {
  const r = await worker.fetch(new Request("https://moqqy.com/api/nope"), { ASSETS: assets });
  assert.equal(r.status, 404);
});
