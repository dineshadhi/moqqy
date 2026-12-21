// The Worker's routing and headers, with a stand-in for the assets binding.

import { test } from "node:test";
import assert from "node:assert/strict";
import worker, { relayInfo, relayToken, streamName, meetRedirect, MEET_URL, OPEN_LIMITS } from "../worker/index.js";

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
    open: null,
  });
  const info = relayInfo({ MOQQY_RELAY_BASE: "https://relay.example/", MOQQY_RELAY_SUB_TOKEN: "abc" });
  assert.equal(info.watchUrl, "https://relay.example/abc");
  const r = await worker.fetch(new Request("https://moqqy.com/api/relay"), { ASSETS: assets });
  assert.equal(r.headers.get("Cache-Control"), "no-store");
  assert.equal((await r.json()).watchUrl, null);
});

test("old Meet links go to meet.moqqy.com, meeting links to the same call code", async () => {
  const to = (path) => meetRedirect(new URL(`https://moqqy.com${path}`));
  assert.equal(MEET_URL, "https://meet.moqqy.com");
  assert.equal(to("/meet"), "https://meet.moqqy.com/");
  assert.equal(to("/meet/"), "https://meet.moqqy.com/");
  assert.equal(to("/meet/kfr-tmb-wad"), "https://meet.moqqy.com/r/kfr-tmb-wad");
  assert.equal(to("/meet/KFRTMBWAD/"), "https://meet.moqqy.com/r/KFRTMBWAD");
  assert.equal(to("/meet/meet.js"), "https://meet.moqqy.com/");
  assert.equal(to("/meet/a/b"), "https://meet.moqqy.com/");
  assert.equal(to("/meeting"), null);
  for (const path of ["/demo", "/demo/?watch=old", "/demo/index.html"]) {
    const demo = await worker.fetch(new Request(`https://moqqy.com${path}`), { ASSETS: assets });
    assert.equal(demo.status, 302);
    assert.equal(demo.headers.get("Location"), "https://meet.moqqy.com/");
  }
  const r = await worker.fetch(new Request("https://moqqy.com/meet/kfr-tmb-wad?x=1"), { ASSETS: assets });
  assert.equal(r.status, 302);
  assert.equal(r.headers.get("Location"), "https://meet.moqqy.com/r/kfr-tmb-wad");
  assert.equal(r.headers.get("X-Content-Type-Options"), "nosniff");
});

test("Meet's old API is gone", async () => {
  const r = await worker.fetch(new Request("https://moqqy.com/api/meet", { method: "POST" }), { ASSETS: assets });
  assert.equal(r.status, 404);
});

test("unknown API paths are 404s", async () => {
  const r = await worker.fetch(new Request("https://moqqy.com/api/nope"), { ASSETS: assets });
  assert.equal(r.status, 404);
});

test("pages allow Turnstile's script and frame, and nothing else new", async () => {
  const r = await worker.fetch(new Request("https://moqqy.com/"), { ASSETS: assets });
  const csp = r.headers.get("Content-Security-Policy");
  assert.match(csp, /script-src 'self' https:\/\/challenges\.cloudflare\.com;/);
  assert.match(csp, /frame-src https:\/\/challenges\.cloudflare\.com;/);
  assert.match(csp, /style-src 'self';/);
});

// ---------------------------------------------------------------------
// Open publishing
// ---------------------------------------------------------------------

const OPEN_ENV = {
  MOQQY_RELAY_BASE: "https://relay.example",
  MOQQY_RELAY_PUB_SUB_TOKEN: "pub/secret",
  MOQQY_RELAY_SUB_TOKEN: "sub",
  TURNSTILE_SITE_KEY: "site-key",
  TURNSTILE_SECRET_KEY: "secret-key",
};

/** Runs `body` with siteverify answering `outcome`, recording each call. */
async function withSiteverify(outcome, body) {
  const real = globalThis.fetch;
  const calls = [];
  globalThis.fetch = async (url, init) => {
    assert.equal(String(url), "https://challenges.cloudflare.com/turnstile/v0/siteverify");
    calls.push(Object.fromEntries(init.body));
    return new Response(JSON.stringify(outcome));
  };
  try {
    return await body(calls);
  } finally {
    globalThis.fetch = real;
  }
}

let ip = 0;
function publishRequest(body = { turnstile: "token-from-widget" }, headers = {}) {
  ip += 1;
  return new Request("https://moqqy.com/api/publish", {
    method: "POST",
    headers: { "Content-Type": "application/json", "CF-Connecting-IP": `192.0.2.${ip}`, ...headers },
    body: typeof body === "string" ? body : JSON.stringify(body),
  });
}

test("/api/relay offers open publishing only when all three secrets are set", () => {
  assert.deepEqual(relayInfo(OPEN_ENV).open, { turnstileSiteKey: "site-key", ...OPEN_LIMITS });
  for (const missing of ["MOQQY_RELAY_PUB_SUB_TOKEN", "TURNSTILE_SITE_KEY", "TURNSTILE_SECRET_KEY"]) {
    assert.equal(relayInfo({ ...OPEN_ENV, [missing]: "" }).open, null, `${missing} unset`);
  }
  // The publish token itself never appears in /api/relay.
  assert.doesNotMatch(JSON.stringify(relayInfo(OPEN_ENV)), /pub/);
});

test("broadcasts from the demo may run 15 minutes at up to 1080p", () => {
  assert.deepEqual(OPEN_LIMITS, { maxSeconds: 15 * 60, maxHeight: 1080 });
});

test("/api/publish hands out a publish URL and a fresh name after the check", async () => {
  await withSiteverify({ success: true, action: "publish" }, async (calls) => {
    const r = await worker.fetch(publishRequest(), { ...OPEN_ENV, ASSETS: assets });
    assert.equal(r.status, 200);
    assert.equal(r.headers.get("Cache-Control"), "no-store");
    const body = await r.json();
    assert.equal(body.url, "https://relay.example/pub%2Fsecret");
    assert.match(body.name, /^[a-z]+-[a-z]+-\d{5}$/);
    assert.equal(body.maxSeconds, OPEN_LIMITS.maxSeconds);
    assert.equal(body.maxHeight, OPEN_LIMITS.maxHeight);
    assert.equal(calls.length, 1);
    assert.equal(calls[0].secret, "secret-key");
    assert.equal(calls[0].response, "token-from-widget");
    assert.match(calls[0].remoteip, /^192\.0\.2\./);
  });
});

test("/api/publish refuses a failed, missing or wrong-action check", async () => {
  const env = { ...OPEN_ENV, ASSETS: assets };
  await withSiteverify({ success: false }, async () => {
    const r = await worker.fetch(publishRequest(), env);
    assert.equal(r.status, 403);
    assert.doesNotMatch(await r.text(), /secret/);
  });
  await withSiteverify({ success: true, action: "login" }, async () => {
    assert.equal((await worker.fetch(publishRequest(), env)).status, 403);
  });
  await withSiteverify({ success: true }, async (calls) => {
    assert.equal((await worker.fetch(publishRequest({}), env)).status, 400);
    assert.equal((await worker.fetch(publishRequest("not json"), env)).status, 400);
    assert.equal(calls.length, 0);
  });
});

test("/api/publish is off without the secrets, and POST only", async () => {
  const off = await worker.fetch(publishRequest(), { ASSETS: assets });
  assert.equal(off.status, 404);
  const get = await worker.fetch(new Request("https://moqqy.com/api/publish"), { ...OPEN_ENV, ASSETS: assets });
  assert.equal(get.status, 405);
  assert.equal(get.headers.get("Allow"), "POST");
});

test("/api/publish limits each visitor through the rate limit binding", async () => {
  const keys = [];
  let left = 2;
  const PUBLISH_LIMIT = { limit: async ({ key }) => (keys.push(key), { success: left-- > 0 }) };
  const env = { ...OPEN_ENV, PUBLISH_LIMIT, ASSETS: assets };
  await withSiteverify({ success: true }, async (calls) => {
    const headers = { "CF-Connecting-IP": "198.51.100.7" };
    assert.equal((await worker.fetch(publishRequest(undefined, headers), env)).status, 200);
    assert.equal((await worker.fetch(publishRequest(undefined, headers), env)).status, 200);
    const limited = await worker.fetch(publishRequest(undefined, headers), env);
    assert.equal(limited.status, 429);
    assert.equal(limited.headers.get("Retry-After"), "60");
    // A limited visitor never reaches siteverify.
    assert.equal(calls.length, 2);
  });
  assert.deepEqual(keys, Array(3).fill("publish:198.51.100.7"));
});

test("/api/publish has a per-visitor backstop without the binding", async () => {
  const env = { ...OPEN_ENV, ASSETS: assets };
  const headers = { "CF-Connecting-IP": "203.0.113.9" };
  await withSiteverify({ success: true }, async () => {
    const statuses = [];
    for (let i = 0; i < 4; i++) statuses.push((await worker.fetch(publishRequest(undefined, headers), env)).status);
    assert.deepEqual(statuses, [200, 200, 200, 429]);
  });
});

test("stream names vary", () => {
  const names = new Set(Array.from({ length: 50 }, streamName));
  assert.ok(names.size > 45);
});

test("relayToken cleans up a pasted token", () => {
  const jwt = "eyJh.eyJh.sig-_x";
  assert.equal(relayToken(jwt), jwt);
  assert.equal(relayToken(` ${jwt}\n`), jwt);
  assert.equal(relayToken(`"${jwt}"`), jwt);
  assert.equal(relayToken(`Bearer ${jwt}`), jwt);
  assert.equal(relayToken(`https://draft-18.cloudflare.mediaoverquic.com/${jwt}`), jwt);
  assert.equal(relayToken(`https://draft-18.cloudflare.mediaoverquic.com/${jwt}/\n`), jwt);
  assert.equal(relayToken(undefined), "");
  assert.equal(relayToken("  \n"), "");
});

test("tokens with stray whitespace still make clean relay URLs", async () => {
  const info = relayInfo({ MOQQY_RELAY_SUB_TOKEN: "sub-tok\n" });
  assert.equal(info.watchUrl, "https://draft-18.cloudflare.mediaoverquic.com/sub-tok");
  const env = {
    MOQQY_RELAY_PUB_SUB_TOKEN: " https://draft-18.cloudflare.mediaoverquic.com/pub-tok \n",
    TURNSTILE_SITE_KEY: "site ",
    TURNSTILE_SECRET_KEY: " secret\n",
  };
  assert.equal(relayInfo(env).open.turnstileSiteKey, "site");
  const original = globalThis.fetch;
  let secret;
  globalThis.fetch = async (_url, init) => {
    secret = init.body.get("secret");
    return new Response(JSON.stringify({ success: true, action: "publish" }));
  };
  try {
    const res = await worker.fetch(
      new Request("https://moqqy.com/api/publish", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ turnstile: "t" }),
      }),
      env,
    );
    const body = await res.json();
    assert.equal(res.status, 200);
    assert.equal(body.url, "https://draft-18.cloudflare.mediaoverquic.com/pub-tok");
    assert.equal(secret, "secret");
  } finally {
    globalThis.fetch = original;
  }
});

test("a token that is only whitespace does not turn open publishing on", () => {
  const env = { MOQQY_RELAY_PUB_SUB_TOKEN: " \n", TURNSTILE_SITE_KEY: "s", TURNSTILE_SECRET_KEY: "k" };
  assert.equal(relayInfo(env).open, null);
});
