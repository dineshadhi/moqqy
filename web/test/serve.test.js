// The local server: the real Worker in front of ./public.

import { test } from "node:test";
import assert from "node:assert/strict";
import { serve } from "../serve.js";

test("serves the site, the demo and the API through the Worker", async () => {
  const site = await serve(0);
  try {
    const home = await fetch(`${site.url}/`);
    assert.equal(home.status, 200);
    assert.match(await home.text(), /moqqy/);
    assert.match(home.headers.get("Content-Security-Policy"), /script-src 'self'/);
    const demo = await fetch(`${site.url}/demo`, { redirect: "manual" });
    assert.equal(demo.status, 307);
    assert.equal(demo.headers.get("Location"), "/demo/");
    assert.equal((await fetch(`${site.url}/demo/`)).status, 200);
    const js = await fetch(`${site.url}/js/moqqy/index.js`);
    assert.match(js.headers.get("Content-Type"), /javascript/);
    assert.equal((await (await fetch(`${site.url}/api/relay`)).json()).draft, "draft-ietf-moq-transport-18");
    const missing = await fetch(`${site.url}/no-such-page`);
    assert.equal(missing.status, 404);
    assert.match(await missing.text(), /<html/);
  } finally {
    site.close();
  }
});

test("pages use no inline scripts or styles, so the CSP holds", async () => {
  const site = await serve(0);
  try {
    for (const path of ["/", "/demo/", "/404.html"]) {
      const html = await (await fetch(`${site.url}${path}`)).text();
      assert.doesNotMatch(html, /\sstyle=/, `${path} has an inline style`);
      assert.doesNotMatch(html, /<script(?![^>]*\bsrc=)[^>]*>/, `${path} has an inline script`);
      assert.doesNotMatch(html, /\son[a-z]+=/, `${path} has an inline handler`);
    }
  } finally {
    site.close();
  }
});
