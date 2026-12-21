// The local server: the real Worker in front of ./public.

import { test } from "node:test";
import assert from "node:assert/strict";
import { serve } from "../serve.js";

test("serves the site and API and redirects the former demo through the Worker", async () => {
  const site = await serve(0);
  try {
    const home = await fetch(`${site.url}/`);
    assert.equal(home.status, 200);
    const html = await home.text();
    assert.match(html, /href="https:\/\/meet\.moqqy\.com\/"[^>]*>/);
    assert.match(html, /href="https:\/\/deploy\.workers\.cloudflare\.com\/\?url=https:\/\/github\.com\/dineshadhi\/moqqy-meet"/);
    assert.doesNotMatch(html, /href="\/demo\//);
    assert.match(home.headers.get("Content-Security-Policy"), /script-src 'self'/);
    // The demo needs the camera, the microphone and screen capture.
    assert.match(home.headers.get("Permissions-Policy"), /camera=\(self\)/);
    assert.match(home.headers.get("Permissions-Policy"), /microphone=\(self\)/);
    assert.match(home.headers.get("Permissions-Policy"), /display-capture=\(self\)/);
    const demo = await fetch(`${site.url}/demo`, { redirect: "manual" });
    assert.equal(demo.status, 302);
    assert.equal(demo.headers.get("Location"), "https://meet.moqqy.com/");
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
  const site = await serve(0, { DEMO_TEST_FIXTURE: true });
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

test("every element the demo script looks up is on the demo page", async () => {
  const site = await serve(0, { DEMO_TEST_FIXTURE: true });
  try {
    const html = await (await fetch(`${site.url}/demo/`)).text();
    const js = await (await fetch(`${site.url}/demo/demo.js`)).text();
    const ids = new Set([...js.matchAll(/\$\("([\w-]+)"\)/g)].map((m) => m[1]));
    for (const t of ["publish", "watch"]) ids.add(`tab-${t}`).add(`panel-${t}`);
    assert.ok(ids.size > 20);
    for (const id of ids) assert.match(html, new RegExp(`\\sid="${id}"`), `#${id} is missing from /demo/`);
  } finally {
    site.close();
  }
});

test("the demo offers no way to use a relay token of one's own", async () => {
  const site = await serve(0, { DEMO_TEST_FIXTURE: true });
  try {
    const html = await (await fetch(`${site.url}/demo/`)).text();
    const js = await (await fetch(`${site.url}/demo/demo.js`)).text();
    for (const input of html.match(/<input\b[^>]*>/g) ?? []) {
      assert.doesNotMatch(input, /token|relay|type="password"/i, `the demo has a token field: ${input}`);
    }
    assert.doesNotMatch(html, /your own/i);
    // The site picks the broadcast name, so the publish panel has no box for it.
    const publish = html.slice(html.indexOf('id="panel-publish"'), html.indexOf('id="panel-watch"'));
    assert.doesNotMatch(publish, /<input(?![^>]*type="checkbox")(?![^>]*id="pub-link")[^>]*>/, "the publish panel has a text box");
    // Relay URLs come only from /api/relay and /api/publish, never from the
    // address bar or from storage.
    assert.doesNotMatch(js, /location\.hash\.slice|hash\.get\(|localStorage\.getItem|params\.get\("(token|relay)"\)/);
  } finally {
    site.close();
  }
});

test("pages only link to stylesheets, scripts and icons that exist", async () => {
  const site = await serve(0, { DEMO_TEST_FIXTURE: true });
  try {
    for (const path of ["/", "/demo/", "/404.html"]) {
      const html = await (await fetch(`${site.url}${path}`)).text();
      for (const [, ref] of html.matchAll(/(?:src|href)="(\/[^"#]*)"/g)) {
        const r = await fetch(`${site.url}${ref}`);
        assert.equal(r.status, 200, `${path} links to ${ref}, which is missing`);
      }
    }
  } finally {
    site.close();
  }
});

test("the local server passes POST bodies and headers to the Worker", async () => {
  const site = await serve(0);
  try {
    const r = await fetch(`${site.url}/api/publish`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ turnstile: "x" }),
    });
    // No secrets locally, so open publishing is off: the Worker said so.
    assert.equal(r.status, 404);
    assert.match((await r.json()).error, /not set up/);
  } finally {
    site.close();
  }
});
