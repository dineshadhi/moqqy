// Screenshots of moqqy.com, for reviewing a design change without deploying it.
//
// Serves the site locally through the real Worker, opens each page in
// headless Chrome at desktop and phone sizes, in dark and light mode, and
// saves full-page PNGs. It fails if a page throws, logs an error, or scrolls
// sideways on a phone.
//
//   node e2e/screenshots.mjs [output directory, default ./screenshots]
//
// Optional: CHROME (path to the browser).
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { mkdir, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { serve } from "../serve.js";
import { Page, sleep, startChrome, waitFor } from "./chrome.mjs";

const OUT = resolve(process.argv[2] || "screenshots");
const PAGES = [
  ["home", "/"],
  ["demo", "/demo/"],
  ["404", "/no-such-page"],
];
const SIZES = [
  ["desktop", { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false }],
  ["phone", { width: 390, height: 844, deviceScaleFactor: 2, mobile: true }],
];
const SCHEMES = ["dark", "light"];

await mkdir(OUT, { recursive: true });
// The demo only works with the relay tokens the Worker holds, so give it
// stand-ins (and Turnstile's always-pass test keys) to show it as visitors
// see it. Nothing connects to a relay while the screenshots are taken.
const site = await serve(0, {
  DEMO_TEST_FIXTURE: true,
  MOQQY_RELAY_SUB_TOKEN: "screenshot",
  MOQQY_RELAY_PUB_SUB_TOKEN: "screenshot",
  TURNSTILE_SITE_KEY: "1x00000000000000000000AA",
  TURNSTILE_SECRET_KEY: "1x0000000000000000000000000000000AA",
});
const chrome = await startChrome(["--hide-scrollbars"]);
const problems = [];

try {
  for (const [pageName, path] of PAGES) {
    for (const [sizeName, size] of SIZES) {
      for (const scheme of SCHEMES) {
        const label = `${pageName}-${sizeName}-${scheme}`;
        const page = await Page.open(chrome.port, "about:blank");
        try {
          await page.send("Page.enable");
          await page.send("Emulation.setDeviceMetricsOverride", size);
          // Reduced motion shows every section at once, without the
          // scroll-in fade, so a full-page capture sees it all.
          await page.send("Emulation.setEmulatedMedia", {
            features: [
              { name: "prefers-color-scheme", value: scheme },
              { name: "prefers-reduced-motion", value: "reduce" },
            ],
          });
          await page.send("Page.navigate", { url: `${site.url}${path}` });
          await waitFor(`${label} to load`, () => page.eval(() => document.readyState === "complete" && location.href !== "about:blank"));
          await sleep(400);

          const overflow = await page.eval(() => document.documentElement.scrollWidth - innerWidth);
          if (overflow > 1) problems.push(`${label}: the page is ${overflow}px wider than the screen`);
          for (const line of page.logs) {
            if (/^(error|exception)/.test(line)) problems.push(`${label}: ${line}`);
          }

          const shot = await page.send("Page.captureScreenshot", { format: "png", captureBeyondViewport: true });
          await writeFile(join(OUT, `${label}.png`), Buffer.from(shot.data, "base64"));
          console.log(`saved ${label}.png`);
        } finally {
          page.close();
        }
      }
    }
  }
} finally {
  await chrome.stop();
  site.close();
}

if (problems.length) {
  for (const p of problems) console.error(`FAIL: ${p}`);
  process.exit(1);
}
console.log(`PASS: ${PAGES.length * SIZES.length * SCHEMES.length} screenshots in ${OUT}`);
