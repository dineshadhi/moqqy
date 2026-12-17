// Copies the browser library (web/src at the repository root) into
// public/js/moqqy/, where the site's pages load it from. Wrangler runs this
// before every `wrangler deploy` and `wrangler dev` (the `build` command in
// wrangler.jsonc), because Cloudflare serves static assets from one folder.
// The copy is ignored by Git; edit the library in web/src, not here.
// `node serve.js` needs no copy: it serves /js/moqqy/ from web/src directly.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { cp, rm } from "node:fs/promises";
import { fileURLToPath } from "node:url";

/** The library's source folder. */
export const LIBRARY = fileURLToPath(new URL("../../web/src/", import.meta.url));
/** Where the site's pages expect it. */
export const TARGET = fileURLToPath(new URL("../public/js/moqqy/", import.meta.url));

export async function copyLibrary() {
  await rm(TARGET, { recursive: true, force: true });
  await cp(LIBRARY, TARGET, { recursive: true });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  await copyLibrary();
  console.log(`Copied ${LIBRARY} to ${TARGET}`);
}
