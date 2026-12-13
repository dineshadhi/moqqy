// Serves the site locally through the real Worker, with ./public standing in
// for the Cloudflare assets binding. No dependencies: `node serve.js [port]`.
// `npx wrangler dev` does the same with Cloudflare's own runtime.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { createServer } from "node:http";
import { readFile, stat } from "node:fs/promises";
import { extname, join, normalize } from "node:path";
import { fileURLToPath } from "node:url";
import worker from "./worker/index.js";

const ROOT = fileURLToPath(new URL("./public/", import.meta.url));
const TYPES = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".svg": "image/svg+xml",
  ".json": "application/json",
  ".txt": "text/plain; charset=utf-8",
};

async function file(path) {
  try {
    const s = await stat(path);
    if (s.isDirectory()) return file(join(path, "index.html"));
    return { body: await readFile(path), type: TYPES[extname(path)] ?? "application/octet-stream" };
  } catch {
    return null;
  }
}

/** A stand-in for the ASSETS binding, with 404-page handling. */
export const assets = {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    const path = normalize(join(ROOT, decodeURIComponent(pathname)));
    if (!path.startsWith(ROOT)) return new Response("bad path", { status: 400 });
    if (pathname.endsWith("/") === false && (await stat(path).catch(() => null))?.isDirectory()) {
      return new Response(null, { status: 307, headers: { Location: `${pathname}/` } });
    }
    const found = await file(path);
    if (found) return new Response(found.body, { headers: { "Content-Type": found.type } });
    const missing = await file(join(ROOT, "404.html"));
    return new Response(missing?.body ?? "not found", { status: 404, headers: { "Content-Type": TYPES[".html"] } });
  },
};

/** Starts the server; resolves with its base URL. */
export function serve(port = 8787, env = {}) {
  const server = createServer(async (req, res) => {
    try {
      const request = new Request(new URL(req.url, `http://${req.headers.host ?? "localhost"}`), { method: req.method });
      const response = await worker.fetch(request, { ...env, ASSETS: assets });
      res.writeHead(response.status, Object.fromEntries(response.headers));
      res.end(Buffer.from(await response.arrayBuffer()));
    } catch (e) {
      res.writeHead(500);
      res.end(String(e));
    }
  });
  return new Promise((resolve) =>
    server.listen(port, "127.0.0.1", () => resolve({ url: `http://localhost:${server.address().port}`, close: () => server.close() })),
  );
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { url } = await serve(Number(process.argv[2] ?? 8787), { MOQQY_RELAY_BASE: process.env.MOQQY_RELAY_BASE });
  console.log(`moqqy.com running at ${url}`);
}
