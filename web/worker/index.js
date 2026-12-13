// The moqqy.com Worker: serves ./public with security headers, redirects
// www to the bare domain, and answers /api/relay for the demo.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

const DEFAULT_RELAY = "https://draft-18.cloudflare.mediaoverquic.com";

const SECURITY_HEADERS = {
  "Content-Security-Policy": [
    "default-src 'self'",
    "script-src 'self'",
    "style-src 'self'",
    "img-src 'self' data:",
    // WebTransport to any relay the visitor chooses.
    "connect-src 'self' https:",
    "media-src 'self' blob: mediastream:",
    "base-uri 'none'",
    "frame-ancestors 'none'",
    "form-action 'self'",
  ].join("; "),
  "Permissions-Policy": "camera=(self), microphone=(), display-capture=(self), geolocation=()",
  "Referrer-Policy": "no-referrer",
  "Strict-Transport-Security": "max-age=31536000; includeSubDomains",
  "X-Content-Type-Options": "nosniff",
  "Cross-Origin-Opener-Policy": "same-origin",
};

function withHeaders(response, extra = {}) {
  const r = new Response(response.body, response);
  for (const [k, v] of Object.entries({ ...SECURITY_HEADERS, ...extra })) r.headers.set(k, v);
  return r;
}

function json(body, status = 200) {
  return withHeaders(
    new Response(JSON.stringify(body), {
      status,
      headers: { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" },
    }),
  );
}

/** What the demo needs to know about the relay. */
export function relayInfo(env) {
  const base = (env.MOQQY_RELAY_BASE || DEFAULT_RELAY).replace(/\/+$/, "");
  const token = env.MOQQY_RELAY_SUB_TOKEN;
  return {
    relay: base,
    draft: "draft-ietf-moq-transport-18",
    // A subscribe-only URL, only when the site owner chose to share one.
    watchUrl: token ? `${base}/${token}` : null,
  };
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.hostname.startsWith("www.")) {
      url.hostname = url.hostname.slice(4);
      return Response.redirect(url.toString(), 301);
    }
    if (url.pathname === "/api/relay") {
      if (request.method !== "GET") return json({ error: "method not allowed" }, 405);
      return json(relayInfo(env));
    }
    if (url.pathname.startsWith("/api/")) return json({ error: "not found" }, 404);
    const response = await env.ASSETS.fetch(request);
    const extra = url.pathname.startsWith("/js/") ? { "Cache-Control": "public, max-age=300" } : {};
    return withHeaders(response, extra);
  },
};
