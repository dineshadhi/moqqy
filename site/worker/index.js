// The moqqy.com Worker: serves ./public with security headers, redirects
// www to the bare domain, and answers the demo's small API:
//
//   GET  /api/relay    the relay, a watch URL and whether open publishing is on
//   POST /api/publish  a publish URL and a stream name, after a Turnstile check
//
// Meet, the video call app that used to be at moqqy.com/meet, is now its
// own app at meet.moqqy.com (github.com/dineshadhi/moqqy-meet). Old /meet
// links are sent there.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

/** Where Meet lives now. */
export const MEET_URL = "https://meet.moqqy.com";

const DEFAULT_RELAY = "https://draft-18.cloudflare.mediaoverquic.com";
const TURNSTILE = "https://challenges.cloudflare.com";
const SITEVERIFY = `${TURNSTILE}/turnstile/v0/siteverify`;

/** Limits on a broadcast started from the demo. */
export const OPEN_LIMITS = { maxSeconds: 900, maxHeight: 1080 };

/** Publish URLs handed out per visitor per minute, where no binding limits it. */
const FALLBACK_LIMIT = 3;

const SECURITY_HEADERS = {
  "Content-Security-Policy": [
    "default-src 'self'",
    // Turnstile's script and its challenge frame.
    `script-src 'self' ${TURNSTILE}`,
    `frame-src ${TURNSTILE}`,
    "style-src 'self'",
    "img-src 'self' data:",
    // WebTransport to any relay the visitor chooses.
    "connect-src 'self' https:",
    "media-src 'self' blob: mediastream:",
    "base-uri 'none'",
    "frame-ancestors 'none'",
    "form-action 'self'",
  ].join("; "),
  "Permissions-Policy": "camera=(self), microphone=(self), display-capture=(self), geolocation=()",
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

function json(body, status = 200, extra = {}) {
  return withHeaders(
    new Response(JSON.stringify(body), {
      status,
      headers: { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" },
    }),
    extra,
  );
}

function relayBase(env) {
  return (env.MOQQY_RELAY_BASE || DEFAULT_RELAY).replace(/\/+$/, "");
}

/**
 * A relay token as pasted into a Worker secret, cleaned up: surrounding
 * whitespace and quotes removed, a "Bearer " prefix dropped, and a whole
 * relay URL cut down to the token after its last slash. A stray newline or
 * space would otherwise end up encoded in the URL, and the relay would turn
 * the connection down as unauthorized.
 */
export function relayToken(value) {
  let token = String(value ?? "").trim().replace(/^["']|["']$/g, "").trim();
  token = token.replace(/^bearer\s+/i, "");
  if (/^[a-z][a-z0-9+.-]*:\/\//i.test(token)) token = token.replace(/\/+$/, "").split("/").pop();
  return token;
}

/** Open publishing needs a publish token and both Turnstile keys. */
export function openPublishing(env) {
  return !!(relayToken(env.MOQQY_RELAY_PUB_SUB_TOKEN) && env.TURNSTILE_SITE_KEY && env.TURNSTILE_SECRET_KEY);
}

/** What the demo needs to know about the relay. */
export function relayInfo(env) {
  const base = relayBase(env);
  const token = relayToken(env.MOQQY_RELAY_SUB_TOKEN);
  return {
    relay: base,
    draft: "draft-ietf-moq-transport-18",
    // A subscribe-only URL, only when the site owner chose to share one.
    watchUrl: token ? `${base}/${encodeURIComponent(token)}` : null,
    // Set when visitors can publish. The site key is public by design: the
    // page needs it to show the check.
    open: openPublishing(env) ? { turnstileSiteKey: String(env.TURNSTILE_SITE_KEY).trim(), ...OPEN_LIMITS } : null,
  };
}

const WORDS = [
  "amber", "brisk", "cobalt", "dune", "ember", "fjord", "gale", "harbor", "iris", "juniper", "kelp", "lumen",
  "maple", "nova", "opal", "pine", "quartz", "reef", "sage", "tide", "umber", "vale", "wren", "zephyr",
];

/** A stream name nobody else is likely to have: two words and five digits. */
export function streamName() {
  const n = crypto.getRandomValues(new Uint32Array(3));
  return `${WORDS[n[0] % WORDS.length]}-${WORDS[n[1] % WORDS.length]}-${String(n[2] % 100000).padStart(5, "0")}`;
}

// Used only where the Worker has no PUBLISH_LIMIT binding (local runs).
// Counts are per isolate, so this is a backstop, not the real limit.
const fallbackCounts = new Map();

async function allowed(env, key, now = Date.now()) {
  if (env.PUBLISH_LIMIT) return (await env.PUBLISH_LIMIT.limit({ key })).success;
  const minute = Math.floor(now / 60_000);
  const entry = fallbackCounts.get(key);
  if (!entry || entry.minute !== minute) {
    if (fallbackCounts.size > 10_000) fallbackCounts.clear();
    fallbackCounts.set(key, { minute, count: 1 });
    return true;
  }
  entry.count += 1;
  return entry.count <= FALLBACK_LIMIT;
}

async function verifyTurnstile(env, token, ip, action = "publish") {
  const form = new FormData();
  form.append("secret", String(env.TURNSTILE_SECRET_KEY).trim());
  form.append("response", token);
  if (ip) form.append("remoteip", ip);
  try {
    const r = await fetch(SITEVERIFY, { method: "POST", body: form });
    const outcome = await r.json();
    // Cloudflare's test keys report no action, so only a different one fails.
    return outcome.success === true && (!outcome.action || outcome.action === action);
  } catch {
    return false;
  }
}

async function publish(request, env) {
  if (request.method !== "POST") return json({ error: "method not allowed" }, 405, { Allow: "POST" });
  if (!openPublishing(env)) return json({ error: "Publishing is not set up on this site." }, 404);
  const ip = request.headers.get("CF-Connecting-IP") || "";
  if (!(await allowed(env, `publish:${ip || "unknown"}`))) {
    return json({ error: "Too many broadcasts from here in the last minute. Wait a minute and try again." }, 429, {
      "Retry-After": "60",
    });
  }
  let token = "";
  try {
    token = String((await request.json()).turnstile ?? "");
  } catch {
    // Handled below as a missing token.
  }
  if (!token || token.length > 2048) return json({ error: "The bot check did not run. Reload the page and try again." }, 400);
  if (!(await verifyTurnstile(env, token, ip))) {
    return json({ error: "The bot check failed. Reload the page and try again." }, 403);
  }
  return json({
    url: `${relayBase(env)}/${encodeURIComponent(relayToken(env.MOQQY_RELAY_PUB_SUB_TOKEN))}`,
    name: streamName(),
    ...OPEN_LIMITS,
  });
}

/**
 * Where an old moqqy.com/meet link goes on meet.moqqy.com, or null for any
 * other path. A meeting link /meet/<code> becomes /r/<code>, meet.moqqy.com's
 * address for a call, which tidies the code itself; anything else under
 * /meet goes to meet.moqqy.com's home page.
 */
export function meetRedirect(url) {
  if (url.pathname !== "/meet" && !url.pathname.startsWith("/meet/")) return null;
  const parts = url.pathname.split("/").filter(Boolean);
  const code = parts.length === 2 && /^[A-Za-z0-9-]{1,32}$/.test(parts[1]) ? parts[1] : "";
  return code ? `${MEET_URL}/r/${code}` : `${MEET_URL}/`;
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.hostname.startsWith("www.")) {
      url.hostname = url.hostname.slice(4);
      return Response.redirect(url.toString(), 301);
    }
    if (url.pathname === "/api/relay") {
      if (request.method !== "GET") return json({ error: "method not allowed" }, 405, { Allow: "GET" });
      return json(relayInfo(env));
    }
    if (url.pathname === "/api/publish") return publish(request, env);
    const demo = ["/demo", "/demo/", "/demo/index.html"].includes(url.pathname);
    const meet = demo && env.DEMO_TEST_FIXTURE !== true ? `${MEET_URL}/` : meetRedirect(url);
    // 302, not 301, so browsers don't keep it if the move is ever undone.
    if (meet) return withHeaders(Response.redirect(meet, 302));
    if (url.pathname.startsWith("/api/")) return json({ error: "not found" }, 404);
    const response = await env.ASSETS.fetch(request);
    const extra = url.pathname.startsWith("/js/") ? { "Cache-Control": "public, max-age=300" } : {};
    return withHeaders(response, extra);
  },
};
