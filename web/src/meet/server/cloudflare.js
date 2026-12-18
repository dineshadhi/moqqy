// moqqy meet on Cloudflare: one Durable Object per room, and a fetch
// handler for the routes a Room client uses.
//
//   POST {basePath}              make a room (a new meeting code, or { id })
//   GET  {basePath}/<room>       whether the room exists, and who is in it
//   GET  {basePath}/<room>/ws    join: the room's WebSocket
//
// In your Worker:
//
//   import { MeetRoom, createMeetHandler } from "moqqy-web/meet/server/cloudflare.js";
//   export { MeetRoom };
//   const meet = createMeetHandler({ relayUrl: (env) => env.MOQ_RELAY_URL });
//   export default {
//     async fetch(request, env, ctx) {
//       return (await meet(request, env, ctx)) ?? env.ASSETS.fetch(request);
//     },
//   };
//
// with a Durable Object binding named MEET_ROOM (SQLite-backed, so it works
// on the free plan). Media never passes through here: it goes over Media
// over QUIC through the relay whose URL each person is given.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { RoomCore } from "./core.js";
import { CODE_PATTERN, meetingCode } from "../codes.js";
import { CloseCodes, cleanMetadata, cleanName } from "../protocol.js";

const WS_OPEN = 1;

function json(body, status = 200, headers = {}) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store", ...headers },
  });
}

/**
 * Makes a Durable Object class for rooms with these options (see DEFAULTS
 * in core.js), or with options read from the Worker's env by a function
 * `(env) => options`, for settings kept in wrangler vars. Export the class
 * from your Worker under the name your binding's class_name gives.
 */
export function createMeetRoom(options = {}) {
  return class MeetRoom {
    constructor(ctx, env) {
      this.ctx = ctx;
      this.env = env;
      this.core = new RoomCore({
        storage: ctx.storage,
        options: typeof options === "function" ? options(env) : options,
        host: {
          connections: () =>
            ctx.getWebSockets().filter((ws) => ws.readyState === undefined || ws.readyState === WS_OPEN),
          getState: (ws) => ws.deserializeAttachment() ?? null,
          setState: (ws, state) => ws.serializeAttachment(state),
          send: (ws, text) => ws.send(text),
          close: (ws, code, reason) => ws.close(code, reason),
        },
      });
      // Keep-alive pings are answered without waking the object.
      if (typeof WebSocketRequestResponsePair === "function") {
        ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
      }
    }

    async fetch(request) {
      const url = new URL(request.url);
      const room = request.headers.get("X-Meet-Room") ?? "";
      if (url.pathname === "/create" && request.method === "POST") {
        if (!room) return json({ error: "no room id" }, 400);
        return (await this.core.create(room)) ? json({ ok: true }, 201) : json({ error: "exists" }, 409);
      }
      if (url.pathname === "/info") return json(await this.core.info());
      if (url.pathname === "/remove" && request.method === "POST") {
        const { id, reason } = await request.json().catch(() => ({}));
        return json({ removed: this.core.remove(String(id ?? ""), reason ? String(reason).slice(0, 120) : undefined) });
      }
      if (url.pathname === "/ws") {
        if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") return json({ error: "Expected a WebSocket." }, 426);
        if (request.headers.get("X-Meet-Create") === "1" && room) await this.core.create(room);
        if (!(await this.core.exists())) return refuseSocket(CloseCodes.NOT_FOUND, "no such room");
        const [client, server] = Object.values(new WebSocketPair());
        this.ctx.acceptWebSocket(server);
        let identity = null;
        try {
          identity = JSON.parse(request.headers.get("X-Meet-Identity") || "null");
        } catch {
          // No identity.
        }
        await this.core.open(server, { relay: request.headers.get("X-Meet-Relay") || null, identity });
        return new Response(null, { status: 101, webSocket: client });
      }
      return json({ error: "not found" }, 404);
    }

    async webSocketMessage(ws, data) {
      await this.core.message(ws, data);
    }

    async webSocketClose(ws, code) {
      await this.core.closed(ws, code);
      try {
        ws.close(code === 1005 || code === 1006 ? 1000 : code, "bye");
      } catch {
        // Already closed.
      }
    }

    async webSocketError(ws) {
      await this.core.closed(ws);
    }

    async alarm() {
      await this.core.alarm();
    }
  };
}

/** The room Durable Object with the default options. */
export const MeetRoom = createMeetRoom();

/** Answers a WebSocket upgrade by closing it at once with `code`, so the client knows not to retry. */
function refuseSocket(code, reason) {
  const [client, server] = Object.values(new WebSocketPair());
  server.accept();
  server.close(code, reason);
  return new Response(null, { status: 101, webSocket: client });
}

/** An identity from a join check: { name, metadata }, either optional, or null. */
function cleanIdentity(value) {
  if (!value || typeof value !== "object") return null;
  const identity = {};
  if (value.name !== undefined) identity.name = cleanName(value.name);
  if (value.metadata !== undefined) identity.metadata = cleanMetadata(value.metadata);
  return identity;
}

/**
 * The Worker side: returns a function (request, env, ctx) that answers the
 * room routes under `basePath` and returns null for any other path.
 *
 * Options, all optional:
 *   binding          the Durable Object namespace, or a function of env (default env.MEET_ROOM)
 *   basePath         where the routes live (default "/api/meet")
 *   relayUrl         (env, roomId, request) => the MoQ relay URL for this person, or null for chat only
 *                    (default env.MOQ_RELAY_URL)
 *   authorizeCreate  async (request, env) => whether this request may make a room (default: yes)
 *   authorizeJoin    async (request, env, roomId) => false to refuse, true to allow, or
 *                    { name, metadata } to allow with an identity the person cannot change;
 *                    also asked on GET /api/meet/<room>, which gives the relay URL only to someone allowed in
 *   roomIdPattern    which room ids are valid (default: meeting codes)
 *   customIds        whether POST may name its own room id ({ "id": "..." }) (default false)
 *   autoCreate       whether joining a room that does not exist makes it (default false)
 */
export function createMeetHandler(options = {}) {
  const {
    binding = (env) => env.MEET_ROOM,
    basePath = "/api/meet",
    relayUrl = (env) => env.MOQ_RELAY_URL || null,
    authorizeCreate = async () => true,
    authorizeJoin = async () => true,
    roomIdPattern = CODE_PATTERN,
    customIds = false,
    autoCreate = false,
  } = options;
  const base = basePath.replace(/\/+$/, "");
  const rooms = (env) => (typeof binding === "function" ? binding(env) : binding);

  return async function meet(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname !== base && !url.pathname.startsWith(`${base}/`)) return null;
    const ns = rooms(env);
    if (!ns) return json({ error: "Rooms are not set up on this server (no Durable Object binding)." }, 503);
    const stub = (id) => ns.get(ns.idFromName(id));

    if (url.pathname === base || url.pathname === `${base}/`) {
      if (request.method !== "POST") return json({ error: "method not allowed" }, 405, { Allow: "POST" });
      if (!(await authorizeCreate(request.clone(), env, ctx))) return json({ error: "Not allowed to make a room." }, 403);
      let wanted = null;
      if (customIds) {
        const body = await request.json().catch(() => ({}));
        if (body && body.id !== undefined) {
          wanted = String(body.id);
          if (!roomIdPattern.test(wanted)) return json({ error: "That is not a valid room id." }, 400);
        }
      }
      // A clash is unlikely (23^9 codes), but a taken code gets another.
      for (let i = 0; i < (wanted ? 1 : 5); i++) {
        const room = wanted ?? meetingCode();
        const r = await stub(room).fetch("https://room/create", { method: "POST", headers: { "X-Meet-Room": room } });
        if (r.ok) return json({ room }, 201);
      }
      return wanted ? json({ error: "That room already exists." }, 409) : json({ error: "Could not make a room. Try again." }, 500);
    }

    const match = url.pathname.slice(base.length + 1).match(/^([^/]+?)(\/ws)?\/?$/);
    const room = match ? decodeURIComponent(match[1]) : "";
    if (!match || !roomIdPattern.test(room)) return json({ error: "not found" }, 404);

    if (match[2]) {
      if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") return json({ error: "Expected a WebSocket." }, 426);
      const verdict = await authorizeJoin(request, env, room, ctx);
      if (!verdict) return refuseSocket(CloseCodes.FORBIDDEN, "not allowed to join");
      const identity = verdict === true ? null : cleanIdentity(verdict);
      const relay = (await relayUrl(env, room, request)) || "";
      const headers = new Headers({ Upgrade: "websocket", "X-Meet-Room": room, "X-Meet-Relay": relay });
      if (identity) headers.set("X-Meet-Identity", JSON.stringify(identity));
      if (autoCreate) headers.set("X-Meet-Create", "1");
      for (const name of ["Sec-WebSocket-Key", "Sec-WebSocket-Version", "Sec-WebSocket-Extensions", "Sec-WebSocket-Protocol"]) {
        const v = request.headers.get(name);
        if (v) headers.set(name, v);
      }
      return stub(room).fetch(new Request("https://room/ws", { headers }));
    }
    if (request.method !== "GET" && request.method !== "HEAD") return json({ error: "method not allowed" }, 405, { Allow: "GET" });
    const info = await stub(room).fetch("https://room/info");
    const body = await info.json();
    // The relay URL a person would get on joining, so the page can open the
    // relay session before they join (openRelaySession): a real check that
    // the relay can be reached, which the call then uses.
    if (info.ok && body.exists && (await authorizeJoin(request, env, room, ctx))) {
      const relay = await relayUrl(env, room, request);
      if (relay) body.relay = relay;
    }
    return json(body, info.status);
  };
}

/**
 * Checks a Cloudflare Turnstile token, for an authorizeCreate that wants a
 * bot check. `action`, if given, must match the widget's action.
 */
export async function verifyTurnstile(token, secret, { ip = "", action = null, fetch: fetchFn = fetch } = {}) {
  if (!token || !secret) return false;
  const body = new FormData();
  body.append("secret", secret);
  body.append("response", token);
  if (ip) body.append("remoteip", ip);
  try {
    const r = await fetchFn("https://challenges.cloudflare.com/turnstile/v0/siteverify", { method: "POST", body });
    const out = await r.json();
    return !!out.success && (action === null || out.action === action);
  } catch {
    return false;
  }
}
