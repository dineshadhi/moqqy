// The Room's WebSocket to its server: hello and welcome, keep-alive pings,
// and reconnecting with backoff when the connection drops.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { Emitter } from "./emitter.js";
import { closeReason } from "./protocol.js";

const OPEN = 1;

/** A ws: or wss: URL from a ws, wss, http or https one (relative ones resolve against the page). */
export function socketUrl(url, base = globalThis.location?.href) {
  const u = new URL(String(url), base);
  if (u.protocol === "http:") u.protocol = "ws:";
  else if (u.protocol === "https:") u.protocol = "wss:";
  if (u.protocol !== "ws:" && u.protocol !== "wss:") throw new TypeError(`Not a WebSocket URL: ${url}`);
  return u.toString();
}

/**
 * Events:
 *   state (state)   "connecting", "connected", "reconnecting" or "disconnected"
 *   welcome (m)     the server's welcome, after every (re)connect
 *   message (m)     any other server message
 *   ended (reason)  the connection is over for good: "left", "not-found",
 *                   "forbidden", "removed", "full", "closed-by-server" or "unreachable"
 */
export class Signaling extends Emitter {
  constructor({
    url,
    hello,
    WebSocket = globalThis.WebSocket,
    maxFailures = 12,
    pingMs = 25_000,
    backoff = (failures) => Math.min(500 * 2 ** failures, 8000),
  }) {
    super();
    this.url = socketUrl(url);
    this.hello = hello;
    this.WebSocket = WebSocket;
    this.maxFailures = maxFailures;
    this.pingMs = pingMs;
    this.backoff = backoff;
    this.ws = null;
    this.state = "idle";
    this.failures = 0;
    this.welcomed = false;
    this.ended = false;
    this.timer = 0;
    this.pinger = 0;
  }

  setState(state) {
    if (this.state === state) return;
    this.state = state;
    this.emit("state", state);
  }

  connect() {
    if (this.ended || this.ws) return;
    this.setState(this.welcomed ? "reconnecting" : "connecting");
    const ws = new this.WebSocket(this.url);
    this.ws = ws;
    ws.onopen = () => {
      if (this.ws !== ws) return;
      ws.send(JSON.stringify(this.hello()));
      clearInterval(this.pinger);
      this.pinger = setInterval(() => ws.readyState === OPEN && ws.send("ping"), this.pingMs);
    };
    ws.onmessage = (e) => {
      if (this.ws !== ws || e.data === "pong") return;
      let m;
      try {
        m = JSON.parse(e.data);
      } catch {
        return;
      }
      if (!m || typeof m !== "object") return;
      if (m.type === "welcome") {
        this.welcomed = true;
        this.failures = 0;
        this.setState("connected");
        this.emit("welcome", m);
      } else this.emit("message", m);
    };
    ws.onerror = () => {};
    ws.onclose = (e) => {
      if (this.ws !== ws) return;
      this.ws = null;
      clearInterval(this.pinger);
      if (this.ended) return;
      const fatal = closeReason(e?.code);
      if (fatal) return this.end(fatal);
      this.failures++;
      if (this.failures > this.maxFailures) return this.end("unreachable");
      this.setState(this.welcomed ? "reconnecting" : "connecting");
      this.timer = setTimeout(() => this.connect(), this.backoff(this.failures));
    };
  }

  /** Sends a message; false if not connected right now. */
  send(message) {
    if (this.ws?.readyState !== OPEN || this.state !== "connected") return false;
    this.ws.send(JSON.stringify(message));
    return true;
  }

  end(reason) {
    if (this.ended) return;
    this.ended = true;
    clearTimeout(this.timer);
    clearInterval(this.pinger);
    const ws = this.ws;
    this.ws = null;
    try {
      ws?.close(1000, "bye");
    } catch {
      // Closed already.
    }
    this.setState("disconnected");
    this.emit("ended", reason);
  }

  /** Closes for good, as a leave. */
  close() {
    this.end("left");
  }
}
