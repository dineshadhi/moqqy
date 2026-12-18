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
 *                   "forbidden", "removed", "full", "replaced", "closed-by-server"
 *                   or "unreachable"
 *
 * A connection that stops answering pings is treated as dropped, so a
 * network change (Wi-Fi to mobile data, say) is noticed in about two ping
 * times rather than whenever the old connection finally times out. This
 * starts only once the server has answered a ping, so a server that never
 * answers them is not disconnected. check() asks for an answer sooner.
 */
export class Signaling extends Emitter {
  constructor({
    url,
    hello,
    WebSocket = globalThis.WebSocket,
    maxFailures = 12,
    giveUpMs = 10 * 60_000,
    isOnline = () => globalThis.navigator?.onLine !== false,
    pingMs = 25_000,
    welcomeTimeoutMs = 10_000,
    reconnectTimeoutMs = 4_000,
    backoff = (failures) => Math.min(500 * 2 ** failures, 8000),
  }) {
    super();
    this.url = socketUrl(url);
    this.hello = hello;
    this.WebSocket = WebSocket;
    this.maxFailures = maxFailures;
    this.giveUpMs = giveUpMs;
    this.isOnline = isOnline;
    this.failingSince = 0; // when the current run of failed connects began
    this.pingMs = pingMs;
    this.welcomeTimeoutMs = welcomeTimeoutMs;
    this.reconnectTimeoutMs = reconnectTimeoutMs;
    this.welcomeTimer = 0;
    this.backoff = backoff;
    this.ws = null;
    this.state = "idle";
    this.failures = 0;
    this.welcomed = false;
    this.ended = false;
    this.timer = 0;
    this.pinger = 0;
    this.checker = 0;
    this.answers = false; // the server has answered a ping on this connection
    this.lastHeard = 0;
    this.now = Date.now;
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
    // A browser can leave a socket connecting, or open without a welcome,
    // after a network handover. Pongs alone do not complete the room join.
    const timeout = this.welcomed ? this.reconnectTimeoutMs : this.welcomeTimeoutMs;
    this.welcomeTimer = setTimeout(() => this.dead(ws), timeout);
    ws.onopen = () => {
      if (this.ws !== ws) return;
      this.answers = false;
      this.lastHeard = this.now();
      ws.send(JSON.stringify(this.hello()));
      ws.send("ping"); // learns early whether the server answers pings
      clearInterval(this.pinger);
      this.pinger = setInterval(() => this.ping(ws), this.pingMs);
    };
    ws.onmessage = (e) => {
      if (this.ws !== ws) return;
      this.lastHeard = this.now();
      if (e.data === "pong") {
        this.answers = true;
        clearTimeout(this.checker);
        this.checker = 0;
        return;
      }
      let m;
      try {
        m = JSON.parse(e.data);
      } catch {
        return;
      }
      if (!m || typeof m !== "object") return;
      if (m.type === "welcome") {
        clearTimeout(this.welcomeTimer);
        this.welcomed = true;
        this.failures = 0;
        this.failingSince = 0;
        this.setState("connected");
        this.emit("welcome", m);
      } else this.emit("message", m);
    };
    ws.onerror = () => {};
    ws.onclose = (e) => this.dropped(ws, e?.code);
  }

  /** Sends a keep-alive ping, and drops a connection that has stopped answering. */
  ping(ws) {
    if (this.ws !== ws || ws.readyState !== OPEN) return;
    if (this.answers && this.now() - this.lastHeard > this.pingMs * 2) return this.dead(ws);
    try {
      ws.send("ping");
    } catch {
      this.dead(ws);
    }
  }

  /**
   * Checks the connection now, for when the network may have changed: if no
   * answer comes within `timeoutMs`, it reconnects.
   */
  check(timeoutMs = 4000) {
    // Waiting to reconnect (backoff): the network may be back, try now.
    if (!this.ws && this.timer && !this.ended) {
      clearTimeout(this.timer);
      this.timer = 0;
      return this.connect();
    }
    const ws = this.ws;
    if (!ws || ws.readyState !== OPEN || !this.answers || this.checker) return;
    try {
      ws.send("ping");
    } catch {
      return this.dead(ws);
    }
    this.checker = setTimeout(() => {
      this.checker = 0;
      if (this.ws === ws) this.dead(ws);
    }, timeoutMs);
  }

  /** Gives up on a connection that looks open but is not, and reconnects. */
  dead(ws) {
    if (this.ws !== ws) return;
    // Detach first so our own close cannot be mistaken for a server refusal.
    this.dropped(ws, 1006);
    try {
      ws.close(4000, "no answer");
    } catch {
      // Closed already.
    }
  }

  /** A connection closed or was given up on: reconnects, unless the close says not to. */
  dropped(ws, code) {
    if (this.ws !== ws) return;
    this.ws = null;
    clearInterval(this.pinger);
    clearTimeout(this.welcomeTimer);
    clearTimeout(this.checker);
    this.checker = 0;
    if (this.ended) return;
    const fatal = closeReason(code);
    if (fatal) return this.end(fatal);
    this.failures++;
    if (!this.failingSince) this.failingSince = this.now();
    if (this.givesUp()) return this.end("unreachable");
    this.setState(this.welcomed ? "reconnecting" : "connecting");
    this.timer = setTimeout(() => {
      this.timer = 0;
      this.connect();
    }, this.backoff(this.failures));
  }

  /**
   * Whether to stop reconnecting. Joining gives up after maxFailures
   * failed connects in a row. Once in the call, a train tunnel or a lift
   * should not end it: keep trying while the browser is offline, and give
   * up only after giveUpMs of failing while it says it is online.
   */
  givesUp() {
    if (this.failures <= this.maxFailures) return false;
    if (!this.welcomed) return true;
    if (!this.isOnline()) {
      this.failingSince = this.now(); // offline time does not count
      return false;
    }
    return this.now() - this.failingSince >= this.giveUpMs;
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
    clearTimeout(this.welcomeTimer);
    clearTimeout(this.checker);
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
