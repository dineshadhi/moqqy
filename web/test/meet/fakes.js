// Stand-ins for the browser, for tests in Node: WebSockets wired to an
// in-memory room server, a fake MoQ relay, publishers and players that
// pass "frames" through it, and camera and microphone tracks.

import { MemoryServer } from "../../src/meet/server/memory.js";

export const tick = (ms = 0) => new Promise((r) => setTimeout(r, ms));

/** Waits until `fn()` is truthy. */
export async function until(fn, what = "a condition", timeoutMs = 3000) {
  const end = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > end) throw new Error(`timed out waiting for ${what}`);
    await tick(5);
  }
}

/**
 * A server in memory, with a WebSocket class whose sockets connect to its
 * rooms by URL path: /api/meet/<room>/ws.
 */
export function memoryServer({ relay = "https://relay.test/token", options, now } = {}) {
  const server = new MemoryServer({ options, now });
  server.sockets = new Set();
  class TestWebSocket {
    static OPEN = 1;
    constructor(url) {
      this.url = url;
      this.readyState = 0;
      this.sent = [];
      server.sockets.add(this);
      const match = new URL(url).pathname.match(/\/api\/meet\/([^/]+)\/ws$/);
      const room = server.room(match ? match[1] : "");
      this.room = room;
      // The server's end of this socket.
      this.peer = {
        send: (text) => setTimeout(() => this.readyState === 1 && this.onmessage?.({ data: text }), 0),
        close: (code, reason) => this.#closed(code, reason),
      };
      setTimeout(async () => {
        if (this.readyState !== 0) return;
        const ok = await room.open(this.peer, { relay: server.relay, identity: server.identity ?? null });
        if (!ok) return;
        this.readyState = 1;
        this.onopen?.({});
      }, 0);
    }

    send(text) {
      if (this.readyState !== 1) throw new Error("not open");
      this.sent.push(text);
      setTimeout(() => this.room.message(this.peer, text), 0);
    }

    /** The client closes. */
    close(code = 1000, reason = "") {
      if (this.readyState >= 2) return;
      this.readyState = 3;
      setTimeout(() => this.room.closed(this.peer, code), 0);
      setTimeout(() => this.onclose?.({ code, reason }), 0);
    }

    /** The network drops, or the server closes. */
    #closed(code = 1006, reason = "") {
      if (this.readyState >= 2) return;
      this.readyState = 3;
      server.sockets.delete(this);
      setTimeout(() => this.room.closed(this.peer, code), 0);
      setTimeout(() => this.onclose?.({ code, reason }), 0);
    }

    /** Test helper: drop this connection as a network failure would. */
    drop() {
      this.#closed(1006, "");
    }

    /**
     * Test helper: a network change. The client's end is gone, but the
     * server is never told, so its end still looks open.
     */
    vanish() {
      if (this.readyState >= 2) return;
      this.readyState = 3;
      server.sockets.delete(this);
      // What the server sends from now on goes nowhere; when it closes this
      // end, it hears about it as for any close.
      this.peer.send = () => {};
      this.peer.close = (code) => setTimeout(() => this.room.closed(this.peer, code), 0);
      setTimeout(() => this.onclose?.({ code: 1006, reason: "" }), 0);
    }
  }
  server.relay = relay;
  server.WebSocket = TestWebSocket;
  return server;
}

/** A pretend MoQ relay: who publishes what, by "namespace/track". */
export class FakeRelay {
  constructor() {
    this.tracks = new Map(); // "ns/track" -> Set of players
    this.sessions = [];
    this.failConnects = 0;
  }

  connect = async (url, options) => {
    if (this.failConnects > 0) {
      this.failConnects--;
      throw new Error("relay unreachable");
    }
    const session = new FakeSession(this, url, options);
    this.sessions.push(session);
    return session;
  };

  publishing(name) {
    return this.tracks.has(name);
  }
}

export class FakeSession {
  constructor(relay, url, options) {
    this.relay = relay;
    this.url = url;
    this.options = options;
    this.announced = [];
    this.open = true;
    this.closed = new Promise((r) => (this.closeNow = r));
  }

  async publishNamespace(ns) {
    this.announced.push(ns);
    return { done: async () => {} };
  }

  close(code, reason) {
    if (!this.open) return;
    this.open = false;
    this.closeNow(reason);
  }
}

class FakePublisher {
  constructor(session, namespace, options) {
    this.session = session;
    this.namespace = namespace;
    this.options = options;
    this.stats = { frames: 0 };
    this.onerror = null;
    this.name = `${namespace}/${options.track}`;
  }

  async start(mediaTrack) {
    if (mediaTrack.failToEncode) throw new Error("cannot encode");
    this.mediaTrack = mediaTrack;
    const relay = this.session.relay;
    if (!relay.tracks.has(this.name)) relay.tracks.set(this.name, new Set());
    this.started = true;
  }

  async stop() {
    this.stopped = true;
    const relay = this.session.relay;
    const players = relay.tracks.get(this.name);
    relay.tracks.delete(this.name);
    for (const p of players ?? []) p.end();
  }
}

class FakePlayer {
  constructor(target, { playout, cipher = null } = {}) {
    this.target = target;
    this.playout = playout;
    this.cipher = cipher;
    this.stats = { frames: 0 };
    this.state = "running";
    this.gain = { gain: { value: 1 } };
  }

  async play(session, namespace, track) {
    const name = `${namespace}/${track}`;
    const players = session.relay.tracks.get(name);
    if (!players) throw new Error(`no such track ${name}`);
    players.add(this);
    this.name = name;
    this.done = new Promise((r) => (this.end = () => r({ status: 0 })));
    const sub = { done: this.done };
    setTimeout(() => {
      if (session.relay.silent) return; // the sender's network is gone
      this.stats.frames++;
      this.onframe?.(this.stats);
    }, 1);
    return sub;
  }

  resume() {
    this.state = "running";
    return Promise.resolve();
  }

  async stop() {
    this.stopped = true;
  }
}

export class FakeVideoPublisher extends FakePublisher {}
export class FakeAudioPublisher extends FakePublisher {}
export class FakeVideoPlayer extends FakePlayer {}
export class FakeAudioPlayer extends FakePlayer {
  constructor(options) {
    super(null, options);
  }
}
export class FakePlayout {}

/** The `media` option for a Room, on a fake relay. */
export function fakeMedia(relay) {
  return {
    connect: relay.connect,
    VideoPublisher: FakeVideoPublisher,
    AudioPublisher: FakeAudioPublisher,
    VideoPlayer: FakeVideoPlayer,
    AudioPlayer: FakeAudioPlayer,
    Playout: FakePlayout,
    createCanvas: () => ({ tag: "canvas", remove() {} }),
    createVideo: () => ({ tag: "video", remove() {}, play: async () => {} }),
  };
}

/** A camera, microphone or screen track. */
export class FakeTrack {
  constructor(kind, label = kind) {
    this.kind = kind;
    this.label = label;
    this.enabled = true;
    this.readyState = "live";
    this.listeners = new Map();
  }

  addEventListener(type, fn) {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), fn]);
  }

  stop() {
    this.readyState = "ended";
  }

  /** The device went away (unplugged, or the user stopped sharing). */
  end() {
    this.readyState = "ended";
    for (const fn of this.listeners.get("ended") ?? []) fn();
  }
}

/** navigator.mediaDevices, handing out FakeTracks. */
export function fakeDevices({ deny = [] } = {}) {
  const opened = [];
  const stream = (track) => ({ getVideoTracks: () => (track.kind === "video" ? [track] : []), getAudioTracks: () => (track.kind === "audio" ? [track] : []) });
  return {
    opened,
    async getUserMedia(c) {
      const kind = c.video ? "video" : "audio";
      if (deny.includes(kind)) throw Object.assign(new Error("Permission denied"), { name: "NotAllowedError" });
      const t = new FakeTrack(kind, c[kind]?.deviceId?.exact ?? `default ${kind}`);
      opened.push(t);
      return stream(t);
    },
    async getDisplayMedia() {
      const t = new FakeTrack("video", "screen");
      opened.push(t);
      return stream(t);
    },
    async enumerateDevices() {
      return [
        { kind: "videoinput", deviceId: "cam1", label: "Camera" },
        { kind: "audioinput", deviceId: "mic1", label: "Mic" },
        { kind: "audiooutput", deviceId: "spk1", label: "Speaker" },
      ];
    },
  };
}
