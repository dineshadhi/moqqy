// A room server in memory: RoomCore with MemoryStorage and plain objects
// for connections. For tests, local tools and servers that keep rooms in
// one process. Any WebSocket-like object works as a connection.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { RoomCore } from "./core.js";
import { CODE_PATTERN, meetingCode } from "../codes.js";

/**
 * Storage with the Durable Object storage API's shape, in memory.
 * Values are copied in and out, as a real store would.
 */
export class MemoryStorage {
  constructor() {
    this.data = new Map();
    this.alarmAt = null;
  }

  async get(key) {
    return this.data.has(key) ? structuredClone(this.data.get(key)) : undefined;
  }

  async put(key, value) {
    this.data.set(key, structuredClone(value));
  }

  async delete(keys) {
    if (Array.isArray(keys)) {
      let n = 0;
      for (const k of keys) n += this.data.delete(k) ? 1 : 0;
      return n;
    }
    return this.data.delete(keys);
  }

  async list({ prefix = "", reverse = false, limit = Infinity } = {}) {
    const keys = [...this.data.keys()].filter((k) => k.startsWith(prefix)).sort();
    if (reverse) keys.reverse();
    return new Map(keys.slice(0, limit).map((k) => [k, structuredClone(this.data.get(k))]));
  }

  async deleteAll() {
    this.data.clear();
  }

  async setAlarm(at) {
    this.alarmAt = Number(at);
  }

  async deleteAlarm() {
    this.alarmAt = null;
  }

  async getAlarm() {
    return this.alarmAt;
  }
}

/** One room in memory. Connections need send(text) and close(code, reason). */
export class MemoryRoom {
  constructor({ options, now = Date.now } = {}) {
    this.storage = new MemoryStorage();
    this.conns = new Map(); // conn -> state
    this.core = new RoomCore({
      storage: this.storage,
      options,
      now,
      host: {
        connections: () => this.conns.keys(),
        getState: (conn) => this.conns.get(conn) ?? null,
        setState: (conn, state) => this.conns.has(conn) && this.conns.set(conn, state),
        send: (conn, text) => conn.send(text),
        close: (conn, code, reason) => {
          conn.close(code, reason);
          this.closed(conn, code);
        },
      },
    });
  }

  async open(conn, init) {
    this.conns.set(conn, null);
    const ok = await this.core.open(conn, init);
    if (!ok) this.conns.delete(conn);
    return ok;
  }

  message(conn, data) {
    return this.core.message(conn, data);
  }

  /** The connection closed, with its close code if known (see RoomCore.closed). */
  async closed(conn, code) {
    if (!this.conns.has(conn)) return;
    await this.core.closed(conn, code);
    this.conns.delete(conn);
  }

  /** Runs the alarm if it is due at `now`. */
  async tick(now = Date.now()) {
    if (this.storage.alarmAt !== null && this.storage.alarmAt <= now) {
      this.storage.alarmAt = null;
      await this.core.alarm();
    }
  }
}

/** Many rooms in memory, by id. */
export class MemoryServer {
  constructor({ options, now = Date.now, roomIdPattern = CODE_PATTERN } = {}) {
    this.options = options;
    this.now = now;
    this.roomIdPattern = roomIdPattern;
    this.rooms = new Map();
  }

  room(id) {
    let room = this.rooms.get(id);
    if (!room) this.rooms.set(id, (room = new MemoryRoom({ options: this.options, now: this.now })));
    return room;
  }

  /** Makes a room with a new meeting code, or with `id`. Returns its id, or null if `id` is taken. */
  async create(id = null) {
    if (id !== null && !this.roomIdPattern.test(id)) throw new Error(`Not a room id: ${id}`);
    for (let i = 0; i < 5; i++) {
      const roomId = id ?? meetingCode();
      if (await this.room(roomId).core.create(roomId)) return roomId;
      if (id !== null) return null;
    }
    throw new Error("Could not make a room.");
  }
}
