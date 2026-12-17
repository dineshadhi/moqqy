// moqqy for the browser: MoQ Transport draft-18 data plane.
//
// Subgroup stream headers, the objects on them, and a push/poll decoder
// for incoming data streams, ported from the moqqy crate's `data` module.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { NeedMore, ProtocolError, Reader, Writer, decodeLengthPrefixed, encodeLengthPrefixed } from "./wire.js";

export const FETCH_HEADER = 0x05;
export const DEFAULT_PRIORITY = 128;

export const ObjectStatus = Object.freeze({ NORMAL: 0x0, END_OF_GROUP: 0x3, END_OF_TRACK: 0x4 });

/**
 * A subgroup stream header.
 * `subgroup` is a number, "zero" (the type carries 0) or "first-object"
 * (the subgroup id is the first object id). `priority` null leaves it out.
 */
export function subgroupHeader(trackAlias, group, subgroup = 0, priority = DEFAULT_PRIORITY) {
  return {
    trackAlias,
    group,
    subgroup,
    priority,
    hasProperties: false,
    endOfGroup: false,
    firstObject: false,
  };
}

export function subgroupStreamType(h) {
  let t = 0x10;
  if (h.hasProperties) t |= 0x01;
  if (h.subgroup === "first-object") t |= 0x02;
  else if (h.subgroup !== "zero") t |= 0x04;
  if (h.endOfGroup) t |= 0x08;
  if (h.priority === null || h.priority === undefined) t |= 0x20;
  if (h.firstObject) t |= 0x40;
  return t;
}

export function isSubgroupType(t) {
  return typeof t === "number" && t < 0x80 && (t & 0x10) !== 0 && (t & 0x06) !== 0x06;
}

export function encodeSubgroupHeader(h) {
  const w = new Writer().varint(subgroupStreamType(h)).varint(h.trackAlias).varint(h.group);
  if (h.subgroup !== "zero" && h.subgroup !== "first-object") w.varint(h.subgroup);
  if (h.priority !== null && h.priority !== undefined) w.u8(h.priority);
  return w.finish();
}

function decodeSubgroupAfterType(t, r) {
  const trackAlias = r.varint();
  const group = r.varint();
  let subgroup;
  switch (t & 0x06) {
    case 0x00:
      subgroup = "zero";
      break;
    case 0x02:
      subgroup = "first-object";
      break;
    default:
      subgroup = r.varint();
  }
  const priority = t & 0x20 ? null : r.u8();
  return {
    trackAlias,
    group,
    subgroup,
    priority,
    hasProperties: (t & 0x01) !== 0,
    endOfGroup: (t & 0x08) !== 0,
    firstObject: (t & 0x40) !== 0,
  };
}

/** Writes the objects of one subgroup stream, after its header. */
export class SubgroupEncoder {
  constructor(header) {
    this.hasProperties = header.hasProperties;
    this.prev = null;
  }

  /** The stream's first bytes. */
  static header(h) {
    return encodeSubgroupHeader(h);
  }

  delta(objectId) {
    let d;
    if (this.prev === null) d = objectId;
    else {
      d = objectId - this.prev - 1;
      if (d < 0) throw new RangeError("object ids must increase");
    }
    this.prev = objectId;
    return d;
  }

  props(w, properties) {
    if (this.hasProperties) encodeLengthPrefixed(w, properties);
    else if (properties.length) throw new RangeError("stream header has no properties flag");
  }

  /** The object's header followed by its payload. */
  object(objectId, payload, properties = []) {
    if (payload.length === 0) return this.status(objectId, ObjectStatus.NORMAL, properties);
    const w = new Writer().varint(this.delta(objectId));
    this.props(w, properties);
    w.varint(payload.length).raw(payload);
    return w.finish();
  }

  status(objectId, status, properties = []) {
    const w = new Writer().varint(this.delta(objectId));
    this.props(w, properties);
    w.varint(0).varint(status);
    return w.finish();
  }
}

/**
 * Decodes one incoming data stream. push() bytes, then poll() until it
 * returns null. Events:
 *   { kind: "subgroup", header }
 *   { kind: "fetch", requestId }   (the browser client does not decode fetch records)
 *   { kind: "object", objectId, properties, payload, status }
 * Objects are handed out whole; the browser client caps their size.
 */
export class DataStreamDecoder {
  constructor(maxObject = 16 * 1024 * 1024) {
    // Bytes live in store[start, end); the store grows by doubling and is
    // compacted in place, so pushing chunks of a large object costs linear
    // time rather than a copy of everything so far on every chunk.
    this.store = new Uint8Array(4096);
    this.start = 0;
    this.end = 0;
    // Bytes the current object needs before it can be decoded.
    this.want = 0;
    this.state = "type";
    this.prev = null;
    this.hasProperties = false;
    this.fin = false;
    this.maxObject = maxObject;
  }

  /** The bytes not decoded yet. */
  get buf() {
    return this.store.subarray(this.start, this.end);
  }

  push(bytes) {
    if (bytes.length === 0) return;
    const live = this.end - this.start;
    const need = live + bytes.length;
    if (need > this.store.length) {
      let size = this.store.length * 2;
      while (size < need) size *= 2;
      const next = new Uint8Array(size);
      next.set(this.store.subarray(this.start, this.end));
      this.store = next;
      this.start = 0;
      this.end = live;
    } else if (this.end + bytes.length > this.store.length) {
      this.store.copyWithin(0, this.start, this.end);
      this.start = 0;
      this.end = live;
    }
    this.store.set(bytes, this.end);
    this.end += bytes.length;
  }

  finish() {
    this.fin = true;
  }

  get done() {
    return this.fin && this.end === this.start && this.state !== "type" && this.state !== "failed";
  }

  poll() {
    try {
      const ev = this.step();
      if (ev === null && this.fin && !this.done) {
        throw new ProtocolError("data stream ended mid-object");
      }
      return ev;
    } catch (e) {
      this.state = "failed";
      throw e;
    }
  }

  step() {
    if (this.state === "failed") throw new ProtocolError("data stream already failed");
    // Still short of the object we last tried: no point parsing again.
    if (this.end - this.start < this.want) return null;
    const r = new Reader(this.buf);
    try {
      if (this.state === "type") {
        const t = r.varint();
        if (t === FETCH_HEADER) {
          const requestId = r.varint();
          this.consume(r.pos);
          this.state = "fetch";
          return { kind: "fetch", requestId };
        }
        if (!isSubgroupType(t)) throw new ProtocolError(`unknown stream type 0x${t.toString(16)}`);
        const header = decodeSubgroupAfterType(t, r);
        this.consume(r.pos);
        this.state = "subgroup";
        this.hasProperties = header.hasProperties;
        return { kind: "subgroup", header };
      }
      if (this.state === "fetch") return null;
      if (this.end === this.start) return null;
      const delta = r.varint();
      const objectId = this.prev === null ? delta : this.prev + 1 + delta;
      const properties = this.hasProperties ? decodeLengthPrefixed(r) : [];
      const len = r.int();
      let status = null;
      let payload = new Uint8Array(0);
      if (len === 0) {
        const s = r.int();
        if (![0, 3, 4].includes(s)) throw new ProtocolError("object status");
        status = s;
      } else {
        if (len > this.maxObject) throw new ProtocolError("object too large");
        if (r.bytes.length - r.pos < len) {
          this.want = r.pos + len;
          return null;
        }
        payload = r.raw(len).slice();
      }
      this.consume(r.pos);
      this.prev = objectId;
      return { kind: "object", objectId, properties, payload, status };
    } catch (e) {
      if (e instanceof NeedMore) return null;
      throw e;
    }
  }

  consume(n) {
    this.start += n;
    this.want = 0;
    if (this.start === this.end) this.start = this.end = 0;
  }
}
