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
    this.buf = new Uint8Array(0);
    this.state = "type";
    this.prev = null;
    this.hasProperties = false;
    this.fin = false;
    this.maxObject = maxObject;
  }

  push(bytes) {
    if (bytes.length === 0) return;
    const next = new Uint8Array(this.buf.length + bytes.length);
    next.set(this.buf);
    next.set(bytes, this.buf.length);
    this.buf = next;
  }

  finish() {
    this.fin = true;
  }

  get done() {
    return this.fin && this.buf.length === 0 && this.state !== "type" && this.state !== "failed";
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
      if (this.buf.length === 0) return null;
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
    this.buf = this.buf.slice(n);
  }
}
