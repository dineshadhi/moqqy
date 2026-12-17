// moqqy for the browser: MoQ Transport draft-18 wire format.
//
// A plain-JavaScript port of the moqqy crate's `coding` and `message`
// modules. It encodes and decodes exactly the bytes the Rust crate does,
// which `web/test/vectors.json` checks on both sides.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

/** Thrown by a parser when it needs more bytes than it has. */
export class NeedMore extends Error {
  constructor() {
    super("need more bytes");
    this.name = "NeedMore";
  }
}

/** Thrown when bytes break the protocol. */
export class ProtocolError extends Error {
  constructor(message) {
    super(message);
    this.name = "ProtocolError";
  }
}

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

export const utf8 = (s) => textEncoder.encode(s);
export const fromUtf8 = (b) => textDecoder.decode(b);

// ---------------------------------------------------------------------
// Variable-length integers (draft-18 §1.4.1)
//
// The first byte's leading ones give the length: 0xxxxxxx is one byte,
// 10xxxxxx two, ... 11111110 eight (56 value bits), 11111111 nine (64).
// ---------------------------------------------------------------------

/** Bytes needed to encode `v`. */
export function varintSize(v) {
  const n = BigInt(v);
  if (n < 0n) throw new RangeError("varint must not be negative");
  for (let len = 1; len <= 8; len++) {
    if (n < 1n << BigInt(7 * len)) return len;
  }
  if (n < 1n << 64n) return 9;
  throw new RangeError("varint over 64 bits");
}

/** Turns a decoded value into a number when that loses nothing. */
function toNumber(n) {
  return n <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(n) : n;
}

/** A growable byte buffer with the draft's field encoders. */
export class Writer {
  constructor() {
    this.buf = new Uint8Array(64);
    this.len = 0;
  }

  reserve(n) {
    if (this.len + n <= this.buf.length) return;
    let size = this.buf.length * 2;
    while (size < this.len + n) size *= 2;
    const next = new Uint8Array(size);
    next.set(this.buf.subarray(0, this.len));
    this.buf = next;
  }

  u8(v) {
    if (!Number.isInteger(v) || v < 0 || v > 255) throw new RangeError("u8 out of range");
    this.reserve(1);
    this.buf[this.len++] = v;
    return this;
  }

  u16(v) {
    if (!Number.isInteger(v) || v < 0 || v > 0xffff) throw new RangeError("u16 out of range");
    this.reserve(2);
    this.buf[this.len++] = v >> 8;
    this.buf[this.len++] = v & 0xff;
    return this;
  }

  varint(v) {
    const n = BigInt(v);
    const len = varintSize(n);
    this.reserve(len);
    if (len === 9) {
      this.buf[this.len++] = 0xff;
      for (let i = 7; i >= 0; i--) this.buf[this.len++] = Number((n >> BigInt(8 * i)) & 0xffn);
      return this;
    }
    const prefix = (0xff << (9 - len)) & 0xff;
    const top = len === 8 ? 0 : Number(n >> BigInt(8 * (len - 1)));
    this.buf[this.len++] = prefix | top;
    for (let i = len - 2; i >= 0; i--) this.buf[this.len++] = Number((n >> BigInt(8 * i)) & 0xffn);
    return this;
  }

  raw(bytes) {
    this.reserve(bytes.length);
    this.buf.set(bytes, this.len);
    this.len += bytes.length;
    return this;
  }

  /** A length-prefixed byte string. */
  bytes(bytes, max = Infinity) {
    if (bytes.length > max) throw new RangeError("byte string too long");
    return this.varint(bytes.length).raw(bytes);
  }

  finish() {
    return this.buf.slice(0, this.len);
  }
}

/** Reads fields from a byte array. Throws NeedMore past the end. */
export class Reader {
  constructor(bytes, offset = 0) {
    this.bytes = bytes;
    this.pos = offset;
  }

  get remaining() {
    return this.bytes.length - this.pos;
  }

  need(n) {
    if (this.remaining < n) throw new NeedMore();
  }

  u8() {
    this.need(1);
    return this.bytes[this.pos++];
  }

  u16() {
    this.need(2);
    const v = (this.bytes[this.pos] << 8) | this.bytes[this.pos + 1];
    this.pos += 2;
    return v;
  }

  varint() {
    this.need(1);
    const first = this.bytes[this.pos];
    let ones = 0;
    while (ones < 8 && first & (0x80 >> ones)) ones++;
    const len = ones >= 8 ? 9 : ones + 1;
    this.need(len);
    this.pos++;
    let v = len >= 8 ? 0n : BigInt(first & (0xff >> len));
    for (let i = 1; i < len; i++) v = (v << 8n) | BigInt(this.bytes[this.pos++]);
    return toNumber(v);
  }

  /** A varint that must fit in a JavaScript number. */
  int() {
    const v = this.varint();
    if (typeof v !== "number") throw new ProtocolError("value too large");
    return v;
  }

  raw(n) {
    this.need(n);
    const out = this.bytes.subarray(this.pos, this.pos + n);
    this.pos += n;
    return out;
  }

  bytesField(max = Infinity) {
    const len = this.int();
    if (len > max) throw new ProtocolError("byte string too long");
    return this.raw(len);
  }
}

// ---------------------------------------------------------------------
// Key-value pairs (draft-18 §1.4.2)
//
// Kept as an array of [key, value] where value is a number (even keys) or
// a Uint8Array (odd keys). Keys are encoded sorted, as deltas from the
// previous key.
// ---------------------------------------------------------------------

export const MAX_KVP_BYTES = 0xffff;
export const MAX_FULL_TRACK_NAME = 4096;
export const MAX_NAMESPACE_FIELDS = 32;
export const MAX_REASON = 1024;
export const MAX_GOAWAY_URI = 8192;

/** Message parameter keys (§9.2). */
export const Param = Object.freeze({
  DELIVERY_TIMEOUT: 0x02,
  AUTHORIZATION_TOKEN: 0x03,
  RENDEZVOUS_TIMEOUT: 0x04,
  EXPIRES: 0x08,
  LARGEST_OBJECT: 0x09,
  FORWARD: 0x10,
  SUBSCRIBER_PRIORITY: 0x20,
  SUBSCRIPTION_FILTER: 0x21,
  GROUP_ORDER: 0x22,
  NEW_GROUP_REQUEST: 0x32,
});

/** SETUP option keys (§9.3.1). */
export const SetupOption = Object.freeze({
  PATH: 0x01,
  AUTHORIZATION_TOKEN: 0x03,
  MAX_AUTH_TOKEN_CACHE_SIZE: 0x04,
  AUTHORITY: 0x05,
  MOQT_IMPLEMENTATION: 0x07,
});

const BYTE_PARAMS = new Set([Param.FORWARD, Param.SUBSCRIBER_PRIORITY, Param.GROUP_ORDER]);

/** "varint", "bytes", "byte" or "location" for a key in a kind of list. */
function shape(kind, key) {
  if (kind === "params") {
    if (BYTE_PARAMS.has(key)) return "byte";
    if (key === Param.LARGEST_OBJECT) return "location";
  }
  return key % 2 === 0 ? "varint" : "bytes";
}

function sortedPairs(kvps) {
  return [...kvps].sort((a, b) => a[0] - b[0]);
}

/** Encodes pairs with no count or length in front. */
export function encodePairs(w, kvps, kind = "generic") {
  let prev = 0;
  for (const [key, value] of sortedPairs(kvps)) {
    w.varint(key - prev);
    prev = key;
    switch (shape(kind, key)) {
      case "varint":
        if (typeof value !== "number" && typeof value !== "bigint") throw new TypeError(`key ${key} takes a number`);
        w.varint(value);
        break;
      case "byte":
        w.u8(value);
        break;
      case "location":
        w.varint(value.group).varint(value.object);
        break;
      default:
        if (!(value instanceof Uint8Array)) throw new TypeError(`key ${key} takes bytes`);
        w.bytes(value, MAX_KVP_BYTES);
    }
  }
}

function decodePair(r, prev, kind) {
  const key = prev + r.int();
  let value;
  switch (shape(kind, key)) {
    case "varint":
      value = r.varint();
      break;
    case "byte":
      value = r.u8();
      break;
    case "location":
      value = { group: r.varint(), object: r.varint() };
      break;
    default:
      value = r.bytesField(MAX_KVP_BYTES).slice();
  }
  return [key, value];
}

/** Decodes pairs until the reader is empty. */
export function decodePairs(r, kind = "generic") {
  const out = [];
  let prev = 0;
  while (r.remaining > 0) {
    try {
      const pair = decodePair(r, prev, kind);
      prev = pair[0];
      out.push(pair);
    } catch (e) {
      if (e instanceof NeedMore) throw new ProtocolError("truncated key-value pair");
      throw e;
    }
  }
  return out;
}

/** Message parameters: a count, then the pairs. */
export function encodeParams(w, params = []) {
  w.varint(params.length);
  encodePairs(w, params, "params");
}

export function decodeParams(r) {
  const count = r.int();
  const out = [];
  let prev = 0;
  for (let i = 0; i < count; i++) {
    const pair = decodePair(r, prev, "params");
    prev = pair[0];
    out.push(pair);
  }
  return out;
}

/** Properties with a byte length in front, as objects carry them. */
export function encodeLengthPrefixed(w, kvps) {
  const inner = new Writer();
  encodePairs(inner, kvps);
  w.bytes(inner.finish());
}

export function decodeLengthPrefixed(r) {
  const len = r.int();
  if (len > MAX_KVP_BYTES) throw new ProtocolError("properties too long");
  return decodePairs(new Reader(r.raw(len)));
}

/** The first value for `key`, or undefined. */
export function getKvp(kvps, key) {
  const found = kvps.find(([k]) => k === key);
  return found ? found[1] : undefined;
}

// ---------------------------------------------------------------------
// Names, reasons, locations, filters
// ---------------------------------------------------------------------

/** "a/b/c" -> [bytes("a"), bytes("b"), bytes("c")]. */
export function namespaceFromPath(path) {
  return path.split("/").filter((s) => s.length > 0).map(utf8);
}

export function namespaceToPath(ns) {
  return ns.map(fromUtf8).join("/");
}

function nsBytes(ns) {
  return ns.reduce((n, f) => n + f.length, 0);
}

export function encodeNamespace(w, ns) {
  if (ns.length > MAX_NAMESPACE_FIELDS) throw new RangeError("too many namespace fields");
  if (nsBytes(ns) > MAX_FULL_TRACK_NAME) throw new RangeError("namespace too long");
  w.varint(ns.length);
  for (const f of ns) w.bytes(f, MAX_FULL_TRACK_NAME);
}

export function decodeNamespace(r, min = 1) {
  const n = r.int();
  if (n < min || n > MAX_NAMESPACE_FIELDS) throw new ProtocolError("namespace field count");
  const ns = [];
  for (let i = 0; i < n; i++) ns.push(r.bytesField(MAX_FULL_TRACK_NAME).slice());
  if (nsBytes(ns) > MAX_FULL_TRACK_NAME) throw new ProtocolError("namespace too long");
  return ns;
}

function checkFullName(ns, name) {
  if (nsBytes(ns) + name.length > MAX_FULL_TRACK_NAME) throw new ProtocolError("full track name too long");
}

function encodeReason(w, reason) {
  let b = utf8(reason);
  if (b.length > MAX_REASON) b = b.subarray(0, MAX_REASON);
  w.bytes(b);
}

function decodeReason(r) {
  return fromUtf8(r.bytesField(MAX_REASON));
}

export const FilterType = Object.freeze({
  NEXT_GROUP_START: 1,
  LARGEST_OBJECT: 2,
  ABSOLUTE_START: 3,
  ABSOLUTE_RANGE: 4,
});

/**
 * The SUBSCRIPTION_FILTER parameter value.
 * `filter` is { type: "next-group" | "largest-object" | "absolute-start" |
 * "absolute-range", start?, endGroup? }.
 */
export function encodeFilter(filter) {
  const w = new Writer();
  switch (filter.type) {
    case "next-group":
      w.varint(FilterType.NEXT_GROUP_START);
      break;
    case "largest-object":
      w.varint(FilterType.LARGEST_OBJECT);
      break;
    case "absolute-start":
      w.varint(FilterType.ABSOLUTE_START).varint(filter.start.group).varint(filter.start.object);
      break;
    case "absolute-range":
      w.varint(FilterType.ABSOLUTE_RANGE)
        .varint(filter.start.group)
        .varint(filter.start.object)
        .varint(filter.endGroup);
      break;
    default:
      throw new TypeError(`unknown filter ${filter.type}`);
  }
  return w.finish();
}

export function decodeFilter(bytes) {
  const r = new Reader(bytes);
  let f;
  switch (r.int()) {
    case 1:
      f = { type: "next-group" };
      break;
    case 2:
      f = { type: "largest-object" };
      break;
    case 3:
      f = { type: "absolute-start", start: { group: r.varint(), object: r.varint() } };
      break;
    case 4:
      f = { type: "absolute-range", start: { group: r.varint(), object: r.varint() }, endGroup: r.varint() };
      if (f.endGroup < f.start.group) throw new ProtocolError("filter end before start");
      break;
    default:
      throw new ProtocolError("filter type");
  }
  if (r.remaining) throw new ProtocolError("trailing bytes in filter");
  return f;
}

// ---------------------------------------------------------------------
// Control messages (draft-18 §9)
//
// Framed as Type (varint) | Length (u16) | Payload. A message is a plain
// object { type: "SUBSCRIBE", requestId, namespace, name, params, ... }.
// ---------------------------------------------------------------------

export const SETUP_TYPE = 0x2f00;

export const MessageType = Object.freeze({
  REQUEST_UPDATE: 0x02,
  SUBSCRIBE: 0x03,
  SUBSCRIBE_OK: 0x04,
  REQUEST_ERROR: 0x05,
  PUBLISH_NAMESPACE: 0x06,
  REQUEST_OK: 0x07,
  NAMESPACE: 0x08,
  // Not in draft-18 (requests are cancelled by resetting their stream);
  // still parsed because moqqy 0.2 and older sent them.
  PUBLISH_NAMESPACE_DONE: 0x09,
  UNSUBSCRIBE: 0x0a,
  PUBLISH_DONE: 0x0b,
  TRACK_STATUS: 0x0d,
  NAMESPACE_DONE: 0x0e,
  PUBLISH_BLOCKED: 0x0f,
  GOAWAY: 0x10,
  FETCH: 0x16,
  FETCH_OK: 0x18,
  PUBLISH: 0x1d,
  PUBLISH_OK: 0x1e,
  SUBSCRIBE_NAMESPACE: 0x50,
  SUBSCRIBE_TRACKS: 0x51,
});

const TYPE_NAMES = new Map(Object.entries(MessageType).map(([k, v]) => [v, k]));

/** REQUEST_ERROR codes (§13.1.2). */
export const RequestErrorCode = Object.freeze({
  INTERNAL_ERROR: 0x0,
  UNAUTHORIZED: 0x1,
  TIMEOUT: 0x2,
  NOT_SUPPORTED: 0x3,
  MALFORMED_AUTH_TOKEN: 0x4,
  EXPIRED_AUTH_TOKEN: 0x5,
  GOING_AWAY: 0x6,
  EXCESSIVE_LOAD: 0x9,
  DOES_NOT_EXIST: 0x10,
  INVALID_RANGE: 0x11,
  MALFORMED_TRACK: 0x12,
  DUPLICATE_SUBSCRIPTION: 0x19,
  UNINTERESTED: 0x20,
});

/** PUBLISH_DONE status codes (§13.1.3). */
export const PublishDoneCode = Object.freeze({
  INTERNAL_ERROR: 0x0,
  UNAUTHORIZED: 0x1,
  TRACK_ENDED: 0x2,
  SUBSCRIPTION_ENDED: 0x3,
  GOING_AWAY: 0x4,
  TOO_FAR_BEHIND: 0x5,
  EXPIRED: 0x6,
});

function writeFrame(type, payload) {
  if (payload.length > 0xffff) throw new RangeError("control message over 64 KiB");
  return new Writer().varint(type).u16(payload.length).raw(payload).finish();
}

/** Reads Type | Length; null until the whole frame is there. */
function splitFrame(bytes) {
  const r = new Reader(bytes);
  try {
    const type = r.varint();
    const len = r.u16();
    const payload = r.raw(len);
    return { type, payload, used: r.pos };
  } catch (e) {
    if (e instanceof NeedMore) return null;
    throw e;
  }
}

/** SETUP. `options` is a key-value list (PATH, AUTHORITY, ...). */
export function encodeSetup(options = []) {
  const w = new Writer();
  encodePairs(w, options);
  return writeFrame(SETUP_TYPE, w.finish());
}

/** Parses SETUP from the front of `bytes`: { options, used } or null. */
export function parseSetup(bytes) {
  const f = splitFrame(bytes);
  if (!f) return null;
  if (f.type !== SETUP_TYPE) throw new ProtocolError(`expected SETUP, got type 0x${f.type.toString(16)}`);
  return { options: decodePairs(new Reader(f.payload)), used: f.used };
}

/** Encodes a control message object to a frame. */
export function encodeMessage(m) {
  const T = MessageType;
  const type = T[m.type];
  if (type === undefined) throw new TypeError(`unknown message ${m.type}`);
  const w = new Writer();
  switch (type) {
    case T.SUBSCRIBE:
    case T.TRACK_STATUS:
      w.varint(m.requestId);
      encodeNamespace(w, m.namespace);
      w.bytes(m.name, MAX_FULL_TRACK_NAME);
      encodeParams(w, m.params);
      break;
    case T.SUBSCRIBE_OK:
      w.varint(m.trackAlias);
      encodeParams(w, m.params);
      encodePairs(w, m.trackProperties ?? []);
      break;
    case T.REQUEST_OK:
      encodeParams(w, m.params);
      encodePairs(w, m.trackProperties ?? []);
      break;
    case T.REQUEST_ERROR:
      w.varint(m.code).varint(m.retryInterval ?? 0);
      encodeReason(w, m.reason ?? "");
      break;
    case T.PUBLISH_DONE:
      w.varint(m.status).varint(m.streamCount ?? 0);
      encodeReason(w, m.reason ?? "");
      break;
    case T.UNSUBSCRIBE:
    case T.PUBLISH_NAMESPACE_DONE:
      break;
    case T.PUBLISH_NAMESPACE:
    case T.SUBSCRIBE_NAMESPACE:
    case T.SUBSCRIBE_TRACKS:
      w.varint(m.requestId);
      encodeNamespace(w, m.namespace);
      encodeParams(w, m.params);
      break;
    case T.PUBLISH:
      w.varint(m.requestId);
      encodeNamespace(w, m.namespace);
      w.bytes(m.name, MAX_FULL_TRACK_NAME);
      w.varint(m.trackAlias);
      encodeParams(w, m.params);
      encodePairs(w, m.trackProperties ?? []);
      break;
    case T.PUBLISH_OK:
      encodeParams(w, m.params);
      break;
    case T.NAMESPACE:
    case T.NAMESPACE_DONE:
      encodeNamespace(w, m.namespace);
      break;
    case T.PUBLISH_BLOCKED:
      encodeNamespace(w, m.namespace);
      w.bytes(m.name, MAX_FULL_TRACK_NAME);
      break;
    case T.REQUEST_UPDATE:
      w.varint(m.requestId);
      encodeParams(w, m.params);
      break;
    case T.GOAWAY:
      w.bytes(m.uri ?? new Uint8Array(), MAX_GOAWAY_URI);
      break;
    default:
      throw new TypeError(`${m.type} is not supported by the browser client`);
  }
  return writeFrame(type, w.finish());
}

/** Parses one control message: { message, used } or null if incomplete. */
export function parseMessage(bytes) {
  const f = splitFrame(bytes);
  if (!f) return null;
  const r = new Reader(f.payload);
  const T = MessageType;
  const name = TYPE_NAMES.get(f.type);
  if (!name) throw new ProtocolError(`unknown message type 0x${f.type.toString(16)}`);
  const m = { type: name };
  try {
    switch (f.type) {
      case T.SUBSCRIBE:
      case T.TRACK_STATUS:
        m.requestId = r.int();
        m.namespace = decodeNamespace(r);
        m.name = r.bytesField(MAX_FULL_TRACK_NAME).slice();
        m.params = decodeParams(r);
        checkFullName(m.namespace, m.name);
        break;
      case T.SUBSCRIBE_OK:
        m.trackAlias = r.varint();
        m.params = decodeParams(r);
        m.trackProperties = decodePairs(r);
        break;
      case T.REQUEST_OK:
        m.params = decodeParams(r);
        m.trackProperties = decodePairs(r);
        break;
      case T.REQUEST_ERROR:
        m.code = r.varint();
        m.retryInterval = r.varint();
        m.reason = decodeReason(r);
        break;
      case T.PUBLISH_DONE:
        m.status = r.varint();
        m.streamCount = r.varint();
        m.reason = decodeReason(r);
        break;
      case T.UNSUBSCRIBE:
      case T.PUBLISH_NAMESPACE_DONE:
        break;
      case T.PUBLISH_NAMESPACE:
        m.requestId = r.int();
        m.namespace = decodeNamespace(r);
        m.params = decodeParams(r);
        break;
      case T.SUBSCRIBE_NAMESPACE:
      case T.SUBSCRIBE_TRACKS:
        m.requestId = r.int();
        m.namespace = decodeNamespace(r, 0);
        m.params = decodeParams(r);
        break;
      case T.PUBLISH:
        m.requestId = r.int();
        m.namespace = decodeNamespace(r);
        m.name = r.bytesField(MAX_FULL_TRACK_NAME).slice();
        m.trackAlias = r.varint();
        m.params = decodeParams(r);
        m.trackProperties = decodePairs(r);
        checkFullName(m.namespace, m.name);
        break;
      case T.PUBLISH_OK:
        m.params = decodeParams(r);
        break;
      case T.NAMESPACE:
      case T.NAMESPACE_DONE:
        m.namespace = decodeNamespace(r, 0);
        break;
      case T.PUBLISH_BLOCKED:
        m.namespace = decodeNamespace(r, 0);
        m.name = r.bytesField(MAX_FULL_TRACK_NAME).slice();
        break;
      case T.REQUEST_UPDATE:
        m.requestId = r.int();
        m.params = decodeParams(r);
        break;
      case T.GOAWAY:
        m.uri = r.bytesField(MAX_GOAWAY_URI).slice();
        break;
      default:
        // FETCH and FETCH_OK: known, not decoded by the browser client.
        m.unsupported = true;
        return { message: m, used: f.used };
    }
  } catch (e) {
    if (e instanceof NeedMore) throw new ProtocolError("message payload too short");
    throw e;
  }
  if (r.remaining) throw new ProtocolError("trailing bytes in message");
  return { message: m, used: f.used };
}
