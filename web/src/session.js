// moqqy for the browser: a MoQ Transport draft-18 session over WebTransport.
//
// The same protocol as the moqqy crate's `session` module, driven by the
// browser's WebTransport API instead of a sans-io endpoint. SETUP goes on
// each side's unidirectional control stream, every request gets its own
// bidirectional stream, and objects travel on subgroup streams.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import {
  MessageType,
  Param,
  ProtocolError,
  PublishDoneCode,
  Reader,
  RequestErrorCode,
  SETUP_TYPE,
  SetupOption,
  encodeFilter,
  encodeMessage,
  encodeSetup,
  fromUtf8,
  getKvp,
  namespaceFromPath,
  namespaceToPath,
  parseMessage,
  parseSetup,
  utf8,
  NeedMore,
} from "./wire.js";
import { DataStreamDecoder, DEFAULT_PRIORITY, ObjectStatus, SubgroupEncoder, encodeSubgroupHeader, subgroupHeader } from "./data.js";
import { objectAad } from "./cipher.js";

import { withDeadline, connectionTimeout } from "./deadline.js";
import { StreamReader } from "./stream-reader.js";

/** The WebTransport subprotocol for this draft. */
export const MOQT_PROTOCOL = "moqt-18";

/** Session close codes (§13.1.1). */
export const CloseCode = Object.freeze({
  NO_ERROR: 0x0,
  INTERNAL_ERROR: 0x1,
  UNAUTHORIZED: 0x2,
  PROTOCOL_VIOLATION: 0x3,
  INVALID_REQUEST_ID: 0x4,
  DUPLICATE_TRACK_ALIAS: 0x5,
  GOAWAY_TIMEOUT: 0x10,
});

/** A refused request or a closed session. */
export class MoqError extends Error {
  constructor(code, reason) {
    super(reason ? `${reason} (0x${code.toString(16)})` : `error 0x${code.toString(16)}`);
    this.name = "MoqError";
    this.code = code;
    this.reason = reason;
  }
}

/** A namespace given as "a/b", ["a", "b"] or [Uint8Array, ...]. */
const asNamespace = (ns) =>
  typeof ns === "string" ? namespaceFromPath(ns) : ns.map((f) => (typeof f === "string" ? utf8(f) : f));
const asName = (n) => (typeof n === "string" ? utf8(n) : n);
const trackKey = (ns, name) => `${namespaceToPath(ns)}\u0000${fromUtf8(name)}`;

/** Stream reset code for a cancelled request (draft-18 §3.3.3). */
const CANCELLED = 0x1;

/**
 * Cancels a request (draft-18 §3.3.2): resets our side of its stream and
 * asks the peer to stop sending, both with CANCELLED. Draft-18 has no
 * UNSUBSCRIBE or PUBLISH_NAMESPACE_DONE message; this is how a
 * subscription or an announcement ends.
 */
function cancelRequest(reader, writer) {
  const reason =
    typeof WebTransportError === "function"
      ? new WebTransportError({ message: "cancelled", streamErrorCode: CANCELLED })
      : new Error("cancelled");
  writer?.abort(reason).catch(() => {});
  reader?.cancel(reason);
}

/** A queue that is also an async iterator, closed with end(). */
class Queue {
  constructor() {
    this.items = [];
    this.waiters = [];
    this.closed = false;
  }

  push(item) {
    const w = this.waiters.shift();
    if (w) w({ value: item, done: false });
    else this.items.push(item);
  }

  end() {
    this.closed = true;
    for (const w of this.waiters.splice(0)) w({ value: undefined, done: true });
  }

  next() {
    if (this.items.length) return Promise.resolve({ value: this.items.shift(), done: false });
    if (this.closed) return Promise.resolve({ value: undefined, done: true });
    return new Promise((resolve) => this.waiters.push(resolve));
  }

  [Symbol.asyncIterator]() {
    return this;
  }
}

/**
 * A MoQ Transport session.
 *
 *   const session = await MoqSession.connect("https://relay.example/token");
 *   const track = session.publishTrack("demo/cam", "video");
 *   await session.publishNamespace("demo/cam");
 *   const group = track.appendGroup();
 *   group.write(bytes);
 *
 *   const sub = await other.subscribe("demo/cam", "video");
 *   for await (const object of sub) { ... }
 */
export class MoqSession {
  /**
   * Opens a WebTransport session to `url` and exchanges SETUP.
   * Options: implementation (sent as MOQT_IMPLEMENTATION), WebTransport
   * (a constructor, for tests), webTransportOptions, signal (AbortSignal),
   * timeoutMs (deadline for readiness and SETUP, default 15000).
   */
  static async connect(url, options = {}) {
    const timeoutMs = connectionTimeout(options.timeoutMs);
    const WT = options.WebTransport ?? globalThis.WebTransport;
    if (!WT) throw new Error("This browser has no WebTransport.");
    options.signal?.throwIfAborted();
    const wt = new WT(url, { protocols: [MOQT_PROTOCOL], ...(options.webTransportOptions ?? {}) });
    // closed may reject before ready, before the session installs its handler.
    wt.closed.catch(() => {});
    let session, cancelled = false;
    const close = () => {
      cancelled = true;
      if (session) session.close(0, "connection cancelled");
      else { try { wt.close({ closeCode: 0, reason: "connection cancelled" }); } catch { /* Already closed. */ } }
    };
    try {
      return await withDeadline(async () => {
        await wt.ready;
        if (cancelled) throw new DOMException("Connection cancelled", "AbortError");
        if (wt.protocol && wt.protocol !== MOQT_PROTOCOL) {
          wt.close({ closeCode: CloseCode.PROTOCOL_VIOLATION, reason: "wrong subprotocol" });
          throw new Error(`relay chose subprotocol ${wt.protocol}`);
        }
        session = new MoqSession(wt, { role: "client", ...options });
        await session.start();
        if (cancelled) throw new DOMException("Connection cancelled", "AbortError");
        return session;
      }, { signal: options.signal, timeoutMs, onCancel: close });
    } catch (error) {
      close();
      throw error;
    }
  }

  /** Wraps an open WebTransport. Call start() next. */
  constructor(wt, { role = "client", implementation = "moqqy-web/0.1" } = {}) {
    this.wt = wt;
    this.role = role;
    this.implementation = implementation;
    this.nextRequestId = role === "client" ? 0 : 1;
    this.nextAlias = 1;
    this.peerOptions = null;
    this.tracks = new Map(); // trackKey -> TrackPublisher
    this.subscriptions = new Map(); // requestId -> Subscription
    this.byAlias = new Map(); // alias -> Subscription
    this.aliasStreams = new Map(); // alias -> { seen, open } data streams received
    /** How long an ended subscription waits for its last data streams, in ms. */
    this.doneTimeout = 2000;
    this.held = []; // objects that overtook SUBSCRIBE_OK
    this.pendingSubscribes = 0;
    this.onannounce = null; // (namespace) => boolean, server role
    this.ongoaway = null;
    this.closedReason = null;
    this.peerSetup = new Promise((resolve, reject) => {
      this.resolveSetup = resolve;
      this.rejectSetup = reject;
    });
    this.peerSetup.catch(() => {}); // Closing during a blocked SETUP write may reject before start() awaits it.
    this.closed = new Promise((resolve) => (this.resolveClosed = resolve));
    wt.closed.then(
      (info) => this.shutdown(info?.reason ? `closed: ${info.reason}` : "closed"),
      (e) => this.shutdown(`connection lost: ${e?.message ?? e}`),
    );
  }

  /** Sends our SETUP and waits for the peer's. */
  async start() {
    this.acceptUni();
    this.acceptBidi();
    if (this.role === "client") {
      await this.sendSetup();
      this.peerOptions = await this.peerSetup;
    } else {
      this.peerOptions = await this.peerSetup;
      await this.sendSetup();
    }
    return this;
  }

  async sendSetup() {
    const options = [[SetupOption.MOQT_IMPLEMENTATION, utf8(this.implementation)]];
    const stream = await this.wt.createUnidirectionalStream();
    this.control = stream.getWriter();
    await this.control.write(encodeSetup(options));
  }

  newRequestId() {
    const id = this.nextRequestId;
    this.nextRequestId += 2;
    return id;
  }

  // ------------------------------------------------------------------
  // Publishing
  // ------------------------------------------------------------------

  /**
   * Announces a namespace so the relay routes SUBSCRIBEs for its tracks
   * here. Resolves with an Announcement once the relay accepts it; rejects
   * with a MoqError when it refuses.
   */
  async publishNamespace(namespace, params = []) {
    const ns = asNamespace(namespace);
    const requestId = this.newRequestId();
    const { reader, writer } = await this.openRequest({ type: "PUBLISH_NAMESPACE", requestId, namespace: ns, params });
    const first = await reader.next(parseMessage);
    if (!first) throw new MoqError(RequestErrorCode.INTERNAL_ERROR, "the relay closed the request");
    const m = first.message;
    if (m.type === "REQUEST_ERROR") {
      writer.close().catch(() => {});
      throw new MoqError(m.code, m.reason);
    }
    if (m.type !== "REQUEST_OK") throw new ProtocolError(`${m.type} in answer to PUBLISH_NAMESPACE`);
    return new Announcement(ns, requestId, reader, writer);
  }

  /** Registers a track to serve. SUBSCRIBEs for it are accepted. */
  publishTrack(namespace, name) {
    const ns = asNamespace(namespace);
    const n = asName(name);
    const key = trackKey(ns, n);
    if (this.tracks.has(key)) throw new Error("track already published");
    const track = new TrackPublisher(this, ns, n);
    this.tracks.set(key, track);
    return track;
  }

  // ------------------------------------------------------------------
  // Subscribing
  // ------------------------------------------------------------------

  /**
   * Subscribes to a track. Options: filter ({ type: "next-group" } by
   * default, or "largest-object"), priority (0-255), forward (default true),
   * cipher (a MediaCipher: payloads are opened with it, and objects it
   * cannot open are dropped).
   * Resolves with a Subscription after SUBSCRIBE_OK.
   */
  async subscribe(namespace, name, { filter = { type: "next-group" }, priority, forward, cipher = null } = {}) {
    const ns = asNamespace(namespace);
    const n = asName(name);
    const requestId = this.newRequestId();
    const params = [[Param.SUBSCRIPTION_FILTER, encodeFilter(filter)]];
    if (priority !== undefined) params.push([Param.SUBSCRIBER_PRIORITY, priority]);
    if (forward === false) params.push([Param.FORWARD, 0]);
    const sub = new Subscription(this, ns, n, requestId);
    sub.cipher = cipher;
    this.subscriptions.set(requestId, sub);
    this.pendingSubscribes++;
    let answered = false;
    try {
      const { reader, writer } = await this.openRequest({ type: "SUBSCRIBE", requestId, namespace: ns, name: n, params });
      sub.writer = writer;
      const first = await reader.next(parseMessage);
      answered = true;
      this.pendingSubscribes--;
      if (!first) throw new MoqError(RequestErrorCode.INTERNAL_ERROR, "the relay closed the request");
      const m = first.message;
      if (m.type === "REQUEST_ERROR") {
        writer.close().catch(() => {});
        throw new MoqError(m.code, m.reason);
      }
      if (m.type !== "SUBSCRIBE_OK") throw new ProtocolError(`${m.type} in answer to SUBSCRIBE`);
      sub.reader = reader;
      sub.alias = m.trackAlias;
      sub.largest = getKvp(m.params, Param.LARGEST_OBJECT) ?? null;
      this.byAlias.set(sub.alias, sub);
      this.releaseHeld();
      this.watchSubscription(sub, reader);
      return sub;
    } catch (e) {
      if (!answered) this.pendingSubscribes--;
      this.subscriptions.delete(requestId);
      this.releaseHeld();
      throw e;
    }
  }

  async watchSubscription(sub, reader) {
    try {
      for (;;) {
        const f = await reader.next(parseMessage);
        if (!f) break;
        if (f.message.type === "PUBLISH_DONE") {
          const { status, reason, streamCount } = f.message;
          this.endAfterStreams(sub, { status, reason, streamCount });
          return;
        }
      }
      sub.end({ status: PublishDoneCode.SUBSCRIPTION_ENDED, reason: "request stream closed" });
    } catch (e) {
      sub.end({ status: PublishDoneCode.INTERNAL_ERROR, reason: String(e?.message ?? e) });
    }
  }

  /**
   * PUBLISH_DONE can overtake the data streams sent before it: the
   * subscription ends once `streamCount` of them have arrived and finished,
   * or after doneTimeout, whichever comes first.
   */
  endAfterStreams(sub, info) {
    if (!this.streamsPending(sub.alias, info.streamCount)) return sub.end(info);
    sub.pendingDone = info;
    sub.doneTimer = setTimeout(() => sub.end(info), this.doneTimeout);
  }

  streamsPending(alias, count) {
    const s = this.aliasStreams.get(alias);
    return s ? s.open > 0 || s.seen < count : count > 0;
  }

  dataStreamOpened(alias) {
    const s = this.aliasStreams.get(alias) ?? { seen: 0, open: 0 };
    s.seen++;
    s.open++;
    this.aliasStreams.set(alias, s);
  }

  dataStreamEnded(alias) {
    const s = this.aliasStreams.get(alias);
    if (!s) return;
    s.open--;
    const sub = this.byAlias.get(alias);
    if (sub?.pendingDone && !this.streamsPending(alias, sub.pendingDone.streamCount)) sub.end(sub.pendingDone);
    this.forgetStreams(alias);
  }

  /** Drops the stream count of an alias no subscription uses any more. */
  forgetStreams(alias) {
    const s = this.aliasStreams.get(alias);
    if (s && s.open === 0 && !this.byAlias.has(alias) && this.pendingSubscribes === 0) this.aliasStreams.delete(alias);
  }

  // ------------------------------------------------------------------
  // Streams
  // ------------------------------------------------------------------

  async openRequest(message) {
    const stream = await this.wt.createBidirectionalStream();
    const writer = stream.writable.getWriter();
    await writer.write(encodeMessage(message));
    return { reader: new StreamReader(stream.readable), writer };
  }

  async acceptUni() {
    const streams = this.wt.incomingUnidirectionalStreams.getReader();
    try {
      for (;;) {
        const { value, done } = await streams.read();
        if (done) return;
        this.readUni(value).catch((e) => this.fail(e));
      }
    } catch {
      // The session is closing.
    }
  }

  async acceptBidi() {
    const streams = this.wt.incomingBidirectionalStreams.getReader();
    try {
      for (;;) {
        const { value, done } = await streams.read();
        if (done) return;
        // Only a malformed request is the peer's fault. A request stream
        // that is reset, or whose asker stops reading (a viewer that left
        // while the relay was asking), ends that request alone.
        this.readRequest(value).catch((e) => {
          if (e instanceof ProtocolError) this.fail(e);
        });
      }
    } catch {
      // The session is closing.
    }
  }

  async readUni(readable) {
    const reader = new StreamReader(readable);
    // The first varint says what the stream is.
    let type = null;
    while (type === null) {
      try {
        type = new Reader(reader.buf).varint();
      } catch (e) {
        if (!(e instanceof NeedMore)) throw e;
        // A stream reset before it says what it is carries nothing.
        if (!(await reader.fill().catch(() => false))) return;
      }
    }
    if (type === SETUP_TYPE) return this.readControl(reader);
    const decoder = new DataStreamDecoder();
    let header = null;
    try {
      for (;;) {
        decoder.push(reader.take());
        for (let ev = decoder.poll(); ev; ev = decoder.poll()) {
          if (ev.kind === "subgroup") {
            header = ev.header;
            this.dataStreamOpened(header.trackAlias);
          } else if (ev.kind === "object" && header) this.deliver(header, ev);
          else if (ev.kind === "fetch") {
            reader.cancel();
            return;
          }
        }
        if (!(await reader.fill())) {
          decoder.finish();
          decoder.poll();
          return;
        }
      }
    } catch {
      // A reset stream only loses the rest of its objects. So does a
      // malformed one: data streams carry what other publishers sent
      // through the relay, so one bad or oversized object from someone
      // else must not close this whole session. Stop reading it.
      reader.cancel();
    } finally {
      if (header) this.dataStreamEnded(header.trackAlias);
    }
  }

  deliver(header, ev) {
    const object = {
      group: header.group,
      subgroup: header.subgroup === "zero" ? 0 : header.subgroup === "first-object" ? null : header.subgroup,
      objectId: ev.objectId,
      priority: header.priority,
      properties: ev.properties,
      payload: ev.payload,
      status: ev.status === ObjectStatus.NORMAL && ev.payload.length === 0 ? ObjectStatus.NORMAL : ev.status,
    };
    if (object.subgroup === null) object.subgroup = ev.objectId;
    const sub = this.byAlias.get(header.trackAlias);
    if (sub) sub.push(object);
    else if (this.pendingSubscribes > 0 && this.held.length < 256) this.held.push([header.trackAlias, object]);
  }

  releaseHeld() {
    if (this.pendingSubscribes === 0) for (const alias of [...this.aliasStreams.keys()]) this.forgetStreams(alias);
    const held = this.held;
    this.held = [];
    for (const [alias, object] of held) {
      const sub = this.byAlias.get(alias);
      if (sub) sub.push(object);
      else if (this.pendingSubscribes > 0) this.held.push([alias, object]);
    }
  }

  async readControl(reader) {
    const setup = await reader.next(parseSetup);
    if (!setup) throw new ProtocolError("control stream closed before SETUP");
    this.resolveSetup(setup.options);
    for (;;) {
      const f = await reader.next(parseMessage);
      if (!f) return;
      if (f.message.type === "GOAWAY") {
        this.ongoaway?.(fromUtf8(f.message.uri));
      } else {
        throw new ProtocolError(`${f.message.type} on the control stream`);
      }
    }
  }

  async readRequest({ readable, writable }) {
    const reader = new StreamReader(readable);
    const writer = writable.getWriter();
    const first = await reader.next(parseMessage);
    if (!first) return;
    const m = first.message;
    if (m.requestId === undefined) throw new ProtocolError(`${m.type} cannot open a request`);
    if (m.requestId % 2 === (this.role === "client" ? 0 : 1)) {
      this.close(CloseCode.INVALID_REQUEST_ID, "request id has the wrong parity");
      return;
    }
    switch (m.type) {
      case "SUBSCRIBE":
        return this.serveSubscribe(m, reader, writer);
      case "PUBLISH_NAMESPACE": {
        const ok = this.onannounce ? this.onannounce(m.namespace) : true;
        await writer.write(
          ok
            ? encodeMessage({ type: "REQUEST_OK", params: [] })
            : encodeMessage({ type: "REQUEST_ERROR", code: RequestErrorCode.UNAUTHORIZED, reason: "refused" }),
        );
        if (!ok) await writer.close();
        return;
      }
      default:
        await writer.write(
          encodeMessage({ type: "REQUEST_ERROR", code: RequestErrorCode.NOT_SUPPORTED, reason: `${m.type} is not supported` }),
        );
        await writer.close();
    }
  }

  async serveSubscribe(m, reader, writer) {
    const track = this.tracks.get(trackKey(m.namespace, m.name));
    if (!track) {
      await writer.write(encodeMessage({ type: "REQUEST_ERROR", code: RequestErrorCode.DOES_NOT_EXIST, reason: "no such track" }));
      await writer.close();
      return;
    }
    const alias = this.nextAlias++;
    const params = [];
    if (track.largest) params.push([Param.LARGEST_OBJECT, track.largest]);
    // Register first: objects written from now on are for this subscriber,
    // and the peer holds any that overtake SUBSCRIBE_OK.
    const served = { requestId: m.requestId, alias, writer, ended: false, streams: 0, open: new Set() };
    track.addSubscriber(served);
    try {
      await writer.write(encodeMessage({ type: "SUBSCRIBE_OK", trackAlias: alias, params, trackProperties: [] }));
      for (;;) {
        const f = await reader.next(parseMessage);
        // A cancelled request (draft-18) throws here; UNSUBSCRIBE is what
        // older peers send.
        if (!f || f.message.type === "UNSUBSCRIBE") break;
      }
    } catch {
      // A broken request stream ends the subscription too, as does one
      // whose asker stopped reading before SUBSCRIBE_OK went out.
    }
    track.removeSubscriber(served);
    writer.close().catch(() => {});
  }

  fail(e) {
    if (this.closedReason) return;
    const code = e instanceof ProtocolError ? CloseCode.PROTOCOL_VIOLATION : CloseCode.INTERNAL_ERROR;
    this.close(code, String(e?.message ?? e));
  }

  shutdown(reason) {
    if (this.closedReason) return;
    this.closedReason = reason;
    this.rejectSetup(new Error(reason));
    for (const sub of this.subscriptions.values()) sub.end({ status: PublishDoneCode.INTERNAL_ERROR, reason });
    for (const track of this.tracks.values()) track.subscribers.clear();
    this.resolveClosed(reason);
  }

  /** Closes the session. */
  close(code = CloseCode.NO_ERROR, reason = "") {
    try {
      this.wt.close({ closeCode: code, reason });
    } catch {
      // Already closed.
    }
    this.shutdown(reason || "closed");
  }
}

/** A namespace announced with publishNamespace(). */
export class Announcement {
  constructor(namespace, requestId, reader, writer) {
    this.namespace = namespace;
    this.requestId = requestId;
    this.reader = reader;
    this.writer = writer;
  }

  /** Withdraws the namespace by cancelling its request. */
  async done() {
    cancelRequest(this.reader, this.writer);
  }
}

/**
 * A track this session serves. Write groups of objects with appendGroup();
 * every current subscriber gets each group on its own stream.
 */
export class TrackPublisher {
  constructor(session, namespace, name) {
    this.session = session;
    this.namespace = namespace;
    this.name = name;
    this.subscribers = new Set();
    this.nextGroup = 0;
    this.largest = null;
    this.priority = DEFAULT_PRIORITY;
    /** Called with each new subscriber, e.g. to start a new group at once. */
    this.onsubscribe = null;
    /** Writes queued on one stream before its group is dropped for that subscriber. */
    this.maxQueuedWrites = 64;
    /** A MediaCipher to seal every payload with, or null to send them as they are. */
    this.cipher = null;
    /** Sealed writes and closes, in order. */
    this.queue = Promise.resolve();
  }

  /** Runs `fn` after everything queued before it. */
  enqueue(fn) {
    this.queue = this.queue.then(fn).catch(() => {});
    return this.queue;
  }

  addSubscriber(s) {
    this.subscribers.add(s);
    this.onsubscribe?.(s);
  }

  /** Stops serving `s` and resets its unfinished data streams. */
  removeSubscriber(s) {
    if (s.ended) return;
    s.ended = true;
    this.subscribers.delete(s);
    for (const entry of s.open) entry.then((e) => e.writer.abort().catch(() => {}));
    s.open.clear();
  }

  get subscriberCount() {
    return this.subscribers.size;
  }

  /** Starts the next group. Objects written to it go to every subscriber. */
  appendGroup() {
    return new GroupWriter(this, this.nextGroup++);
  }

  /**
   * Ends every subscription with PUBLISH_DONE, after finishing the data
   * streams already open for it, as the spec asks.
   */
  async end(status = PublishDoneCode.TRACK_ENDED, reason = "track ended") {
    // The name is free again at once, so the track can be published anew.
    const key = trackKey(this.namespace, this.name);
    if (this.session.tracks.get(key) === this) this.session.tracks.delete(key);
    await this.queue; // objects still being sealed go out first
    await Promise.all(
      [...this.subscribers].map(async (s) => {
        this.subscribers.delete(s);
        const open = [...s.open];
        s.open.clear();
        await Promise.all(open.map((entry) => entry.then((e) => (e.dropped ? null : e.writer.close())).catch(() => {})));
        s.ended = true;
        try {
          await s.writer.write(encodeMessage({ type: "PUBLISH_DONE", status, streamCount: s.streams, reason }));
          await s.writer.close();
        } catch {
          // The subscriber is gone already.
        }
      }),
    );
  }
}

/** One group of a published track. */
export class GroupWriter {
  constructor(track, group) {
    this.track = track;
    this.group = group;
    this.nextObject = 0;
    this.streams = new Map(); // subscriber -> { writer, encoder, queued, dropped }
    this.closed = false;
  }

  async openFor(sub) {
    sub.streams++;
    const stream = await this.track.session.wt.createUnidirectionalStream();
    const writer = stream.getWriter();
    const h = subgroupHeader(sub.alias, this.group, "zero", this.track.priority);
    writer.write(encodeSubgroupHeader(h)).catch(() => {});
    return { writer, encoder: new SubgroupEncoder(h), queued: 0, dropped: false };
  }

  /** Writes the next object to every subscriber. Returns its object id. */
  write(payload) {
    if (this.closed) throw new Error("group is closed");
    const objectId = this.nextObject++;
    this.track.largest = { group: this.group, object: objectId };
    const { cipher } = this.track;
    if (cipher) {
      // Sealing is asynchronous: start it now, send in order.
      const sealing = cipher.seal(payload, objectAad(this.track.namespace, this.track.name, this.group, objectId));
      sealing.catch(() => {});
      this.track.enqueue(async () => {
        const sealed = await sealing;
        if (sealed) this.fanOut(objectId, sealed);
      });
    } else this.fanOut(objectId, payload);
    return objectId;
  }

  fanOut(objectId, payload) {
    for (const sub of this.track.subscribers) {
      let entry = this.streams.get(sub);
      if (!entry) {
        // A subscriber that arrives mid-group starts at the next group.
        if (objectId !== 0) continue;
        entry = this.openFor(sub);
        this.streams.set(sub, entry);
        sub.open.add(entry);
      }
      this.send(sub, entry, (e) => e.encoder.object(objectId, payload));
    }
  }

  send(sub, entryPromise, encode) {
    Promise.resolve(entryPromise).then((e) => {
      if (e.dropped || sub.ended) return;
      if (e.queued >= this.track.maxQueuedWrites) {
        // This subscriber cannot keep up: give up on the rest of the group.
        e.dropped = true;
        e.writer.abort().catch(() => {});
        return;
      }
      e.queued++;
      e.writer.write(encode(e)).then(
        () => e.queued--,
        () => (e.dropped = true),
      );
    });
  }

  /** Ends the group's streams. */
  close() {
    if (this.closed) return;
    this.closed = true;
    if (this.track.cipher) this.track.enqueue(() => this.closeStreams());
    else this.closeStreams();
  }

  closeStreams() {
    for (const [sub, entryPromise] of this.streams) {
      if (!sub.open.delete(entryPromise)) continue; // ended or reset already
      Promise.resolve(entryPromise).then((e) => {
        if (!e.dropped) e.writer.close().catch(() => {});
      });
    }
  }
}

/** A track we subscribed to. Iterate it, or set onobject, to get objects. */
export class Subscription {
  constructor(session, namespace, name, requestId) {
    this.session = session;
    this.namespace = namespace;
    this.name = name;
    this.requestId = requestId;
    this.alias = null;
    this.largest = null;
    this.writer = null;
    this.reader = null;
    this.queue = new Queue();
    /** If set, objects go here instead of the iterator. */
    this.onobject = null;
    this.ended = false;
    this.pendingDone = null; // PUBLISH_DONE waiting for its data streams
    this.doneTimer = null;
    this.done = new Promise((resolve) => (this.resolveDone = resolve));
    /** A MediaCipher that payloads are opened with, or null. */
    this.cipher = null;
    this.opening = Promise.resolve();
    /** Objects dropped because the cipher could not open them. */
    this.rejected = 0;
  }

  push(object) {
    if (this.ended) return;
    if (!this.cipher) return this.deliver(object);
    // Objects that carry only a status have no payload to open.
    const opening = object.payload.length
      ? this.cipher.open(object.payload, objectAad(this.namespace, this.name, object.group, object.objectId))
      : Promise.resolve(object.payload);
    opening.catch(() => {});
    this.opening = this.opening.then(async () => {
      const payload = await opening;
      if (payload) this.deliver({ ...object, payload });
      else this.rejected++;
    }).catch(() => {});
  }

  deliver(object) {
    if (this.ended) return;
    if (this.onobject) this.onobject(object);
    else this.queue.push(object);
  }

  end(info) {
    if (this.ended) return;
    this.ended = true;
    this.session.subscriptions.delete(this.requestId);
    clearTimeout(this.doneTimer);
    if (this.alias !== null) {
      this.session.byAlias.delete(this.alias);
      this.session.forgetStreams(this.alias);
    }
    this.queue.end();
    this.resolveDone(info);
  }

  [Symbol.asyncIterator]() {
    return this.queue;
  }

  /** Stops the subscription by cancelling its request. */
  async unsubscribe() {
    if (this.ended) return;
    this.end({ status: PublishDoneCode.SUBSCRIPTION_ENDED, reason: "unsubscribed" });
    cancelRequest(this.reader, this.writer);
  }
}
