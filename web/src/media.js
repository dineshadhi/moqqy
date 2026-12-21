// moqqy for the browser: live video over MoQ with WebCodecs (audio is in
// audio.js, in the same object format).
//
// Each group of the "video" track is one GOP: it starts with a keyframe,
// so a subscriber that starts at the next group can decode at once. Each
// object is one encoded frame with a small header:
//
//   flags (u8)       bit 0: keyframe, bit 1: a config follows
//   timestamp        varint, microseconds since the Unix epoch at capture
//   [config]         varint length + UTF-8 JSON { codec, width, height }
//   frame            the rest: the encoded frame (H.264 in Annex B, VP8 or VP9)
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { Reader, Writer, fromUtf8, utf8 } from "./wire.js";

export const VIDEO_TRACK = "video";
export const FLAG_KEY = 0x01;
export const FLAG_CONFIG = 0x02;
/** A gap between two pictures longer than this, in ms, counts as a freeze. */
export const FREEZE_MS = 600;

/** Microseconds since the Unix epoch. */
export const nowMicros = () => Math.round((performance.timeOrigin + performance.now()) * 1000);

/** Packs one encoded frame into an object payload. */
export function packFrame({ keyframe, timestamp, data, config }) {
  const w = new Writer();
  w.u8((keyframe ? FLAG_KEY : 0) | (config ? FLAG_CONFIG : 0));
  w.varint(timestamp);
  if (config) w.bytes(utf8(JSON.stringify(config)));
  w.raw(data);
  return w.finish();
}

/** Unpacks an object payload made by packFrame. */
export function unpackFrame(bytes) {
  const r = new Reader(bytes);
  const flags = r.u8();
  const timestamp = r.int();
  const config = flags & FLAG_CONFIG ? JSON.parse(fromUtf8(r.bytesField(4096))) : null;
  return { keyframe: (flags & FLAG_KEY) !== 0, timestamp, config, data: bytes.subarray(r.pos) };
}

/**
 * Codecs to try, in order. VP8 comes first because every browser with
 * WebCodecs decodes it in software, so any viewer can play the stream;
 * H.264 decoding depends on the system (Firefox on Linux often lacks it).
 * H.264 is sent as Annex B, which needs no description.
 */
export const CODECS = [
  { codec: "vp8" },
  { codec: "avc1.42E01F", avc: { format: "annexb" } }, // H.264 Constrained Baseline, level 3.1
  { codec: "avc1.42E028", avc: { format: "annexb" } }, // level 4.0, for 1080p
  { codec: "vp09.00.10.08" },
];

/** A codec string's everyday name. */
export function codecName(codec) {
  if (codec.startsWith("avc1")) return "H.264";
  if (codec.startsWith("vp09")) return "VP9";
  if (codec === "vp8") return "VP8";
  if (codec.startsWith("av01")) return "AV1";
  return codec;
}

const START_CODE = Uint8Array.of(0, 0, 0, 1);

/** True if `data` starts with an Annex B start code (00 00 01 or 00 00 00 01). */
export function isAnnexB(data) {
  return data.length >= 3 && data[0] === 0 && data[1] === 0 && (data[2] === 1 || (data[2] === 0 && data[3] === 1));
}

/** NAL unit types (the low 5 bits of each unit's first byte) in Annex B data. */
export function annexBNalTypes(data) {
  const types = [];
  for (let i = 0; i + 3 < data.length; i++) {
    if (data[i] === 0 && data[i + 1] === 0 && data[i + 2] === 1) {
      types.push(data[i + 3] & 0x1f);
      i += 2;
    }
  }
  return types;
}

/** The SPS and PPS NAL units in an avcC record (a decoder description). */
export function avccParameterSets(avcc) {
  const b = avcc instanceof Uint8Array ? avcc : new Uint8Array(avcc.buffer ?? avcc, avcc.byteOffset ?? 0, avcc.byteLength);
  const sets = [];
  let pos = 5;
  const read = (count) => {
    for (let i = 0; i < count && pos + 2 <= b.length; i++) {
      const len = (b[pos] << 8) | b[pos + 1];
      pos += 2;
      if (pos + len > b.length) return;
      sets.push(b.subarray(pos, pos + len));
      pos += len;
    }
  };
  if (b.length < 6 || b[0] !== 1) return sets;
  read(b[pos++] & 0x1f); // SPS
  if (pos < b.length) read(b[pos++]); // PPS
  return sets;
}

/**
 * Makes an encoded H.264 frame plain Annex B with its parameter sets on
 * keyframes, so any browser can decode it without a description. Encoders
 * asked for Annex B nearly always give it; this covers those that hand back
 * length-prefixed units or leave the SPS and PPS in the description.
 */
export function normalizeAnnexB(data, { keyframe = false, parameterSets = [], lengthSize = 4 } = {}) {
  let units;
  if (isAnnexB(data)) {
    if (!keyframe || parameterSets.length === 0) return data;
    const types = annexBNalTypes(data);
    if (types.includes(7) && types.includes(8)) return data;
    units = [data];
  } else {
    // Length-prefixed (avcC style): rewrite each unit with a start code.
    units = [];
    let pos = 0;
    while (pos + lengthSize <= data.length) {
      let len = 0;
      for (let i = 0; i < lengthSize; i++) len = len * 256 + data[pos + i];
      pos += lengthSize;
      if (len === 0 || pos + len > data.length) break;
      units.push(START_CODE, data.subarray(pos, pos + len));
      pos += len;
    }
    if (units.length === 0) return data;
  }
  if (keyframe) {
    const sets = [];
    for (const ps of parameterSets) sets.push(START_CODE, ps);
    units = [...sets, ...units];
  }
  const out = new Uint8Array(units.reduce((n, u) => n + u.length, 0));
  let at = 0;
  for (const u of units) {
    out.set(u, at);
    at += u.length;
  }
  return out;
}

/** Fits width x height inside max x max, keeping the shape, even sizes. */
export function fitSize(width, height, maxWidth, maxHeight) {
  const scale = Math.min(1, maxWidth / width, maxHeight / height);
  const even = (v) => Math.max(2, Math.round((v * scale) / 2) * 2);
  return { width: even(width), height: even(height) };
}

async function pickEncoderConfig(base) {
  for (const c of CODECS) {
    const config = { ...base, ...c };
    try {
      const { supported } = await VideoEncoder.isConfigSupported(config);
      if (supported) return config;
    } catch {
      // Try the next codec.
    }
  }
  throw new Error("This browser cannot encode VP8, H.264 or VP9 video.");
}

/**
 * Reads VideoFrames from a camera or screen track, in any browser. Calls
 * onError once if the browser cannot hand over frames.
 */
function frameSource(track, fps, onFrame, onError) {
  if (typeof MediaStreamTrackProcessor !== "undefined") {
    const reader = new MediaStreamTrackProcessor({ track }).readable.getReader();
    let stopped = false;
    (async () => {
      try {
        while (!stopped) {
          const { value, done } = await reader.read();
          if (done) break;
          onFrame(value);
        }
      } catch (e) {
        if (!stopped) onError(e);
      }
    })();
    return () => {
      stopped = true;
      reader.cancel().catch(() => {});
    };
  }
  // Firefox and Safari have no MediaStreamTrackProcessor: play the track in a
  // video element and copy a frame out of it at the target rate.
  const video = document.createElement("video");
  video.muted = true;
  video.playsInline = true;
  video.srcObject = new MediaStream([track]);
  let stopped = false;
  let failures = 0;
  const grab = () => {
    if (stopped || video.readyState < 2 || !video.videoWidth) return;
    try {
      onFrame(new VideoFrame(video, { timestamp: Math.round(performance.now() * 1000) }));
      failures = 0;
    } catch (e) {
      if (++failures === 10) onError(e);
    }
  };
  video.play().catch((e) => onError(e));
  // A steady timer, not requestVideoFrameCallback: that one follows the
  // page's painting and slows to a frame a second when the publishing tab
  // is in the background.
  const timer = setInterval(grab, 1000 / fps);
  return () => {
    stopped = true;
    clearInterval(timer);
    video.pause();
    video.srcObject = null;
  };
}

/**
 * Publishes a camera or screen MediaStreamTrack as the "video" track of a
 * namespace. Call start() after session.publishNamespace().
 */
export class VideoPublisher {
  constructor(
    session,
    namespace,
    { maxWidth = 1280, maxHeight = 720, fps = 30, bitrate = 1_500_000, keyframeInterval = 2000, track = VIDEO_TRACK, firstGroup = 0 } = {},
  ) {
    this.session = session;
    this.track = session.publishTrack(namespace, track);
    // A track published again under the same name can start its groups
    // above the old ones (a wall-clock number, say), so no relay cache
    // mixes the two runs up.
    this.track.nextGroup = firstGroup;
    this.options = { maxWidth, maxHeight, fps, bitrate, keyframeInterval };
    this.group = null;
    this.lastKey = 0;
    this.forceKey = false;
    // dropped: frames skipped before encoding because the encoder was
    // behind; encodeQueue: frames waiting in the encoder now.
    this.stats = { frames: 0, bytes: 0, groups: 0, dropped: 0, encodeQueue: 0, codec: null, width: 0, height: 0 };
    this.onerror = null; // (Error) => void, when capture or encoding fails
    this.failed = false;
    // A new viewer gets a fresh keyframe instead of waiting for the next GOP.
    this.track.onsubscribe = () => (this.forceKey = true);
  }

  async start(mediaTrack) {
    const settings = mediaTrack.getSettings();
    const { width, height } = fitSize(settings.width ?? 1280, settings.height ?? 720, this.options.maxWidth, this.options.maxHeight);
    this.config = await pickEncoderConfig({
      width,
      height,
      bitrate: this.options.bitrate,
      framerate: this.options.fps,
      latencyMode: "realtime",
    });
    this.stats.codec = this.config.codec;
    this.stats.width = width;
    this.stats.height = height;
    this.encoder = new VideoEncoder({
      output: (chunk, metadata) => this.onChunk(chunk, metadata),
      error: (e) => this.fail(new Error(`The video encoder stopped: ${e.message}`)),
    });
    this.encoder.configure(this.config);
    this.stopSource = frameSource(
      mediaTrack,
      this.options.fps,
      (frame) => this.onFrame(frame),
      (e) => this.fail(new Error(`This browser could not read frames from the ${mediaTrack.label || "video"}: ${e.message}`)),
    );
  }

  fail(error) {
    if (this.failed) return;
    this.failed = true;
    console.error(error);
    this.onerror?.(error);
  }

  onFrame(frame) {
    if (!this.encoder || this.encoder.state !== "configured") return frame.close();
    this.stats.encodeQueue = this.encoder.encodeQueueSize;
    if (this.encoder.encodeQueueSize > 4) {
      // The encoder is behind; skip this frame.
      this.stats.dropped++;
      return frame.close();
    }
    const now = performance.now();
    const keyFrame = this.forceKey || now - this.lastKey >= this.options.keyframeInterval;
    if (keyFrame) {
      this.forceKey = false;
      this.lastKey = now;
    }
    this.captureTimes ??= new Map();
    this.captureTimes.set(frame.timestamp, nowMicros());
    this.encoder.encode(frame, { keyFrame });
    frame.close();
  }

  onChunk(chunk, metadata) {
    const keyframe = chunk.type === "key";
    const description = metadata?.decoderConfig?.description;
    if (description && this.config.codec.startsWith("avc1")) {
      const bytes = ArrayBuffer.isView(description)
        ? new Uint8Array(description.buffer, description.byteOffset, description.byteLength)
        : new Uint8Array(description);
      this.parameterSets = avccParameterSets(bytes);
      this.lengthSize = bytes.length > 4 ? (bytes[4] & 0x03) + 1 : 4;
    }
    const timestamp = this.captureTimes.get(chunk.timestamp) ?? nowMicros();
    // Frames come out in order; drop this one and any the encoder skipped.
    for (const t of this.captureTimes.keys()) {
      if (t > chunk.timestamp) break;
      this.captureTimes.delete(t);
    }
    if (keyframe) {
      this.group?.close();
      this.group = this.track.appendGroup();
      this.stats.groups++;
    }
    if (!this.group) return;
    let data = new Uint8Array(chunk.byteLength);
    chunk.copyTo(data);
    if (this.config.codec.startsWith("avc1")) {
      data = normalizeAnnexB(data, { keyframe, parameterSets: this.parameterSets ?? [], lengthSize: this.lengthSize ?? 4 });
    }
    const payload = packFrame({
      keyframe,
      timestamp,
      data,
      config: keyframe ? { codec: this.config.codec, width: this.config.width, height: this.config.height } : null,
    });
    this.group.write(payload);
    this.stats.frames++;
    this.stats.bytes += payload.length;
  }

  async stop() {
    this.stopSource?.();
    this.group?.close();
    if (this.encoder && this.encoder.state !== "closed") this.encoder.close();
    await this.track.end();
  }
}

/**
 * Plays the "video" track of a namespace into a canvas. With a Playout
 * shared with an AudioPlayer, each picture waits for its sound.
 */
export class VideoPlayer {
  constructor(canvas, { playout = null } = {}) {
    this.canvas = canvas;
    this.playout = playout;
    this.waiting = new Set(); // decoded pictures held for their time
    this.ctx = canvas.getContext("2d");
    this.decoder = null;
    this.codec = null;
    this.group = -1;
    this.waitingForKey = true;
    // received/bytes: objects that arrived; frames: pictures shown;
    // dropped: objects not decoded (waiting for a keyframe, or behind);
    // lateGroups: objects of a group older than the one playing;
    // skippedGroups: groups that never arrived between two that did;
    // freezes/freezeMs: gaps of over FREEZE_MS between pictures while the
    // video kept coming; buffered: pictures decoding or held for their sound;
    // delayMs: capture to screen, by the sender's and this device's clocks.
    this.stats = {
      received: 0,
      bytes: 0,
      frames: 0,
      dropped: 0,
      lateGroups: 0,
      skippedGroups: 0,
      freezes: 0,
      freezeMs: 0,
      buffered: 0,
      delayMs: null,
      codec: null,
      width: 0,
      height: 0,
      fps: 0,
    };
    this.frameTimes = [];
    this.onerror = null; // (Error) => void, when the video cannot be decoded
  }

  /**
   * Subscribes to the broadcast's video track and starts drawing it.
   * Resolves with the Subscription once the relay accepts it; its `done`
   * promise resolves when the broadcast ends.
   */
  async play(session, namespace, track = VIDEO_TRACK) {
    this.subscription = await session.subscribe(namespace, track, { filter: { type: "next-group" } });
    this.subscription.onobject = (o) => this.onObject(o);
    return this.subscription;
  }

  onObject(o) {
    if (o.status !== null && o.status !== 0) return;
    if (o.group < this.group) {
      this.stats.lateGroups++; // an old group arrived late
      return;
    }
    this.stats.received++;
    this.stats.bytes += o.payload?.length ?? 0;
    let frame;
    try {
      frame = unpackFrame(o.payload);
    } catch {
      this.stats.dropped++;
      return;
    }
    if (o.group > this.group) {
      if (this.group >= 0 && o.group - this.group > 1) this.stats.skippedGroups += o.group - this.group - 1;
      this.group = o.group;
      this.waitingForKey = true;
    }
    if (this.waitingForKey && !frame.keyframe) {
      this.stats.dropped++;
      return;
    }
    if (frame.keyframe && frame.config) this.ensureDecoder(frame.config);
    if (!this.decoder || this.decoder.state !== "configured") return;
    if (this.decoder.decodeQueueSize > 8 && !frame.keyframe) {
      // Too far behind: skip to the next keyframe.
      this.stats.dropped++;
      this.waitingForKey = true;
      return;
    }
    this.waitingForKey = false;
    this.lastTimestamp = frame.timestamp;
    this.stats.buffered = this.decoder.decodeQueueSize + 1 + this.waiting.size;
    this.decoder.decode(new EncodedVideoChunk({ type: frame.keyframe ? "key" : "delta", timestamp: frame.timestamp, data: frame.data }));
  }

  ensureDecoder(config) {
    if (this.decoder && this.decoder.state === "configured" && this.codec === config.codec) return;
    if (this.decoder && this.decoder.state !== "closed") this.decoder.close();
    this.decoder = new VideoDecoder({
      output: (f) => this.draw(f),
      error: (e) => {
        console.error("video decoder", e);
        this.waitingForKey = true;
        this.codec = null;
        // A new decoder is made at the next keyframe; some browsers fail the
        // first ones while a codec loads. Report it only if several fail in
        // a row before any frame is shown.
        this.decodeErrors = (this.decodeErrors ?? 0) + 1;
        if (this.stats.frames === 0 && this.decodeErrors === 3) {
          this.onerror?.(new Error(`This browser could not decode the ${codecName(config.codec)} video: ${e.message}`));
        }
      },
    });
    this.codec = config.codec;
    this.stats.codec = config.codec;
    try {
      const c = { codec: config.codec, optimizeForLatency: true };
      // Not in the spec's decoder config, but Firefox needs it to accept
      // Annex B H.264.
      if (config.codec.startsWith("avc1")) c.avc = { format: "annexb" };
      this.decoder.configure(c);
    } catch (e) {
      this.codec = null;
      this.onerror?.(new Error(`This browser cannot play ${codecName(config.codec)} video: ${e.message}`));
    }
  }

  draw(frame) {
    this.decodeErrors = 0;
    if (this.playout?.active) {
      const wait = (this.playout.due(frame.timestamp) - nowMicros()) / 1000;
      if (wait > 2) {
        // Too many held means the clock jumped: show the oldest now.
        if (this.waiting.size > 60) {
          const [oldest] = this.waiting;
          clearTimeout(oldest.timer);
          this.waiting.delete(oldest);
          this.paint(oldest.frame);
        }
        const held = { frame };
        held.timer = setTimeout(() => {
          this.waiting.delete(held);
          this.paint(frame);
        }, Math.min(wait, 2000));
        this.waiting.add(held);
        return;
      }
    }
    this.paint(frame);
  }

  paint(frame) {
    if (this.canvas.width !== frame.displayWidth || this.canvas.height !== frame.displayHeight) {
      this.canvas.width = frame.displayWidth;
      this.canvas.height = frame.displayHeight;
    }
    this.ctx.drawImage(frame, 0, 0);
    this.stats.width = frame.displayWidth;
    this.stats.height = frame.displayHeight;
    this.stats.delayMs = Math.round((nowMicros() - frame.timestamp) / 1000);
    frame.close();
    this.stats.frames++;
    const t = performance.now();
    const gap = this.lastPaint === undefined ? 0 : t - this.lastPaint;
    this.lastPaint = t;
    if (gap > FREEZE_MS) {
      this.stats.freezes++;
      this.stats.freezeMs += Math.round(gap);
    }
    this.stats.buffered = (this.decoder?.decodeQueueSize ?? 0) + this.waiting.size;
    this.frameTimes.push(t);
    while (this.frameTimes.length && t - this.frameTimes[0] > 1000) this.frameTimes.shift();
    this.stats.fps = this.frameTimes.length;
    this.onframe?.(this.stats);
  }

  async stop() {
    for (const held of this.waiting) {
      clearTimeout(held.timer);
      held.frame.close();
    }
    this.waiting.clear();
    await this.subscription?.unsubscribe();
    if (this.decoder && this.decoder.state !== "closed") this.decoder.close();
  }
}
