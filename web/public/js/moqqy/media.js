// moqqy for the browser: live video over MoQ with WebCodecs.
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

/** Codecs to try, best supported first. H.264 Annex B needs no description. */
export const CODECS = [
  { codec: "avc1.42E01F", avc: { format: "annexb" } }, // H.264 Constrained Baseline, level 3.1
  { codec: "avc1.42E028", avc: { format: "annexb" } }, // level 4.0, for 1080p
  { codec: "vp8" },
  { codec: "vp09.00.10.08" },
];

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
  throw new Error("This browser cannot encode H.264, VP8 or VP9 video.");
}

/** Reads VideoFrames from a camera or screen track, in any browser. */
function frameSource(track, fps, onFrame) {
  if (typeof MediaStreamTrackProcessor !== "undefined") {
    const reader = new MediaStreamTrackProcessor({ track }).readable.getReader();
    let stopped = false;
    (async () => {
      while (!stopped) {
        const { value, done } = await reader.read();
        if (done) break;
        onFrame(value);
      }
    })();
    return () => {
      stopped = true;
      reader.cancel().catch(() => {});
    };
  }
  // Firefox and Safari: draw the track through a video element.
  const video = document.createElement("video");
  video.muted = true;
  video.playsInline = true;
  video.srcObject = new MediaStream([track]);
  video.play();
  const timer = setInterval(() => {
    if (video.readyState >= 2 && video.videoWidth) {
      onFrame(new VideoFrame(video, { timestamp: Math.round(performance.now() * 1000) }));
    }
  }, 1000 / fps);
  return () => {
    clearInterval(timer);
    video.srcObject = null;
  };
}

/**
 * Publishes a camera or screen MediaStreamTrack as the "video" track of a
 * namespace. Call start() after session.publishNamespace().
 */
export class VideoPublisher {
  constructor(session, namespace, { maxWidth = 1280, maxHeight = 720, fps = 30, bitrate = 1_500_000, keyframeInterval = 2000 } = {}) {
    this.session = session;
    this.track = session.publishTrack(namespace, VIDEO_TRACK);
    this.options = { maxWidth, maxHeight, fps, bitrate, keyframeInterval };
    this.group = null;
    this.lastKey = 0;
    this.forceKey = false;
    this.stats = { frames: 0, bytes: 0, groups: 0, dropped: 0, codec: null, width: 0, height: 0 };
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
      output: (chunk) => this.onChunk(chunk),
      error: (e) => console.error("video encoder", e),
    });
    this.encoder.configure(this.config);
    this.stopSource = frameSource(mediaTrack, this.options.fps, (frame) => this.onFrame(frame));
  }

  onFrame(frame) {
    if (!this.encoder || this.encoder.state !== "configured") return frame.close();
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

  onChunk(chunk) {
    const keyframe = chunk.type === "key";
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
    const data = new Uint8Array(chunk.byteLength);
    chunk.copyTo(data);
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
 * Plays the "video" track of a namespace into a canvas.
 */
export class VideoPlayer {
  constructor(canvas) {
    this.canvas = canvas;
    this.ctx = canvas.getContext("2d");
    this.decoder = null;
    this.codec = null;
    this.group = -1;
    this.waitingForKey = true;
    this.stats = { frames: 0, dropped: 0, delayMs: null, codec: null, width: 0, height: 0, fps: 0 };
    this.frameTimes = [];
  }

  /**
   * Subscribes to the broadcast's video track and starts drawing it.
   * Resolves with the Subscription once the relay accepts it; its `done`
   * promise resolves when the broadcast ends.
   */
  async play(session, namespace) {
    this.subscription = await session.subscribe(namespace, VIDEO_TRACK, { filter: { type: "next-group" } });
    this.subscription.onobject = (o) => this.onObject(o);
    return this.subscription;
  }

  onObject(o) {
    if (o.status !== null && o.status !== 0) return;
    if (o.group < this.group) return; // an old group arrived late
    let frame;
    try {
      frame = unpackFrame(o.payload);
    } catch {
      this.stats.dropped++;
      return;
    }
    if (o.group > this.group) {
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
      },
    });
    const c = { codec: config.codec, optimizeForLatency: true };
    if (config.codec.startsWith("avc1")) c.avc = { format: "annexb" };
    this.decoder.configure(c);
    this.codec = config.codec;
    this.stats.codec = config.codec;
  }

  draw(frame) {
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
    this.frameTimes.push(t);
    while (this.frameTimes.length && t - this.frameTimes[0] > 1000) this.frameTimes.shift();
    this.stats.fps = this.frameTimes.length;
    this.onframe?.(this.stats);
  }

  async stop() {
    await this.subscription?.unsubscribe();
    if (this.decoder && this.decoder.state !== "closed") this.decoder.close();
  }
}
