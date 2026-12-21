// moqqy for the browser: live audio over MoQ with WebCodecs, kept in step
// with the video.
//
// The "audio" track carries Opus, one encoded packet (about 20 ms) per
// object, in the same object format as the video (see media.js). Every
// packet decodes on its own, so each one is flagged as a keyframe; the
// first object of each group also carries the config. A new group starts
// every second and whenever a viewer subscribes, so a viewer that starts at
// the next group hears sound at once.
//
// Both tracks carry the capture time on the publisher's clock. A viewer
// plays each picture and each sound at capture time plus one shared offset
// (a Playout), so they stay in step even though they travel on different
// streams. The offset follows how late audio arrives, so it also absorbs
// any difference between the two machines' clocks.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { nowMicros, packFrame, unpackFrame } from "./media.js";

export const AUDIO_TRACK = "audio";
/** Audio goes ahead of video when the network is short: a lower number is sent first. */
export const AUDIO_PRIORITY = 64;
const GROUP_MICROS = 1_000_000;
const OPUS = { codec: "opus", sampleRate: 48000, numberOfChannels: 1 };

/**
 * The shared delay a viewer plays both tracks at: media captured at time t
 * (publisher clock, microseconds) is due at t + offset (viewer clock).
 */
export class Playout {
  constructor({ margin = 120_000, now = nowMicros } = {}) {
    this.margin = margin;
    this.now = now;
    this.offset = null;
    this.window = []; // [arrival, lateness] for the last few seconds
    this.lastAudio = -Infinity;
  }

  /** Notes that media captured at `capture` has just arrived. */
  arrived(capture) {
    const now = this.now();
    const late = now - capture;
    this.window.push([now, late]);
    while (this.window.length && now - this.window[0][0] > 5_000_000) this.window.shift();
    if (this.offset === null || late > this.offset - this.margin / 4) {
      // Arriving too close to (or past) its time: play everything later.
      this.offset = late + this.margin;
    } else if (now - this.window[0][0] > 4_000_000) {
      // A few calm seconds: come back down if the offset is well above need.
      const least = Math.min(...this.window.map(([, l]) => l));
      if (this.offset > least + 3 * this.margin) this.offset = least + this.margin;
    }
  }

  /** When media captured at `capture` should play, on the viewer's clock. */
  due(capture) {
    return capture + (this.offset ?? this.now() - capture);
  }

  /** True while sound is playing, so video should wait for it. */
  get active() {
    return this.now() - this.lastAudio < 1_000_000 && this.offset !== null;
  }
}

/** The Opus encoder config this browser supports, or null. */
export async function opusEncoderConfig(sampleRate, bitrate = 64_000) {
  if (typeof AudioEncoder === "undefined") return null;
  for (const rate of [sampleRate, 48000]) {
    const config = { ...OPUS, sampleRate: rate, bitrate };
    try {
      if ((await AudioEncoder.isConfigSupported(config)).supported) return config;
    } catch {
      // Try the next one.
    }
  }
  return null;
}

/** Waits for `promise`, but fails with `message` after `ms`. */
function within(promise, ms, message) {
  let timer;
  return Promise.race([
    promise,
    new Promise((_, reject) => (timer = setTimeout(() => reject(new Error(message)), ms))),
  ]).finally(() => clearTimeout(timer));
}

function toBase64(bytes) {
  let s = "";
  for (const b of bytes) s += String.fromCharCode(b);
  return btoa(s);
}

function fromBase64(text) {
  return Uint8Array.from(atob(text), (c) => c.charCodeAt(0));
}

/** Mixes any AudioData down to one channel of float samples. */
function monoSamples(data) {
  const frames = data.numberOfFrames;
  const channels = data.numberOfChannels;
  const mono = new Float32Array(frames);
  const plane = channels > 1 ? new Float32Array(frames) : mono;
  for (let c = 0; c < channels; c++) {
    data.copyTo(plane, { planeIndex: c, format: "f32-planar" });
    if (channels > 1) for (let i = 0; i < frames; i++) mono[i] += plane[i] / channels;
  }
  return mono;
}

/**
 * Reads mono samples from a microphone track, in any browser:
 * onSamples(Float32Array, sampleRate, timestampMicros). Returns a stop function.
 */
async function sampleSource(track, onSamples, onError) {
  if (typeof MediaStreamTrackProcessor !== "undefined") {
    const reader = new MediaStreamTrackProcessor({ track }).readable.getReader();
    let stopped = false;
    (async () => {
      try {
        while (!stopped) {
          const { value, done } = await reader.read();
          if (done) break;
          try {
            onSamples(monoSamples(value), value.sampleRate, value.timestamp);
          } finally {
            value.close();
          }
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
  // Firefox and Safari have no MediaStreamTrackProcessor: run the track
  // through an AudioWorklet that hands back blocks of samples.
  // Opus wants 48 kHz, so ask Web Audio to resample to that; some browsers
  // cannot when the microphone runs at another rate, so fall back to theirs.
  let ctx, source;
  for (const options of [{ sampleRate: 48000 }, {}]) {
    try {
      ctx = new AudioContext({ latencyHint: "interactive", ...options });
      source = ctx.createMediaStreamSource(new MediaStream([track]));
      break;
    } catch (e) {
      ctx?.close().catch(() => {});
      if (!options.sampleRate) throw e;
    }
  }
  try {
    await within(ctx.audioWorklet.addModule(new URL("./capture-worklet.js", import.meta.url)), 5000, "the audio capture did not load");
  } catch (e) {
    ctx.close().catch(() => {});
    throw e;
  }
  const node = new AudioWorkletNode(ctx, "moqqy-capture", { numberOfOutputs: 1 });
  let samples = 0;
  node.port.onmessage = ({ data }) => {
    onSamples(data, ctx.sampleRate, Math.round((samples * 1e6) / ctx.sampleRate));
    samples += data.length;
  };
  node.onprocessorerror = () => onError(new Error("the audio capture stopped"));
  source.connect(node);
  node.connect(ctx.destination); // silent: the processor writes no output
  const stop = () => {
    node.port.onmessage = null;
    source.disconnect();
    node.disconnect();
    ctx.close().catch(() => {});
  };
  // Web Audio runs on the sound card's clock, so with no way to play sound
  // (or before the page has been clicked) it may never start.
  await within(ctx.resume(), 3000, "the browser did not start its audio").catch(() => {});
  if (ctx.state !== "running") {
    stop();
    throw new Error("the browser did not start its audio");
  }
  return stop;
}

/**
 * Publishes a microphone MediaStreamTrack as the "audio" track of a
 * namespace, in Opus. Call start() after session.publishNamespace().
 * Mute with the media track's `enabled`: the track keeps running, silent.
 */
export class AudioPublisher {
  constructor(session, namespace, { bitrate = 64_000, track = AUDIO_TRACK, firstGroup = 0 } = {}) {
    this.track = session.publishTrack(namespace, track);
    this.track.nextGroup = firstGroup;
    this.track.priority = AUDIO_PRIORITY;
    this.bitrate = bitrate;
    this.group = null;
    this.groupStart = 0;
    this.newGroup = false;
    this.stats = { frames: 0, bytes: 0, groups: 0, dropped: 0, codec: null, sampleRate: 0 };
    this.onerror = null; // (Error) => void, when capture or encoding fails
    this.failed = false;
    this.track.onsubscribe = () => (this.newGroup = true);
  }

  /** Throws if this browser cannot encode Opus. */
  async start(mediaTrack) {
    if (!(await opusEncoderConfig(mediaTrack.getSettings().sampleRate ?? 48000, this.bitrate))) {
      throw new Error("This browser cannot encode Opus audio.");
    }
    this.stopSource = await sampleSource(
      mediaTrack,
      (samples, rate, timestamp) => this.onSamples(samples, rate, timestamp),
      (e) => this.fail(new Error(`This browser could not read the microphone: ${e.message}`)),
    );
  }

  fail(error) {
    if (this.failed) return;
    this.failed = true;
    console.error(error);
    this.onerror?.(error);
  }

  async configure(sampleRate) {
    this.configuring = true;
    const config = await opusEncoderConfig(sampleRate, this.bitrate);
    if (!config || config.sampleRate !== sampleRate) {
      return this.fail(new Error(`This browser cannot encode Opus audio from a ${sampleRate} Hz microphone.`));
    }
    this.config = config;
    this.stats.codec = "opus";
    this.stats.sampleRate = sampleRate;
    this.encoder = new AudioEncoder({
      output: (chunk, metadata) => this.onChunk(chunk, metadata),
      error: (e) => this.fail(new Error(`The audio encoder stopped: ${e.message}`)),
    });
    this.encoder.configure(config);
  }

  onSamples(samples, sampleRate, timestamp) {
    if (this.failed) return;
    // Capture time on the wall clock: the first block started its length
    // before now, and later blocks follow on the media clock.
    this.base ??= { wall: nowMicros() - Math.round((samples.length * 1e6) / sampleRate), media: timestamp };
    if (!this.encoder) {
      if (!this.configuring) this.configure(sampleRate);
      return;
    }
    if (this.encoder.state !== "configured") return;
    if (this.encoder.encodeQueueSize > 10) {
      this.stats.dropped++;
      return;
    }
    const data = new AudioData({
      format: "f32-planar",
      sampleRate,
      numberOfFrames: samples.length,
      numberOfChannels: 1,
      timestamp,
      data: samples,
    });
    this.encoder.encode(data);
    data.close();
  }

  onChunk(chunk, metadata) {
    const description = metadata?.decoderConfig?.description;
    if (description) {
      const bytes = ArrayBuffer.isView(description)
        ? new Uint8Array(description.buffer, description.byteOffset, description.byteLength)
        : new Uint8Array(description);
      this.description = toBase64(bytes);
    }
    const timestamp = this.base.wall + (chunk.timestamp - this.base.media);
    let first = false;
    if (!this.group || this.newGroup || timestamp - this.groupStart >= GROUP_MICROS) {
      this.newGroup = false;
      this.group?.close();
      this.group = this.track.appendGroup();
      this.groupStart = timestamp;
      this.stats.groups++;
      first = true;
    }
    const data = new Uint8Array(chunk.byteLength);
    chunk.copyTo(data);
    const config = first
      ? { codec: "opus", sampleRate: this.config.sampleRate, numberOfChannels: 1, ...(this.description ? { description: this.description } : {}) }
      : null;
    const payload = packFrame({ keyframe: true, timestamp, data, config });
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
 * Plays the "audio" track of a namespace through Web Audio, at the times a
 * shared Playout gives, so a VideoPlayer with the same Playout stays in step.
 */
export class AudioPlayer {
  constructor({ playout = new Playout() } = {}) {
    this.playout = playout;
    this.ctx = new AudioContext({ latencyHint: "interactive" });
    this.gain = this.ctx.createGain();
    this.gain.connect(this.ctx.destination);
    this.decoder = null;
    this.configKey = null;
    this.group = -1;
    this.next = 0;
    // late: packets that came too late to play; delayMs: capture to
    // speaker, by the sender's and this device's clocks.
    this.stats = { received: 0, bytes: 0, decoded: 0, played: 0, late: 0, dropped: 0, delayMs: null, codec: null, peak: 0 };
    this.onerror = null; // (Error) => void, when the audio cannot be decoded
  }

  /** "running", or "suspended" until the page has been clicked. */
  get state() {
    return this.ctx.state;
  }

  /** Starts the sound after a click, where the browser held it back. */
  resume() {
    return this.ctx.resume();
  }

  set muted(muted) {
    this.gain.gain.value = muted ? 0 : 1;
  }

  get muted() {
    return this.gain.gain.value === 0;
  }

  /** Subscribes to the broadcast's audio track. Rejects if it has none. */
  async play(session, namespace, track = AUDIO_TRACK) {
    this.ctx.resume().catch(() => {});
    this.subscription = await session.subscribe(namespace, track, { filter: { type: "next-group" }, priority: AUDIO_PRIORITY });
    this.subscription.onobject = (o) => this.onObject(o);
    return this.subscription;
  }

  onObject(o) {
    if (o.status !== null && o.status !== 0) return;
    if (o.group < this.group) return;
    this.group = o.group;
    this.stats.received++;
    this.stats.bytes += o.payload?.length ?? 0;
    let frame;
    try {
      frame = unpackFrame(o.payload);
    } catch {
      this.stats.dropped++;
      return;
    }
    if (frame.config) this.ensureDecoder(frame.config);
    if (!this.decoder || this.decoder.state !== "configured") return;
    if (this.decoder.decodeQueueSize > 20) {
      this.stats.dropped++;
      return;
    }
    this.playout.arrived(frame.timestamp);
    this.decoder.decode(new EncodedAudioChunk({ type: "key", timestamp: frame.timestamp, data: frame.data }));
  }

  ensureDecoder(config) {
    const key = JSON.stringify(config);
    if (this.decoder && this.decoder.state === "configured" && this.configKey === key) return;
    if (this.decoder && this.decoder.state !== "closed") this.decoder.close();
    this.configKey = key;
    this.stats.codec = config.codec;
    this.decoder = new AudioDecoder({
      output: (data) => this.schedule(data),
      error: (e) => {
        console.error("audio decoder", e);
        this.configKey = null;
        this.decodeErrors = (this.decodeErrors ?? 0) + 1;
        if (this.stats.decoded === 0 && this.decodeErrors === 3) {
          this.onerror?.(new Error(`This browser could not decode the Opus audio: ${e.message}`));
        }
      },
    });
    try {
      const c = { codec: config.codec, sampleRate: config.sampleRate, numberOfChannels: config.numberOfChannels };
      if (config.description) c.description = fromBase64(config.description);
      this.decoder.configure(c);
    } catch (e) {
      this.configKey = null;
      this.onerror?.(new Error(`This browser cannot play Opus audio: ${e.message}`));
    }
  }

  schedule(data) {
    this.decodeErrors = 0;
    this.stats.decoded++;
    try {
      const frames = data.numberOfFrames;
      const buffer = this.ctx.createBuffer(data.numberOfChannels, frames, data.sampleRate);
      const plane = new Float32Array(frames);
      for (let c = 0; c < data.numberOfChannels; c++) {
        data.copyTo(plane, { planeIndex: c, format: "f32-planar" });
        for (let i = 0; i < frames; i++) {
          const v = Math.abs(plane[i]);
          if (v > this.stats.peak) this.stats.peak = v;
        }
        buffer.copyToChannel(plane, c);
      }
      if (this.ctx.state !== "running") return; // held back until a click
      const now = this.ctx.currentTime;
      let when = now + (this.playout.due(data.timestamp) - nowMicros()) / 1e6;
      // Butt packets together when they are about on time, so there are no clicks.
      if (Math.abs(when - this.next) < 0.04) when = this.next;
      if (when < now + 0.005) {
        this.stats.late++;
        return;
      }
      const source = this.ctx.createBufferSource();
      source.buffer = buffer;
      source.connect(this.gain);
      source.start(when);
      this.next = when + buffer.duration;
      this.stats.played++;
      this.stats.delayMs = Math.round((nowMicros() - data.timestamp) / 1000 + (when - now) * 1000);
      this.playout.lastAudio = this.playout.now();
    } finally {
      data.close();
    }
  }

  async stop() {
    await this.subscription?.unsubscribe();
    if (this.decoder && this.decoder.state !== "closed") this.decoder.close();
    await this.ctx.close().catch(() => {});
  }
}
