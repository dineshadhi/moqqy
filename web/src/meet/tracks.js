// Tracks: your own camera, microphone and screen (LocalTrack), and other
// people's (RemoteTrack).
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { Emitter } from "./emitter.js";

/** Which device a track kind comes from. */
export const SOURCE = Object.freeze({ audio: "microphone", video: "camera", screen: "screen" });

/**
 * One of your own tracks: "audio" (microphone), "video" (camera) or
 * "screen". It exists while the device is open, published or not.
 */
export class LocalTrack {
  constructor(kind, mediaStreamTrack, { owned = false, media } = {}) {
    this.kind = kind;
    this.source = SOURCE[kind];
    this.mediaStreamTrack = mediaStreamTrack;
    /** Whether the Room opened the device, and so stops it when done with it. */
    this.owned = owned;
    /** The run number while published: the first group id of this run of the track. */
    this.run = null;
    /** Whether others can subscribe to it now. */
    this.published = false;
    this.publisher = null;
    this.element = null;
    this.media = media;
  }

  /** Encoder statistics while published (frames, bytes, codec, size, ...), else null. */
  get stats() {
    return this.publisher?.stats ?? null;
  }

  /**
   * For camera and screen: a muted, inline <video> showing your own
   * picture, as a preview. Pass an element to use it instead of a new one.
   */
  attach(element = null) {
    if (this.kind === "audio") throw new TypeError("An audio track has no picture to attach.");
    const video = element ?? this.element ?? this.media.createVideo();
    video.muted = true;
    video.playsInline = true;
    video.autoplay = true;
    video.srcObject = new MediaStream([this.mediaStreamTrack]);
    this.element = video;
    video.play?.().catch?.(() => {});
    return video;
  }

  /** Stops showing the preview and takes the element out of the page. */
  detach() {
    if (!this.element) return;
    this.element.srcObject = null;
    this.element.remove?.();
    this.element = null;
  }

  /** Releases the device, if the Room opened it. */
  stop() {
    this.detach();
    if (this.owned) this.mediaStreamTrack.stop();
  }
}

/**
 * Someone else's track of one kind. The same object lasts while they are
 * in the room: when they turn their camera off and on, the track goes
 * "off" and then is published again as a new run, into the same canvas, so
 * attaching it once is enough.
 *
 * States: "off" (not published), "subscribing" (published, no picture or
 * sound yet), "live" (playing).
 *
 * Events: published (run), started, unpublished, stats.
 */
export class RemoteTrack extends Emitter {
  constructor(kind, participant, media) {
    super();
    this.kind = kind;
    this.source = SOURCE[kind];
    this.participant = participant;
    this.run = null;
    this.state = "off";
    this.player = null;
    this.media = media;
    this.canvas = null;
    this.#muted = false;
    this.#volume = 1;
  }

  #muted;
  #volume;

  get published() {
    return this.run !== null;
  }

  /** Decoder statistics while subscribed (frames, fps, delay, codec, ...), else null. */
  get stats() {
    return this.player?.stats ?? null;
  }

  /**
   * For camera and screen: the <canvas> the pictures are drawn into.
   * Appends it to `parent` if given. The canvas takes the video's size;
   * size it on the page with CSS (object-fit works).
   */
  attach(parent = null) {
    if (this.kind === "audio") throw new TypeError("Audio plays by itself; it has no element to attach.");
    this.canvas ??= this.media.createCanvas();
    if (parent) parent.append(this.canvas);
    return this.canvas;
  }

  /** Takes the canvas out of the page. Pictures keep being decoded while published. */
  detach() {
    this.canvas?.remove?.();
  }

  /** For audio: silence this person on your side only. */
  get muted() {
    return this.#muted;
  }

  set muted(muted) {
    this.#muted = !!muted;
    this.applyVolume();
  }

  /** For audio: 0 to 1, on your side only. */
  get volume() {
    return this.#volume;
  }

  set volume(volume) {
    this.#volume = Math.min(1, Math.max(0, Number(volume) || 0));
    this.applyVolume();
  }

  applyVolume() {
    const gain = this.player?.gain?.gain;
    if (gain) gain.value = this.#muted ? 0 : this.#volume;
  }

  setState(state) {
    if (this.state === state) return;
    this.state = state;
    if (state === "live") this.emit("started");
  }
}
