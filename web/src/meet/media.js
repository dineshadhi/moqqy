// What the Room uses from moqqy's browser client (../index.js): the MoQ session, the WebCodecs video and
// Opus audio publishers and players, and the playout clock that keeps a
// person's pictures in step with their sound.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { AudioPlayer, AudioPublisher, MoqSession, Playout, VideoPlayer, VideoPublisher } from "../index.js";

/** The media building blocks. A Room takes a `media` option with any of these replaced. */
export const defaultMedia = Object.freeze({
  connect: (url, options) => MoqSession.connect(url, options),
  VideoPublisher,
  AudioPublisher,
  VideoPlayer,
  AudioPlayer,
  Playout,
  createCanvas: () => document.createElement("canvas"),
  createVideo: () => document.createElement("video"),
});

/** Encoder settings moqqy.com/meet uses. */
export const CAMERA_ENCODING = Object.freeze({ maxWidth: 960, maxHeight: 540, fps: 30, bitrate: 900_000, keyframeInterval: 2000 });
export const SCREEN_ENCODING = Object.freeze({ maxWidth: 1920, maxHeight: 1080, fps: 15, bitrate: 2_000_000, keyframeInterval: 3000 });
export const AUDIO_ENCODING = Object.freeze({ bitrate: 64_000 });

/**
 * Whether this browser can send and receive media: WebTransport, WebCodecs
 * and Web Audio. Without them a Room still joins, with chat and the people
 * list but no pictures or sound.
 */
export function isMediaSupported(g = globalThis) {
  return (
    typeof g.WebTransport === "function" &&
    typeof g.VideoEncoder === "function" &&
    typeof g.VideoDecoder === "function" &&
    typeof g.AudioDecoder === "function" &&
    typeof g.AudioContext === "function"
  );
}
