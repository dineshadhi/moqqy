// People in a room: you (LocalParticipant) and everyone else
// (RemoteParticipant).
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { Emitter } from "./emitter.js";
import { TRACKS } from "./protocol.js";
import { RemoteTrack } from "./tracks.js";

/**
 * What both kinds share. `isMicrophoneEnabled` and `isCameraEnabled` are
 * what the person shows: a microphone can be published and muted.
 *
 * Events: updated (changed: string[]).
 */
export class Participant extends Emitter {
  constructor(info = {}) {
    super();
    this.id = info.id ?? null;
    this.name = info.name ?? "";
    this.metadata = info.metadata ?? {};
    this.handRaised = !!info.hand;
    this.isMicrophoneEnabled = !!info.mic;
    this.isCameraEnabled = !!info.cam;
    this.joinedAt = info.joinedAt ?? null;
    /** Track runs the room lists for this person: { audio, video, screen }. */
    this.media = info.media ?? {};
    /**
     * Their media connection to the relay, as they last reported it: "off",
     * "connecting", "connected", "reconnecting", "failed" or "unsupported";
     * null for an older client that does not say. Someone who is in the
     * room but not "connected" can be heard and seen by nobody.
     */
    this.mediaState = info.mediaState ?? null;
    /**
     * Their connection to the room dropped and they may be back soon (a
     * network change, say). They stay listed for the grace time, then leave.
     */
    this.isAway = !!info.away;
  }

  get isScreenShareEnabled() {
    return !!this.media.screen;
  }

  /** Applies room info; returns which public fields changed. */
  apply(info) {
    const changed = [];
    const set = (field, value) => {
      if (JSON.stringify(this[field]) === JSON.stringify(value)) return;
      this[field] = value;
      changed.push(field);
    };
    if (info.id !== undefined) set("id", info.id);
    if (info.name !== undefined) set("name", info.name);
    if (info.metadata !== undefined) set("metadata", info.metadata ?? {});
    if (info.hand !== undefined) set("handRaised", !!info.hand);
    if (info.mic !== undefined) set("isMicrophoneEnabled", !!info.mic);
    if (info.cam !== undefined) set("isCameraEnabled", !!info.cam);
    if (info.joinedAt !== undefined) set("joinedAt", info.joinedAt);
    if (info.media !== undefined) set("media", info.media ?? {});
    if (info.mediaState !== undefined) set("mediaState", info.mediaState ?? null);
    if (info.away !== undefined) set("isAway", !!info.away);
    return changed;
  }
}

/** Someone else in the room. Their tracks are always there, "off" while not published. */
export class RemoteParticipant extends Participant {
  constructor(info, media) {
    super(info);
    this.isLocal = false;
    /** kind -> RemoteTrack, for audio, video and screen. */
    this.tracks = new Map(TRACKS.map((kind) => [kind, new RemoteTrack(kind, this, media)]));
    this.playout = media.Playout ? new media.Playout() : null;
  }

  get audioTrack() {
    return this.tracks.get("audio");
  }

  get videoTrack() {
    return this.tracks.get("video");
  }

  get screenTrack() {
    return this.tracks.get("screen");
  }
}

/**
 * You. Turn devices on and off here; the Room publishes what is on once
 * its media connection is up, and again after any reconnect.
 */
export class LocalParticipant extends Participant {
  constructor(room, info) {
    super(info);
    this.isLocal = true;
    this.room = room;
    /** kind -> LocalTrack, for the devices that are open. */
    this.tracks = new Map();
  }

  get audioTrack() {
    return this.tracks.get("audio") ?? null;
  }

  get videoTrack() {
    return this.tracks.get("video") ?? null;
  }

  get screenTrack() {
    return this.tracks.get("screen") ?? null;
  }

  get isScreenShareEnabled() {
    return this.tracks.has("screen");
  }

  /**
   * Turns the microphone on or off. Off keeps the track published and sends
   * silence, so turning it back on is instant; use unpublishTrack("audio")
   * to release the device. Options: deviceId, or track (your own
   * MediaStreamTrack).
   */
  setMicrophoneEnabled(enabled, options) {
    return this.room._setMicrophone(enabled, options);
  }

  /** Turns the camera on or off. Off ends the video track, so the camera light goes off. Options: deviceId, or track. */
  setCameraEnabled(enabled, options) {
    return this.room._setCamera(enabled, options);
  }

  /** Starts or stops sharing a screen. Options: track (your own MediaStreamTrack). */
  setScreenShareEnabled(enabled, options) {
    return this.room._setScreen(enabled, options);
  }

  /** Publishes your own MediaStreamTrack as "audio", "video" or "screen", in place of any there. */
  publishTrack(kind, mediaStreamTrack) {
    return this.room._publishTrack(kind, mediaStreamTrack, { owned: false });
  }

  /** Stops publishing a kind and releases its device if the Room opened it. */
  unpublishTrack(kind) {
    return this.room._unpublishTrack(kind);
  }

  /** Moves the camera to another device, keeping it on. */
  switchCamera(deviceId) {
    return this.room._switchDevice("video", deviceId);
  }

  /** Moves the microphone to another device, keeping its mute. */
  switchMicrophone(deviceId) {
    return this.room._switchDevice("audio", deviceId);
  }

  setName(name) {
    return this.room._updateSelf({ name: String(name ?? "") });
  }

  /** App data shown to everyone: a JSON object of at most 1 KB. */
  setMetadata(metadata) {
    return this.room._updateSelf({ metadata });
  }

  setHandRaised(raised) {
    return this.room._updateSelf({ hand: !!raised });
  }
}
