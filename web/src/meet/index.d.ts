// Types for moqqy meet (web/src/meet/index.js): video calls in the
// browser over Media over QUIC.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

// --- Events --------------------------------------------------------------

type Listener<A extends unknown[]> = (...args: A) => void;

/** A small event emitter. `on` returns a function that removes the listener. */
export class Emitter<Events extends Record<string, unknown[]> = Record<string, unknown[]>> {
  on<E extends keyof Events & string>(event: E, listener: Listener<Events[E]>): () => void;
  once<E extends keyof Events & string>(event: E, listener: Listener<Events[E]>): () => void;
  off<E extends keyof Events & string>(event: E, listener: Listener<Events[E]>): void;
  emit<E extends keyof Events & string>(event: E, ...args: Events[E]): void;
  removeAllListeners(event?: keyof Events & string): void;
}

// --- Protocol ------------------------------------------------------------

export type TrackKind = "audio" | "video" | "screen";
export type TrackSource = "microphone" | "camera" | "screen";
export const TRACKS: readonly TrackKind[];
export const PROTOCOL_VERSION: number;
export const LIMITS: Readonly<{
  name: number;
  text: number;
  message: number;
  metadata: number;
  signal: number;
  keepChat: number;
  sendChat: number;
}>;
export const CloseCodes: Readonly<{ NOT_FOUND: 4404; FORBIDDEN: 4403; REMOVED: 4410; FULL: 4429 }>;

/** Why a call ended. */
export type EndReason = "left" | "not-found" | "forbidden" | "removed" | "full" | "replaced" | "closed-by-server" | "unreachable";
export type ConnectionState = "idle" | "connecting" | "connected" | "reconnecting" | "disconnected";
/** "failed": the relay could not be reached (the Room keeps trying). */
export type MediaState = "off" | "connecting" | "connected" | "reconnecting" | "failed" | "unsupported";

/** App data shown to everyone: a JSON object of at most 1 KB. */
export type Metadata = Record<string, unknown>;

/** Track runs the room lists for a person: each is the run number of a published track. */
export type MediaRuns = Partial<Record<TrackKind, number>>;

/** A chat line. join and leave lines are said by the room. */
export interface ChatMessage {
  id: number;
  at: number;
  kind: "text" | "join" | "leave";
  from: string;
  name: string;
  text: string;
}

// --- Meeting codes -------------------------------------------------------

export const CODE_LETTERS: string;
export const CODE_PATTERN: RegExp;
/** A new meeting code like "kfr-tmb-wad". */
export function meetingCode(random?: (n: number) => number): string;
/** A meeting code from what someone typed or pasted (a link, capitals, no dashes), or null. */
export function parseCode(input: string): string | null;

/** A WebSocket URL from a ws, wss, http or https URL, relative to `base`. */
export function socketUrl(url: string | URL, base?: string | URL): string;

// --- Devices -------------------------------------------------------------

interface OpenOptions {
  deviceId?: string;
  constraints?: MediaTrackConstraints;
  mediaDevices?: MediaDevices;
}
export const CAMERA_CONSTRAINTS: Readonly<MediaTrackConstraints>;
export const MICROPHONE_CONSTRAINTS: Readonly<MediaTrackConstraints>;
export const SCREEN_CONSTRAINTS: Readonly<MediaTrackConstraints>;
export function openCamera(options?: OpenOptions): Promise<MediaStreamTrack>;
export function openMicrophone(options?: OpenOptions): Promise<MediaStreamTrack>;
export function openScreen(options?: Omit<OpenOptions, "deviceId">): Promise<MediaStreamTrack>;
export function listDevices(options?: { mediaDevices?: MediaDevices }): Promise<{
  cameras: MediaDeviceInfo[];
  microphones: MediaDeviceInfo[];
  speakers: MediaDeviceInfo[];
}>;

// --- Media ---------------------------------------------------------------

export interface VideoEncoding {
  maxWidth: number;
  maxHeight: number;
  fps: number;
  bitrate: number;
  keyframeInterval: number;
}
export interface AudioEncoding {
  bitrate: number;
}
export const CAMERA_ENCODING: Readonly<VideoEncoding>;
export const SCREEN_ENCODING: Readonly<VideoEncoding>;
export const AUDIO_ENCODING: Readonly<AudioEncoding>;

/** moqqy's media building blocks; a Room's `media` option replaces any of them. */
export interface MediaBlocks {
  connect(url: string, options?: unknown): Promise<unknown>;
  VideoPublisher: new (...args: any[]) => unknown;
  AudioPublisher: new (...args: any[]) => unknown;
  VideoPlayer: new (...args: any[]) => unknown;
  AudioPlayer: new (...args: any[]) => unknown;
  Playout: new (...args: any[]) => unknown;
  createCanvas(): HTMLCanvasElement;
  createVideo(): HTMLVideoElement;
}
export const defaultMedia: Readonly<MediaBlocks>;
/** Whether this browser can send and receive media (WebTransport, WebCodecs, Web Audio). */
export function isMediaSupported(globalObject?: object): boolean;

// --- Tracks --------------------------------------------------------------

/** One of your own tracks, while its device is open. */
export class LocalTrack {
  readonly kind: TrackKind;
  readonly source: TrackSource;
  readonly mediaStreamTrack: MediaStreamTrack;
  /** Whether the Room opened the device, and so stops it when done. */
  readonly owned: boolean;
  /** The run number while published. */
  readonly run: number | null;
  readonly published: boolean;
  /** Encoder statistics while published. */
  readonly stats: Record<string, unknown> | null;
  /** Camera and screen: a muted inline <video> preview. */
  attach(element?: HTMLVideoElement | null): HTMLVideoElement;
  detach(): void;
  stop(): void;
}

export type RemoteTrackState = "off" | "subscribing" | "live";

/** Someone else's track of one kind. The same object lasts while they are in the room. */
export class RemoteTrack extends Emitter<{ published: [run: number]; started: []; unpublished: []; stats: [stats: unknown] }> {
  readonly kind: TrackKind;
  readonly source: TrackSource;
  readonly participant: RemoteParticipant;
  readonly run: number | null;
  readonly state: RemoteTrackState;
  readonly published: boolean;
  /** Decoder statistics while subscribed. */
  readonly stats: Record<string, unknown> | null;
  /** Camera and screen: the canvas the pictures are drawn into, appended to `parent` if given. */
  attach(parent?: Element | null): HTMLCanvasElement;
  detach(): void;
  /** Audio: silence this person on your side only. */
  muted: boolean;
  /** Audio: 0 to 1, on your side only. */
  volume: number;
}

// --- Participants --------------------------------------------------------

export type ParticipantField =
  | "id"
  | "name"
  | "metadata"
  | "handRaised"
  | "isMicrophoneEnabled"
  | "isCameraEnabled"
  | "joinedAt"
  | "media"
  | "mediaState"
  | "isAway";

export class Participant extends Emitter<{ updated: [changed: ParticipantField[]] }> {
  readonly id: string | null;
  readonly name: string;
  readonly metadata: Metadata;
  readonly handRaised: boolean;
  readonly isMicrophoneEnabled: boolean;
  readonly isCameraEnabled: boolean;
  readonly isScreenShareEnabled: boolean;
  readonly joinedAt: number | null;
  readonly media: MediaRuns;
  /**
   * Their media connection to the relay, as they last reported it; null from
   * an older client. Anything but "connected" means nobody sees or hears them.
   */
  readonly mediaState: MediaState | null;
  /** Their room connection dropped; they stay listed for the grace time in case they come back. */
  readonly isAway: boolean;
}

export class RemoteParticipant extends Participant {
  readonly isLocal: false;
  readonly tracks: ReadonlyMap<TrackKind, RemoteTrack>;
  readonly audioTrack: RemoteTrack;
  readonly videoTrack: RemoteTrack;
  readonly screenTrack: RemoteTrack;
}

export interface DeviceOptions {
  deviceId?: string;
  /** Your own MediaStreamTrack, in place of opening a device. */
  track?: MediaStreamTrack;
}

export class LocalParticipant extends Participant {
  readonly isLocal: true;
  readonly tracks: ReadonlyMap<TrackKind, LocalTrack>;
  readonly audioTrack: LocalTrack | null;
  readonly videoTrack: LocalTrack | null;
  readonly screenTrack: LocalTrack | null;
  setMicrophoneEnabled(enabled: boolean, options?: DeviceOptions): Promise<void>;
  setCameraEnabled(enabled: boolean, options?: DeviceOptions): Promise<void>;
  setScreenShareEnabled(enabled: boolean, options?: Omit<DeviceOptions, "deviceId">): Promise<void>;
  publishTrack(kind: TrackKind, mediaStreamTrack: MediaStreamTrack): Promise<void>;
  unpublishTrack(kind: TrackKind): Promise<void>;
  switchCamera(deviceId: string): Promise<void>;
  switchMicrophone(deviceId: string): Promise<void>;
  setName(name: string): void;
  setMetadata(metadata: Metadata): void;
  setHandRaised(raised: boolean): void;
}

// --- Room ----------------------------------------------------------------

export class MeetError extends Error {
  readonly name: "MeetError";
  /** An EndReason from join(), or "media", "track", "subscribe", "device" or a server error code. */
  readonly reason: string;
  constructor(reason: string, message: string, cause?: unknown);
}

export interface RoomOptions {
  /** The room's WebSocket URL (ws, wss, http or https; relative to the page is fine). */
  url: string | URL;
  name?: string;
  metadata?: Metadata;
  camera?: Partial<VideoEncoding>;
  screen?: Partial<VideoEncoding>;
  audio?: Partial<AudioEncoding>;
  /** Failed connects in a row before giving up on joining (default 12). */
  maxReconnects?: number;
  /** Once in the call, how long to keep reconnecting while the browser is online before giving up (default 600000 ms; offline time never counts). */
  reconnectForMs?: number;
  /** Deadline for media connect/namespace/publisher startup (default 15000 ms). */
  mediaConnectTimeoutMs?: number;
  /** Restart if expected remote audio/camera media stops arriving (default 15000 ms). */
  mediaStallTimeoutMs?: number;
  media?: Partial<MediaBlocks>;
  /** A session from openRelaySession(), used for media if it went to this room's relay and is still open. */
  relaySession?: RelaySession;
  WebSocket?: typeof WebSocket;
  mediaDevices?: MediaDevices;
}

/** A relay session opened before joining, by openRelaySession(). */
export interface RelaySession {
  readonly url: string;
  /** "open" once the session is up; "failed" if it could not be opened; "closed" once it ended. */
  readonly state: "connecting" | "open" | "failed" | "closed";
  readonly error: unknown;
  /** Settles when the session is up, or rejects when it could not be opened. */
  readonly ready: Promise<unknown>;
  /** Whether a Room took it. */
  readonly used: boolean;
  /** Closes the session, unless a Room has taken it. */
  close(): void;
}

/**
 * Opens a MoQ session to the call's relay before joining: a real check that
 * the relay can be reached, which a Room then uses as its `relaySession`.
 */
export function openRelaySession(url: string, options?: { media?: Partial<MediaBlocks>; timeoutMs?: number }): RelaySession;

export interface RoomEvents extends Record<string, unknown[]> {
  connectionStateChanged: [state: ConnectionState];
  disconnected: [reason: EndReason];
  mediaStateChanged: [state: MediaState];
  participantJoined: [participant: RemoteParticipant];
  participantLeft: [participant: RemoteParticipant];
  participantUpdated: [participant: RemoteParticipant, changed: ParticipantField[]];
  trackPublished: [track: RemoteTrack, participant: RemoteParticipant];
  trackStarted: [track: RemoteTrack, participant: RemoteParticipant];
  trackUnpublished: [track: RemoteTrack, participant: RemoteParticipant];
  localTrackPublished: [track: LocalTrack];
  localTrackUnpublished: [track: LocalTrack];
  message: [message: ChatMessage];
  signal: [data: unknown, participant: RemoteParticipant | null];
  error: [error: MeetError | Error];
}

/** One video call, from one person's side. */
export class Room extends Emitter<RoomEvents> {
  constructor(options: RoomOptions);
  readonly localParticipant: LocalParticipant;
  readonly participants: ReadonlyMap<string, RemoteParticipant>;
  /** The chat, oldest first. */
  readonly messages: readonly ChatMessage[];
  readonly roomId: string | null;
  /** The room's media namespace, like "moqqy/meet/kfr-tmb-wad". */
  readonly namespace: string | null;
  /** Your own media namespace, like "moqqy/meet/kfr-tmb-wad/<id>". */
  readonly prefix: string | null;
  /** The MoQ relay URL the server gave, or null for chat only. */
  readonly relay: string | null;
  readonly connectionState: ConnectionState;
  readonly mediaState: MediaState;
  /** Failed media connects in a row; 0 once one works. */
  readonly mediaFailures: number;
  /** Why the last media connect failed, or null once one works. */
  readonly mediaError: MeetError | null;
  readonly mediaSupported: boolean;
  /** Whether the browser is holding back sound until a click (see startAudio). */
  readonly audioBlocked: boolean;
  /** Joins the room. Rejects with a MeetError whose reason is an EndReason. */
  join(): Promise<void>;
  /** Leaves and releases the devices the Room opened. */
  leave(): Promise<void>;
  /** Sends a chat line. Returns whether it was sent. */
  sendMessage(text: string): boolean;
  /** Sends app data (JSON, at most 4 KB) to everyone else, or to one person. Not kept. */
  sendSignal(data: unknown, options?: { to?: string | RemoteParticipant }): boolean;
  /** Starts sound after a click, where the browser blocks it until then. */
  startAudio(): Promise<void>;
  /** Times media connected again after it had connected in this call. */
  readonly mediaReconnects: number;
  /**
   * The relay connection, what you send and what you receive from each
   * person. Rates are since the previous call (null on the first), so call
   * it about once a second.
   */
  getStats(): Promise<RoomStats>;
}

/** The relay connection, in Room.getStats(). Times in ms, rates per second, sendRate in bits per second. */
export interface ConnectionStats {
  state: MediaState;
  relayUrl: string | null;
  relayHost: string | null;
  draft: string;
  transport: "WebTransport" | null;
  relaySoftware: string | null;
  connectedForMs: number | null;
  reconnects: number;
  rttMs: number | null;
  minRttMs: number | null;
  packetsSent: number | null;
  packetsLost: number | null;
  /** Lost over sent packets since the connection opened. */
  lossRate: number | null;
  /** Lost over sent packets since the previous getStats(). */
  recentLossRate: number | null;
  sendRate: number | null;
  queuedBytes: number | null;
  droppedGroups: number | null;
}

/** One track you send, in Room.getStats(). bitrate in bits per second. */
export interface SendStats {
  codec: string | null;
  width: number | null;
  height: number | null;
  fps: number | null;
  bitrate: number | null;
  frames: number | null;
  /** Frames skipped before encoding because the encoder was behind. */
  dropped: number | null;
  droppedPerSecond: number | null;
  /** Frames waiting in the encoder. */
  encodeQueue: number | null;
}

/** One track you receive, in Room.getStats(). */
export interface ReceiveStats {
  state: string;
  codec: string | null;
  width: number | null;
  height: number | null;
  fps: number | null;
  bitrate: number | null;
  /** Capture to screen or speaker, by the sender's and this device's clocks. */
  delayMs: number | null;
  lateGroups: number | null;
  skippedGroups: number | null;
  /** Audio packets that came too late to play. */
  late: number | null;
  dropped: number | null;
  freezes: number | null;
  freezeMs: number | null;
  buffered: number | null;
}

export interface RoomStats {
  at: number;
  connection: ConnectionStats;
  send: Partial<Record<TrackKind, SendStats>>;
  receive: { id: string; name: string; tracks: Partial<Record<TrackKind, ReceiveStats>> }[];
}

/** Where a relay on Cloudflare meets this browser, from findRelayLocation(). */
export interface RelayLocation {
  /** The data center's airport code, like "MAA". */
  colo: string;
  city: string | null;
  /** "MAA, Chennai", or the code alone. */
  name: string;
  /** "relay": asked the relay's host; "page": asked this page's host, a likely match only. */
  source: "relay" | "page";
}

/** Cities of Cloudflare data centers, by airport code. */
export const COLO_CITIES: Readonly<Record<string, string>>;
export function coloName(colo: string | null | undefined): string | null;
export function parseTrace(text: string): string | null;
export function coloFromRay(ray: string | null | undefined): string | null;
/** Asks the relay's host (then the page's) for Cloudflare's /cdn-cgi/trace: a separate request from the call. */
export function findRelayLocation(
  relayUrl: string,
  options?: { fetch?: typeof fetch; pageOrigin?: string | null; timeoutMs?: number },
): Promise<RelayLocation | null>;

/** A round trip to the relay's host over HTTP, in ms: for browsers that report none for the call. */
export function timeRelay(relayUrl: string, options?: { fetch?: typeof fetch; now?: () => number; timeoutMs?: number }): Promise<number | null>;

/** Per-second rates of running counters between two looks. */
export class RateMeter {
  constructor(options?: { minIntervalMs?: number });
  rates<K extends string>(key: object, counters: Record<K, number | null | undefined>, now?: number): Record<K, number | null>;
}
