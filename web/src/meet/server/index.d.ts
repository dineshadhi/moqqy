// Types for moqqy meet's server (server/index.js): the room logic with no I/O of its own, and
// an in-memory server built on it.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

export {
  CODE_LETTERS,
  CODE_PATTERN,
  meetingCode,
  parseCode,
  CloseCodes,
  LIMITS,
  PROTOCOL_VERSION,
  TRACKS,
  ChatMessage,
  Metadata,
  MediaRuns,
  MediaState,
} from "../index.js";
import type { ChatMessage, MediaRuns, MediaState, Metadata } from "../index.js";

export function cleanName(value: unknown): string;
export function cleanText(value: unknown): string;
export function cleanMedia(value: unknown): MediaRuns;
export function cleanMetadata(value: unknown): Metadata;

export interface RoomOptions {
  /** Media namespaces start with this, then the room id, then each person's id (default "moqqy/meet"). */
  namespacePrefix?: string;
  /** People in a room at once; 0 for no limit (default 0). */
  maxParticipants?: number;
  /**
   * Someone whose connection drops stays listed as away this long, and
   * "left" shows in the chat only if they are not back by then (default 15 s).
   */
  leaveGraceMs?: number;
  /** Chat is cleared this long after the last person leaves (default 24 h). */
  chatKeptMs?: number;
  /** A room nobody has joined for this long is deleted (default 30 days). */
  roomKeptMs?: number;
  /**
   * Token buckets per person (and, for roomChat, per room), as
   * [burst, ms per token]; null turns one off. Going over gets an error
   * with code "rate-limited" and the message is dropped.
   */
  rateLimits?: {
    chat?: [number, number] | null;
    update?: [number, number] | null;
    signal?: [number, number] | null;
    roomChat?: [number, number] | null;
  };
  /**
   * Give everyone a media key in the welcome, so media is encrypted end to
   * end; removing someone changes it (default true).
   */
  encryptMedia?: boolean;
}
export const DEFAULTS: Readonly<Required<RoomOptions>>;

/** Key-value storage with one alarm: the shape of a Durable Object's storage. */
export interface RoomStorage {
  get(key: string): Promise<any>;
  put(key: string, value: unknown): Promise<void>;
  delete(keys: string | string[]): Promise<unknown>;
  list(options?: { prefix?: string; reverse?: boolean; limit?: number }): Promise<Map<string, any>>;
  deleteAll(): Promise<void>;
  setAlarm(at: number): Promise<void>;
  deleteAlarm(): Promise<void>;
}

/** What a room keeps about one connection. */
export interface ConnectionState {
  id: string | null;
  relay: string | null;
  identity: { name?: string; metadata?: Metadata } | null;
  [key: string]: unknown;
}

/** The room's connections, however they are held. */
export interface RoomHost<Conn> {
  connections(): Iterable<Conn>;
  getState(conn: Conn): ConnectionState | null;
  setState(conn: Conn, state: ConnectionState): void;
  send(conn: Conn, text: string): void;
  close(conn: Conn, code: number, reason: string): void;
}

/** A person as everyone else sees them. */
export interface PublicPeer {
  id: string;
  name: string;
  mic: boolean;
  cam: boolean;
  hand: boolean;
  media: MediaRuns;
  /** Their media connection to the relay, as they report it; null from an older client. */
  mediaState: MediaState | null;
  metadata: Metadata;
  joinedAt: number;
}
export function publicPeer(state: ConnectionState): PublicPeer;

export interface RoomInfo {
  exists: boolean;
  count?: number;
  people?: string[];
}

/** One room's logic. Pass events in; it answers through storage and host. */
export class RoomCore<Conn = unknown> {
  constructor(init: { storage: RoomStorage; host: RoomHost<Conn>; options?: RoomOptions; now?: () => number });
  readonly options: Required<RoomOptions>;
  exists(): Promise<boolean>;
  /** Makes the room. False if it was already there. */
  create(roomId: string): Promise<boolean>;
  roomId(): Promise<string>;
  namespace(): Promise<string>;
  info(): Promise<RoomInfo>;
  /** A new connection; closes it with 4404 if the room does not exist. */
  open(conn: Conn, init?: { relay?: string | null; identity?: { name?: string; metadata?: Metadata } | null }): Promise<boolean>;
  /** A text message from a connection. */
  message(conn: Conn, data: unknown): Promise<void>;
  /**
   * A connection closed or failed, with its WebSocket close code if known.
   * Unless the code is 1000 or a 44xx refusal, others see the person as
   * away for leaveGraceMs, in case they come back.
   */
  closed(conn: Conn, code?: number): Promise<void>;
  /** People away within the grace time (for a welcome), except `except`. */
  away(except?: string | null): Promise<(PublicPeer & { away: true; graceMs: number })[]>;
  /** Takes a person out; their client does not reconnect, and everyone else gets a new media key. */
  remove(id: string, reason?: string): boolean;
  /** After remove(): settles once everyone else has the new media key. */
  readonly keyChange?: Promise<void>;
  /** The room's media key, made on first use; null when encryptMedia is off. */
  mediaKey(): Promise<{ epoch: number; key: string } | null>;
  /** Makes a new media key and sends it to everyone but `except`. */
  rotateMediaKey(except?: Conn | null): Promise<{ epoch: number; key: string } | null>;
  recentChat(): Promise<ChatMessage[]>;
  say(kind: ChatMessage["kind"], from: string, name: string, text?: string): Promise<void>;
  clearChat(): Promise<void>;
  /** Runs when the storage alarm fires. */
  alarm(): Promise<void>;
}

/** RoomStorage in memory. */
export class MemoryStorage implements RoomStorage {
  /** When the alarm is set for, or null. */
  alarmAt: number | null;
  get(key: string): Promise<any>;
  put(key: string, value: unknown): Promise<void>;
  delete(keys: string | string[]): Promise<unknown>;
  list(options?: { prefix?: string; reverse?: boolean; limit?: number }): Promise<Map<string, any>>;
  deleteAll(): Promise<void>;
  setAlarm(at: number): Promise<void>;
  deleteAlarm(): Promise<void>;
  getAlarm(): Promise<number | null>;
}

/** Anything with send and close, like a WebSocket from the ws package. */
export interface SocketLike {
  send(text: string): void;
  close(code?: number, reason?: string): void;
}

/** One room in memory. */
export class MemoryRoom<Conn extends SocketLike = SocketLike> {
  constructor(init?: { options?: RoomOptions; now?: () => number });
  readonly storage: MemoryStorage;
  readonly core: RoomCore<Conn>;
  open(conn: Conn, init?: { relay?: string | null; identity?: { name?: string; metadata?: Metadata } | null }): Promise<boolean>;
  message(conn: Conn, data: unknown): Promise<void>;
  /** The connection closed; pass its close code where known (see RoomCore.closed). */
  closed(conn: Conn, code?: number): Promise<void>;
  /** Runs the alarm if it is due at `now`; call it from a timer. */
  tick(now?: number): Promise<void>;
}

/** Many rooms in memory, by id. */
export class MemoryServer<Conn extends SocketLike = SocketLike> {
  constructor(init?: { options?: RoomOptions; now?: () => number; roomIdPattern?: RegExp });
  readonly rooms: Map<string, MemoryRoom<Conn>>;
  room(id: string): MemoryRoom<Conn>;
  /** Makes a room with a new meeting code, or with `id`. Null if `id` is taken. */
  create(id?: string | null): Promise<string | null>;
}
