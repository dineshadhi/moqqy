// Types for moqqy meet on Cloudflare (server/cloudflare.js): rooms as Durable Objects, and the
// Worker's routes.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import type { Metadata } from "../index.js";
import type { RoomOptions } from "./index.js";

// Structural stand-ins for the Workers types, so this file needs no
// @cloudflare/workers-types; the real ones fit.
interface DurableObjectNamespaceLike {
  idFromName(name: string): unknown;
  get(id: any): { fetch(request: Request | string, init?: RequestInit): Promise<Response> };
}
interface DurableObjectStateLike {
  storage: unknown;
  getWebSockets(): unknown[];
  acceptWebSocket(ws: unknown): void;
  setWebSocketAutoResponse(pair: unknown): void;
}

/** A Durable Object class for rooms. */
export interface MeetRoomClass {
  new (ctx: DurableObjectStateLike | any, env: unknown): {
    fetch(request: Request): Promise<Response>;
    webSocketMessage(ws: unknown, data: string | ArrayBuffer): Promise<void>;
    webSocketClose(ws: unknown, code: number, reason: string, wasClean: boolean): Promise<void>;
    webSocketError(ws: unknown, error: unknown): Promise<void>;
    alarm(): Promise<void>;
  };
}

/** Makes a room Durable Object class with these options, or options read from env. */
export function createMeetRoom<Env = any>(options?: RoomOptions | ((env: Env) => RoomOptions)): MeetRoomClass;
/** The room Durable Object with the default options. */
export const MeetRoom: MeetRoomClass;

/** What a join check returns: false to refuse, true to allow, or an identity the person cannot change. */
export type JoinVerdict = boolean | { name?: string; metadata?: Metadata };

export interface MeetHandlerOptions<Env = any> {
  /** The Durable Object namespace, or a function of env (default env.MEET_ROOM). */
  binding?: DurableObjectNamespaceLike | ((env: Env) => DurableObjectNamespaceLike | undefined);
  /** Where the routes live (default "/api/meet"). */
  basePath?: string;
  /** The MoQ relay URL for this person, or null for chat only (default env.MOQ_RELAY_URL). */
  relayUrl?: (env: Env, roomId: string, request: Request) => string | null | undefined | Promise<string | null | undefined>;
  /** Whether this request may make a room (default: yes). */
  authorizeCreate?: (request: Request, env: Env, ctx: unknown) => boolean | Promise<boolean>;
  /** Whether this request may join the room (default: yes). */
  authorizeJoin?: (request: Request, env: Env, roomId: string, ctx: unknown) => JoinVerdict | Promise<JoinVerdict>;
  /** Which room ids are valid (default: meeting codes). */
  roomIdPattern?: RegExp;
  /** Whether POST may name its own room id with { "id": "..." } (default false). */
  customIds?: boolean;
  /** Whether joining a room that does not exist makes it (default false). */
  autoCreate?: boolean;
}

/** Answers the room routes under basePath; null for any other path. */
export function createMeetHandler<Env = any>(
  options?: MeetHandlerOptions<Env>,
): (request: Request, env: Env, ctx?: unknown) => Promise<Response | null>;

/** Checks a Cloudflare Turnstile token, for an authorizeCreate that wants a bot check. */
export function verifyTurnstile(
  token: string | null | undefined,
  secret: string | null | undefined,
  options?: { ip?: string; action?: string | null; fetch?: typeof fetch },
): Promise<boolean>;
