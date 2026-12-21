// Public browser session API for draft-18. The runtime is session.js.
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

export const MOQT_PROTOCOL: "moqt-18";
export const CloseCode: Readonly<{
  NO_ERROR: 0;
  INTERNAL_ERROR: 1;
  UNAUTHORIZED: 2;
  PROTOCOL_VIOLATION: 3;
  INVALID_REQUEST_ID: 4;
  DUPLICATE_TRACK_ALIAS: 5;
  GOAWAY_TIMEOUT: 16;
}>;

export class MoqError extends Error {
  constructor(code: number, reason: string);
  code: number;
  reason: string;
}

type Name = string | Uint8Array;
type Namespace = string | readonly Name[];
type Location = { group: number; object: number };

export interface SubscribeOptions {
  /** Defaults to the next group. */
  filter?:
    | { type: "next-group" | "largest-object" }
    | { type: "absolute-start"; start: Location }
    | { type: "absolute-range"; start: Location; endGroup: number };
  priority?: number;
  forward?: boolean;
}

export interface ReceivedObject {
  group: number;
  subgroup: number;
  objectId: number;
  priority: number | null;
  properties: readonly unknown[];
  payload: Uint8Array;
  status: number | null;
}

export class Subscription implements AsyncIterable<ReceivedObject> {
  private constructor();
  readonly requestId: number;
  readonly done: Promise<{ status: number; reason: string }>;
  readonly ended: boolean;
  /** When set, the callback receives objects instead of the iterator. */
  onobject: ((object: ReceivedObject) => void) | null;
  [Symbol.asyncIterator](): AsyncIterator<ReceivedObject>;
  unsubscribe(): Promise<void>;
}

export class Announcement {
  private constructor();
  readonly requestId: number;
  done(): Promise<void>;
}

export class GroupWriter {
  private constructor();
  write(payload: Uint8Array): number;
  close(): void;
}

export class TrackPublisher {
  private constructor();
  readonly subscriberCount: number;
  priority: number;
  maxQueuedWrites: number;
  onsubscribe: ((subscriber: unknown) => void) | null;
  appendGroup(): GroupWriter;
  end(status?: number, reason?: string): Promise<void>;
}

interface SessionOptions {
  implementation?: string;
  role?: "client" | "server";
}

/** What MoqSession.getStats() reports. Times in ms, sendRate in bits per second. */
export interface SessionStats {
  queuedBytes: number;
  droppedGroups: number;
  rttMs: number | null;
  minRttMs: number | null;
  rttVariationMs: number | null;
  bytesSent: number | null;
  bytesReceived: number | null;
  bytesLost: number | null;
  packetsSent: number | null;
  packetsReceived: number | null;
  packetsLost: number | null;
  sendRate: number | null;
}

export class MoqSession {
  constructor(transport: WebTransport, options?: SessionOptions);
  static connect(url: string, options?: SessionOptions & {
    signal?: AbortSignal;
    /** Deadline for WebTransport readiness and MoQ SETUP (default 15000 ms). */
    timeoutMs?: number;
    WebTransport?: typeof WebTransport;
    webTransportOptions?: WebTransportOptions & { protocols?: string[] };
  }): Promise<MoqSession>;
  readonly closed: Promise<string>;
  /** The URL connect() opened, or null. */
  readonly url: string | null;
  /** The software the peer named in its SETUP, once known. */
  readonly peerImplementation: string | null;
  /** Object bytes handed to WebTransport and not yet taken by it. */
  readonly queuedBytes: number;
  /** Groups given up for a subscriber who could not keep up. */
  readonly droppedGroups: number;
  /** Round trip, loss and traffic from WebTransport's getStats(); null where the browser does not report a field. */
  getStats(): Promise<SessionStats>;
  start(): Promise<this>;
  publishNamespace(namespace: Namespace, params?: readonly [number, unknown][]): Promise<Announcement>;
  publishTrack(namespace: Namespace, name: Name): TrackPublisher;
  subscribe(namespace: Namespace, name: Name, options?: SubscribeOptions): Promise<Subscription>;
  close(code?: number, reason?: string): void;
}
