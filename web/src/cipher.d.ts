// End-to-end payload encryption for MoQ objects. The runtime is cipher.js.
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import type { PayloadCipher } from "./session.js";

/** The associated data authenticated with one object of a track. */
export function objectAad(namespace: string | readonly (string | Uint8Array)[], name: string | Uint8Array, group: number | bigint, objectId: number | bigint): Uint8Array;
export function fromBase64(text: string): Uint8Array;
export function toBase64(bytes: Uint8Array): string;

/** AES-GCM with a current key and the previous few, by epoch. */
export class MediaCipher implements PayloadCipher {
  constructor(options?: { crypto?: Crypto; keep?: number });
  readonly epoch: number | null;
  readonly ready: boolean;
  readonly stats: { sealed: number; opened: number; rejected: number };
  /** Makes `key` (16 or 32 bytes, or base64 text) the key for `epoch`, and current. */
  setKey(epoch: number, key: Uint8Array | string): void;
  seal(payload: Uint8Array, aad: Uint8Array): Promise<Uint8Array | null>;
  open(data: Uint8Array, aad: Uint8Array): Promise<Uint8Array | null>;
}
