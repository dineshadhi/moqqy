// End-to-end encryption of object payloads, with AES-GCM from WebCrypto.
//
// A MoQ relay forwards objects to anyone who holds a token for it, and a
// shared token can end up with people it was not meant for. With a
// MediaCipher on a track, the relay only ever sees ciphertext: only those
// given the key (say, by a call's room server) can play what is sent, and
// nobody without it can send anything the players accept.
//
// Each payload becomes:
//
//   0xE5 | key epoch (u32, big endian) | 12-byte random IV | ciphertext + 16-byte tag
//
// The track's full name, the group and the object id are authenticated as
// associated data, so an object cannot be replayed on another track or in
// another place on its own.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import { namespaceToPath, fromUtf8, utf8 } from "./wire.js";

const MAGIC = 0xe5;
const HEADER = 1 + 4 + 12;

/** The associated data for one object of a track. */
export function objectAad(namespace, name, group, objectId) {
  const ns = typeof namespace === "string" ? namespace : namespaceToPath(namespace);
  const n = typeof name === "string" ? name : fromUtf8(name);
  return utf8(`${ns}\u0000${n}\u0000${group}\u0000${objectId}`);
}

/** Bytes from base64 or base64url text. */
export function fromBase64(text) {
  const b64 = String(text).replace(/-/g, "+").replace(/_/g, "/");
  const bin = atob(b64 + "=".repeat((4 - (b64.length % 4)) % 4));
  return Uint8Array.from(bin, (c) => c.charCodeAt(0));
}

/** base64url text (no padding) for bytes. */
export function toBase64(bytes) {
  let bin = "";
  for (const b of bytes) bin += String.fromCharCode(b);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

/**
 * Seals and opens payloads with the current key. setKey() makes a new key
 * current; the previous few stay usable for opening, so objects sealed just
 * before a key change still play.
 */
export class MediaCipher {
  constructor({ crypto = globalThis.crypto, keep = 3 } = {}) {
    if (!crypto?.subtle) throw new Error("This browser has no WebCrypto for media encryption.");
    this.crypto = crypto;
    this.keep = keep;
    this.keys = new Map(); // epoch -> Promise<CryptoKey>
    this.epoch = null;
    this.stats = { sealed: 0, opened: 0, rejected: 0 };
  }

  /** Makes `raw` (16 or 32 bytes, or base64 text) the key for `epoch`, and current. */
  setKey(epoch, raw) {
    if (!Number.isInteger(epoch) || epoch < 0 || epoch > 0xffffffff) throw new RangeError("key epoch must be a u32");
    const bytes = typeof raw === "string" ? fromBase64(raw) : raw;
    if (!(bytes instanceof Uint8Array) || (bytes.length !== 16 && bytes.length !== 32)) {
      throw new RangeError("a media key is 16 or 32 bytes");
    }
    const key = this.crypto.subtle.importKey("raw", bytes, "AES-GCM", false, ["encrypt", "decrypt"]);
    key.catch(() => {});
    this.keys.delete(epoch);
    this.keys.set(epoch, key);
    this.epoch = epoch;
    while (this.keys.size > this.keep) this.keys.delete(this.keys.keys().next().value);
  }

  /** Whether a key is set. */
  get ready() {
    return this.epoch !== null;
  }

  /** The sealed payload, or null when no key is set yet. */
  async seal(payload, aad) {
    const epoch = this.epoch;
    if (epoch === null) return null;
    const key = await this.keys.get(epoch);
    const iv = this.crypto.getRandomValues(new Uint8Array(12));
    const sealed = new Uint8Array(await this.crypto.subtle.encrypt({ name: "AES-GCM", iv, additionalData: aad }, key, payload));
    const out = new Uint8Array(HEADER + sealed.length);
    out[0] = MAGIC;
    new DataView(out.buffer).setUint32(1, epoch);
    out.set(iv, 5);
    out.set(sealed, HEADER);
    this.stats.sealed++;
    return out;
  }

  /** The opened payload, or null when it is not one of ours (wrong key, tampered, plain). */
  async open(data, aad) {
    if (!(data instanceof Uint8Array) || data.length < HEADER + 16 || data[0] !== MAGIC) return this.#reject();
    const epoch = new DataView(data.buffer, data.byteOffset, data.byteLength).getUint32(1);
    const key = this.keys.get(epoch);
    if (!key) return this.#reject();
    try {
      const plain = await this.crypto.subtle.decrypt(
        { name: "AES-GCM", iv: data.subarray(5, HEADER), additionalData: aad },
        await key,
        data.subarray(HEADER),
      );
      this.stats.opened++;
      return new Uint8Array(plain);
    } catch {
      return this.#reject();
    }
  }

  #reject() {
    this.stats.rejected++;
    return null;
  }
}
