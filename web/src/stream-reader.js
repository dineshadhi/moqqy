// Internal incremental framing buffer. Parsed fields may retain views of retired storage.
import { ProtocolError } from "./wire.js";

/** Buffers a readable byte stream and parses frames from it. */
export class StreamReader {
  constructor(readable) {
    this.reader = readable.getReader();
    this.buf = new Uint8Array(0);
    this.ended = false;
  }

  get buf() { return this.storage.subarray(0, this.length); }

  set buf(bytes) {
    this.storage = bytes;
    this.length = bytes.length;
  }

  async fill() {
    const { value, done } = await this.reader.read();
    if (done) {
      this.ended = true;
      return false;
    }
    const needed = this.length + value.length;
    if (needed > this.storage.length) {
      const next = new Uint8Array(Math.max(4096, needed, this.storage.length * 2));
      next.set(this.buf);
      this.storage = next;
    }
    this.storage.set(value, this.length);
    this.length = needed;
    return true;
  }

  /** The next frame `parse` accepts, or null at a clean end of stream. */
  async next(parse) {
    for (;;) {
      if (this.buf.length) {
        const r = parse(this.buf);
        if (r) {
          // Retire the parsed frame's storage: returned fields may retain views.
          this.buf = this.buf.subarray(r.used);
          return r;
        }
      }
      if (this.ended || !(await this.fill())) {
        if (this.buf.length) throw new ProtocolError("stream ended mid-message");
        return null;
      }
    }
  }

  take() {
    const b = this.buf;
    this.buf = new Uint8Array(0);
    return b;
  }

  cancel(reason) {
    this.reader.cancel(reason).catch(() => {});
  }
}

