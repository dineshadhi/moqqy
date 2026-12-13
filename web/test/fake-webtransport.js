// An in-memory WebTransport pair for tests: what one side writes, the
// other reads, over standard web streams.

function pipe() {
  const t = new TransformStream();
  return { readable: t.readable, writable: t.writable };
}

class Endpoint {
  constructor() {
    let uni, bidi;
    this.incomingUnidirectionalStreams = new ReadableStream({ start: (c) => (uni = c) });
    this.incomingBidirectionalStreams = new ReadableStream({ start: (c) => (bidi = c) });
    this.uni = uni;
    this.bidi = bidi;
    this.ready = Promise.resolve();
    this.closed = new Promise((resolve) => (this.resolveClosed = resolve));
    this.isClosed = false;
    this.protocol = "moqt-18";
    this.streamsOpened = 0;
  }

  async createUnidirectionalStream() {
    this.assertOpen();
    const p = pipe();
    this.peer.uni.enqueue(p.readable);
    this.streamsOpened++;
    return p.writable;
  }

  async createBidirectionalStream() {
    this.assertOpen();
    const out = pipe();
    const back = pipe();
    this.peer.bidi.enqueue({ readable: out.readable, writable: back.writable });
    this.streamsOpened++;
    return { readable: back.readable, writable: out.writable };
  }

  assertOpen() {
    if (this.isClosed) throw new Error("WebTransport is closed");
  }

  close(info = {}) {
    for (const side of [this, this.peer]) {
      if (side.isClosed) continue;
      side.isClosed = true;
      try {
        side.uni.close();
        side.bidi.close();
      } catch {
        // Already closed.
      }
      side.resolveClosed({ closeCode: info.closeCode ?? 0, reason: info.reason ?? "" });
    }
  }
}

/** Two connected endpoints: [client, server]. */
export function webTransportPair() {
  const a = new Endpoint();
  const b = new Endpoint();
  a.peer = b;
  b.peer = a;
  return [a, b];
}
