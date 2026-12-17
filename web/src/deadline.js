// Bound asynchronous network work and release listeners/timers on every path.
export function withDeadline(operation, { signal, timeoutMs = 15000, onCancel = () => {} } = {}) {
  return new Promise((resolve, reject) => {
    let settled = false, timer;
    const finish = (fn, value) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      signal?.removeEventListener("abort", abort);
      fn(value);
    };
    const cancel = (error) => {
      if (settled) return;
      finish(reject, error);
      try { onCancel(); } catch { /* Best-effort resource cleanup. */ }
    };
    const abort = () => cancel(signal.reason ?? new DOMException("Operation cancelled", "AbortError"));
    if (signal?.aborted) return abort();
    signal?.addEventListener("abort", abort, { once: true });
    timer = setTimeout(() => cancel(new Error(`Media connection timed out after ${timeoutMs} ms`)), timeoutMs);
    // Attach both handlers even if cancellation wins, so a late rejection
    // from a transport that ignores AbortSignal cannot become unhandled.
    Promise.resolve().then(() => settled ? undefined : operation()).then(
      value => finish(resolve, value), error => finish(reject, error),
    );
  });
}

export function connectionTimeout(value = 15000) {
  if (!Number.isFinite(value) || value <= 0) throw new RangeError("Connection timeout must be a positive finite number.");
  return value;
}
