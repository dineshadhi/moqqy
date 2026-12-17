// A small event emitter, so the library has no dependencies.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

export class Emitter {
  #listeners = new Map();

  /** Calls `listener` every time `event` happens. Returns a function that stops it. */
  on(event, listener) {
    let set = this.#listeners.get(event);
    if (!set) this.#listeners.set(event, (set = new Set()));
    set.add(listener);
    return () => this.off(event, listener);
  }

  /** Calls `listener` the next time `event` happens, once. */
  once(event, listener) {
    const off = this.on(event, (...args) => {
      off();
      listener(...args);
    });
    return off;
  }

  off(event, listener) {
    this.#listeners.get(event)?.delete(listener);
  }

  /** Calls the listeners of `event`. A listener that throws does not stop the others. */
  emit(event, ...args) {
    const set = this.#listeners.get(event);
    if (!set) return false;
    for (const listener of [...set]) {
      try {
        listener(...args);
      } catch (e) {
        queueMicrotask(() => {
          throw e;
        });
      }
    }
    return set.size > 0;
  }

  removeAllListeners(event) {
    if (event === undefined) this.#listeners.clear();
    else this.#listeners.delete(event);
  }
}
