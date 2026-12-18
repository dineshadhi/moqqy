// The signalling protocol between a Room and its server, and the rules both
// sides use to clean what people send. See docs/protocol.md.
//
// It is the protocol moqqy.com/meet speaks, plus two optional additions
// (metadata and signal messages) that older servers ignore.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

/** The protocol version a client sends in its hello. */
export const PROTOCOL_VERSION = 1;

/** The tracks in each person's namespace. */
export const TRACKS = Object.freeze(["audio", "video", "screen"]);

export const LIMITS = Object.freeze({
  name: 60, // characters in a display name
  text: 2000, // characters in a chat message
  message: 8192, // bytes in one WebSocket message
  metadata: 1024, // bytes of a participant's metadata, as JSON
  signal: 4096, // bytes of a signal's data, as JSON
  keepChat: 500, // chat messages a room keeps
  sendChat: 200, // chat messages a joiner gets
});

/**
 * WebSocket close codes a server uses to end a session for good. A client
 * does not reconnect after one of these.
 */
export const CloseCodes = Object.freeze({
  NOT_FOUND: 4404, // no such room
  FORBIDDEN: 4403, // the server's join check said no
  REMOVED: 4410, // the app removed this person
  FULL: 4429, // the room is full
  REPLACED: 4409, // the same person connected again (after a network change, say) and this connection was replaced
});

/** Text a close code stands for. */
export function closeReason(code) {
  switch (code) {
    case CloseCodes.NOT_FOUND:
      return "not-found";
    case CloseCodes.FORBIDDEN:
      return "forbidden";
    case CloseCodes.REMOVED:
      return "removed";
    case CloseCodes.FULL:
      return "full";
    case CloseCodes.REPLACED:
      return "replaced";
    default:
      return code >= 4000 && code < 5000 ? "closed-by-server" : null;
  }
}

const NAME_JUNK = /[\u0000-\u001f\u007f\u200b-\u200f\u202a-\u202e\u2066-\u2069]/g;
const TEXT_JUNK = /[\u0000-\u0009\u000b-\u001f\u007f\u202a-\u202e\u2066-\u2069]/g;

/** A display name: one line, trimmed, not empty. */
export function cleanName(value) {
  const name = String(value ?? "")
    .replace(NAME_JUNK, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, LIMITS.name)
    .trim();
  return name || "Guest";
}

/** A chat message: trimmed, control characters other than newlines removed. Empty means nothing to send. */
export function cleanText(value) {
  return String(value ?? "")
    .replace(/\r\n?/g, "\n")
    .replace(TEXT_JUNK, "")
    .replace(/\n{3,}/g, "\n\n")
    .trim()
    .slice(0, LIMITS.text)
    .trim();
}

/**
 * Which of a person's tracks are live: { audio, video, screen }, each the
 * run's number (its first group id, a positive whole number) or absent.
 */
export function cleanMedia(media) {
  const out = {};
  for (const track of TRACKS) {
    const run = media?.[track];
    if (Number.isSafeInteger(run) && run > 0) out[track] = run;
  }
  return out;
}

/** How a person's media connection to the relay is doing, as they report it. */
export const MEDIA_STATES = Object.freeze(["off", "connecting", "connected", "reconnecting", "failed", "unsupported"]);

/** A reported media state, or null for a client that does not report one. */
export function cleanMediaState(value) {
  return MEDIA_STATES.includes(value) ? value : null;
}

/** UTF-8 length of a string. */
export function byteLength(text) {
  return new TextEncoder().encode(text).length;
}

/**
 * A participant's metadata: a plain JSON object of at most LIMITS.metadata
 * bytes. Anything else becomes {}.
 */
export function cleanMetadata(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) return {};
  let text;
  try {
    text = JSON.stringify(value);
  } catch {
    return {};
  }
  if (!text || byteLength(text) > LIMITS.metadata) return {};
  return JSON.parse(text);
}

/** A participant id: eight lowercase hex digits. */
export const PEER_ID = /^[0-9a-f]{8}$/;

export function peerId() {
  return [...crypto.getRandomValues(new Uint8Array(4))].map((b) => b.toString(16).padStart(2, "0")).join("");
}

/** A resume token: 32 hex digits. */
export const RESUME_TOKEN = /^[0-9a-f]{32}$/;

/**
 * A secret the server gives each connection in its welcome. The client sends
 * it back with its id when it reconnects, which proves the reconnect comes
 * from the same Room and lets it take over its old connection. Only that
 * client ever sees it: it is never in what other people see of a person.
 */
export function resumeToken() {
  return [...crypto.getRandomValues(new Uint8Array(16))].map((b) => b.toString(16).padStart(2, "0")).join("");
}
