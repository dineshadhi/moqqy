// Not run: compiled by tsc (test/meet/types/tsconfig.json) so a change that
// breaks moqqy meet's declarations for an app fails CI.

import { Room, MeetError, openRelaySession, parseCode, findRelayLocation, coloName, type RemoteParticipant, type RemoteTrack, type ChatMessage, type RoomStats } from "../../../src/meet/index.js";
import { MemoryServer, RoomCore, MemoryStorage, type RoomHost } from "../../../src/meet/server/index.js";
import { MeetRoom, createMeetHandler, createMeetRoom, verifyTurnstile } from "../../../src/meet/server/cloudflare.js";

async function client(grid: HTMLElement) {
  const code = parseCode("https://example.com/meet/KFR-TMB-WAD");
  const relay = openRelaySession("https://relay.example/token", { timeoutMs: 10000 });
  relay.ready.then(() => relay.state === "open", () => relay.error);
  const room = new Room({ url: `/api/meet/${code}/ws`, name: "Ada", metadata: { role: "host" }, camera: { bitrate: 600_000 }, mediaConnectTimeoutMs: 15000, mediaStallTimeoutMs: 15000, relaySession: relay });
  const off = room.on("trackPublished", (track: RemoteTrack, p: RemoteParticipant) => {
    if (track.kind !== "audio") grid.append(track.attach());
    const name: string = p.name;
    void name;
  });
  room.on("participantUpdated", (p, changed) => {
    if (changed.includes("isCameraEnabled")) console.log(p.isCameraEnabled);
    if (changed.includes("isAway") || changed.includes("mediaState")) {
      const reachable: boolean = !p.isAway && (p.mediaState === null || p.mediaState === "connected");
      void reachable;
    }
  });
  room.on("mediaStateChanged", (state) => {
    if (state === "failed") console.log(room.mediaFailures, room.mediaError?.message);
  });
  room.on("message", (m: ChatMessage) => console.log(m.kind === "text" ? m.text : m.name));
  room.on("disconnected", (reason) => {
    const r: "left" | "not-found" | "forbidden" | "removed" | "full" | "replaced" | "closed-by-server" | "unreachable" = reason;
    void r;
  });
  try {
    await room.join();
  } catch (e) {
    if (e instanceof MeetError && e.reason === "not-found") return;
  }
  await room.localParticipant.setMicrophoneEnabled(true);
  await room.localParticipant.setCameraEnabled(true, { deviceId: "abc" });
  room.localParticipant.videoTrack?.attach();
  room.sendMessage("hi");
  room.sendSignal({ emoji: "👋" }, { to: [...room.participants.values()][0] });
  off();
  await room.leave();
}

async function stats(room: Room) {
  const s: RoomStats = await room.getStats();
  const rtt: number | null = s.connection.rttMs;
  const fps: number | null | undefined = s.send.video?.fps;
  for (const person of s.receive) {
    const delay: number | null | undefined = person.tracks.video?.delayMs;
    void delay;
  }
  const where = room.relay ? await findRelayLocation(room.relay) : null;
  const label: string | null = where ? `${where.name} (${where.source})` : coloName("MAA");
  void rtt;
  void fps;
  void label;
}

async function server() {
  const rooms = new MemoryServer<{ send(t: string): void; close(c?: number, r?: string): void }>({ options: { maxParticipants: 8 } });
  const id = await rooms.create();
  if (id) await rooms.room(id).tick();
  const conns = new Set<string>();
  const host: RoomHost<string> = {
    connections: () => conns,
    getState: () => null,
    setState: () => {},
    send: () => {},
    close: () => {},
  };
  const core = new RoomCore({ storage: new MemoryStorage(), host });
  await core.create("kfr-tmb-wad");
  await core.closed("conn", 1006);
  const away = await core.away();
  const state: "off" | "connecting" | "connected" | "reconnecting" | "failed" | "unsupported" | null = away[0]?.mediaState ?? null;
  void state;
}

const Custom = createMeetRoom({ namespacePrefix: "acme/calls" });
const FromEnv = createMeetRoom<{ PREFIX: string }>((env) => ({ namespacePrefix: env.PREFIX }));
const handler = createMeetHandler<{ MEET_ROOM: any; RELAY: string; TURNSTILE_SECRET: string }>({
  relayUrl: (env) => env.RELAY,
  authorizeCreate: async (request, env) => verifyTurnstile(request.headers.get("X-Turnstile"), env.TURNSTILE_SECRET),
  authorizeJoin: async () => ({ name: "Verified Ada" }),
});

void client;
void server;
void Custom;
void FromEnv;
void MeetRoom;
void handler;
void stats;
