// Rooms end to end in Node: real Room clients and the real room logic,
// with WebSockets in memory and a pretend MoQ relay.

import { test } from "node:test";
import assert from "node:assert/strict";
import { MeetError, Room, openRelaySession } from "../../src/meet/index.js";
import { FakeVideoPublisher, FakeRelay, FakeTrack, fakeDevices, fakeMedia, memoryServer, tick, until } from "./fakes.js";

async function setup({ relay = "https://relay.test/token", options } = {}) {
  const server = memoryServer({ relay, options });
  const moq = new FakeRelay();
  const id = await server.create();
  const rooms = [];
  const make = (name, extra = {}) => {
    const devices = fakeDevices();
    const room = new Room({
      url: `wss://meet.test/api/meet/${id}/ws`,
      name,
      WebSocket: server.WebSocket,
      media: fakeMedia(moq),
      mediaDevices: devices,
      ...extra,
    });
    room.devices = devices;
    rooms.push(room);
    return room;
  };
  return { server, moq, id, make, done: () => Promise.all(rooms.map((r) => r.leave())) };
}

/** Records a room's events by name. */
function record(room) {
  const events = [];
  const names = ["participantJoined", "participantLeft", "participantUpdated", "trackPublished", "trackStarted", "trackUnpublished", "message", "signal", "disconnected", "mediaStateChanged", "localTrackPublished", "localTrackUnpublished", "error"];
  for (const name of names) room.on(name, (...args) => events.push({ name, args }));
  events.of = (name) => events.filter((e) => e.name === name);
  return events;
}

test("two people join, see each other and chat", async () => {
  const t = await setup();
  const ada = t.make("Ada", { metadata: { color: "red" } });
  const bob = t.make("Bob");
  const adaEvents = record(ada);
  await ada.join();
  assert.equal(ada.connectionState, "connected");
  assert.equal(ada.roomId, t.id);
  assert.match(ada.localParticipant.id, /^[0-9a-f]{8}$/);
  await bob.join();
  await until(() => ada.participants.size === 1, "Ada to see Bob");
  const seen = [...ada.participants.values()][0];
  assert.equal(seen.name, "Bob");
  assert.equal(adaEvents.of("participantJoined").length, 1);
  assert.equal([...bob.participants.values()][0].name, "Ada");
  assert.deepEqual([...bob.participants.values()][0].metadata, { color: "red" });

  assert.equal(bob.sendMessage("  hello Ada "), true);
  assert.equal(bob.sendMessage("   "), false);
  await until(() => adaEvents.of("message").some((e) => e.args[0].text === "hello Ada"), "the chat line");
  const line = adaEvents.of("message").find((e) => e.args[0].text === "hello Ada").args[0];
  assert.equal(line.name, "Bob");
  assert.equal(line.from, bob.localParticipant.id);
  assert.ok(ada.messages.some((m) => m.text === "hello Ada"));
  await t.done();
});

test("signals reach everyone else, or one person", async () => {
  const t = await setup();
  const [ada, bob, cy] = ["Ada", "Bob", "Cy"].map((n) => t.make(n));
  const bobEvents = record(bob);
  const cyEvents = record(cy);
  for (const r of [ada, bob, cy]) await r.join();
  await until(() => ada.participants.size === 2, "everyone");
  ada.sendSignal({ reaction: "🎉" });
  await until(() => bobEvents.of("signal").length && cyEvents.of("signal").length, "both signals");
  assert.deepEqual(bobEvents.of("signal")[0].args[0], { reaction: "🎉" });
  assert.equal(bobEvents.of("signal")[0].args[1].name, "Ada");
  ada.sendSignal("just bob", { to: [...ada.participants.values()].find((p) => p.name === "Bob") });
  await until(() => bobEvents.of("signal").length === 2, "the direct signal");
  await tick(10);
  assert.equal(cyEvents.of("signal").length, 1);
  await t.done();
});

test("a camera turned on is published, subscribed to and drawn; off unpublishes it", async () => {
  const t = await setup();
  const ada = t.make("Ada");
  const bob = t.make("Bob");
  const bobEvents = record(bob);
  const adaEvents = record(ada);
  await ada.join();
  await bob.join();
  await until(() => ada.mediaState === "connected" && bob.mediaState === "connected", "media");
  assert.equal(t.moq.sessions[0].url, "https://relay.test/token");
  assert.deepEqual(t.moq.sessions[0].announced, [ada.localParticipant.id ? `moqqy/meet/${t.id}/${ada.localParticipant.id}` : ""]);

  await ada.localParticipant.setCameraEnabled(true);
  const camera = ada.localParticipant.videoTrack;
  assert.equal(camera.published, true);
  assert.ok(camera.run > 0);
  assert.equal(camera.owned, true);
  assert.equal(ada.localParticipant.isCameraEnabled, true);
  assert.equal(adaEvents.of("localTrackPublished").length, 1);
  assert.ok(t.moq.publishing(`moqqy/meet/${t.id}/${ada.localParticipant.id}/video`));

  await until(() => bobEvents.of("trackStarted").length === 1, "Bob to draw Ada's camera");
  const [track, participant] = bobEvents.of("trackPublished")[0].args;
  assert.equal(track.kind, "video");
  assert.equal(participant.name, "Ada");
  assert.equal(track.state, "live");
  assert.equal(track.run, camera.run);
  assert.equal(participant.isCameraEnabled, true);
  const canvas = track.attach();
  assert.equal(canvas.tag, "canvas");

  await ada.localParticipant.setCameraEnabled(false);
  assert.equal(camera.mediaStreamTrack.readyState, "ended", "the camera light goes off");
  assert.equal(ada.localParticipant.videoTrack, null);
  await until(() => bobEvents.of("trackUnpublished").length === 1, "Bob to see it go");
  assert.equal(track.state, "off");
  assert.equal(participant.isCameraEnabled, false);

  // On again: a new run into the same track object and canvas.
  await ada.localParticipant.setCameraEnabled(true);
  await until(() => bobEvents.of("trackStarted").length === 2, "the second run");
  assert.equal(bobEvents.of("trackPublished")[1].args[0], track);
  assert.ok(track.run > camera.run);
  assert.equal(track.attach(), canvas);
  await t.done();
});

test("a muted microphone stays published and sends silence", async () => {
  const t = await setup();
  const ada = t.make("Ada");
  const bob = t.make("Bob");
  const bobEvents = record(bob);
  await ada.join();
  await bob.join();
  await until(() => ada.mediaState === "connected" && bob.mediaState === "connected", "media");
  await ada.localParticipant.setMicrophoneEnabled(true);
  await until(() => bobEvents.of("trackStarted").some((e) => e.args[0].kind === "audio"), "Bob to hear Ada");
  const remote = [...bob.participants.values()][0];
  assert.equal(remote.isMicrophoneEnabled, true);
  await ada.localParticipant.setMicrophoneEnabled(false);
  const mic = ada.localParticipant.audioTrack;
  assert.equal(mic.mediaStreamTrack.enabled, false);
  assert.equal(mic.published, true);
  await until(() => remote.isMicrophoneEnabled === false, "Bob to see the mute");
  assert.equal(remote.audioTrack.state, "live");
  assert.equal(bobEvents.of("trackUnpublished").length, 0);
  const update = bobEvents.of("participantUpdated").find((e) => e.args[1].includes("isMicrophoneEnabled"));
  assert.ok(update);
  // Muting someone on your side only.
  remote.audioTrack.volume = 0.5;
  assert.equal(remote.audioTrack.player.gain.gain.value, 0.5);
  remote.audioTrack.muted = true;
  assert.equal(remote.audioTrack.player.gain.gain.value, 0);
  await t.done();
});

test("devices opened before joining are published once media connects", async () => {
  const t = await setup();
  const ada = t.make("Ada");
  await ada.localParticipant.setCameraEnabled(true);
  await ada.localParticipant.setMicrophoneEnabled(true);
  assert.equal(ada.localParticipant.videoTrack.published, false);
  assert.equal(ada.localParticipant.isCameraEnabled, true);
  const bob = t.make("Bob");
  const bobEvents = record(bob);
  await bob.join();
  await ada.join();
  await until(() => bobEvents.of("trackStarted").length === 2, "both of Ada's tracks");
  assert.deepEqual(bobEvents.of("trackStarted").map((e) => e.args[0].kind).sort(), ["audio", "video"]);
  await t.done();
});

test("screen sharing ends when the browser's Stop sharing is pressed", async () => {
  const t = await setup();
  const ada = t.make("Ada");
  const bob = t.make("Bob");
  const bobEvents = record(bob);
  await ada.join();
  await bob.join();
  await until(() => ada.mediaState === "connected", "media");
  await ada.localParticipant.setScreenShareEnabled(true);
  await until(() => bobEvents.of("trackStarted").some((e) => e.args[0].kind === "screen"), "the screen");
  assert.equal([...bob.participants.values()][0].isScreenShareEnabled, true);
  ada.localParticipant.screenTrack.mediaStreamTrack.end();
  await until(() => bobEvents.of("trackUnpublished").some((e) => e.args[0].kind === "screen"), "the screen to stop");
  assert.equal(ada.localParticipant.isScreenShareEnabled, false);
  await t.done();
});

test("your own tracks can be published, and switching devices makes a new run", async () => {
  const t = await setup();
  const ada = t.make("Ada");
  const bob = t.make("Bob");
  const bobEvents = record(bob);
  await ada.join();
  await bob.join();
  await until(() => ada.mediaState === "connected", "media");
  const mine = new FakeTrack("video", "canvas capture");
  const local = await ada.localParticipant.publishTrack("video", mine);
  assert.equal(local.owned, false);
  await until(() => bobEvents.of("trackStarted").length === 1, "the track");
  await ada.localParticipant.switchCamera("cam2");
  assert.equal(mine.readyState, "live", "your own track is not stopped");
  assert.equal(ada.localParticipant.videoTrack.mediaStreamTrack.label, "cam2");
  await until(() => bobEvents.of("trackStarted").length === 2, "the new run");
  await assert.rejects(ada.localParticipant.publishTrack("audio", new FakeTrack("video")), /cannot be published as audio/);
  await assert.rejects(ada.localParticipant.publishTrack("hologram", mine), /Unknown track kind/);
  await t.done();
});

test("name, hand and metadata changes reach everyone", async () => {
  const t = await setup();
  const ada = t.make("Ada");
  const bob = t.make("Bob");
  await ada.join();
  await bob.join();
  await until(() => bob.participants.size === 1, "Bob to see Ada");
  const remote = [...bob.participants.values()][0];
  const changes = [];
  remote.on("updated", (c) => changes.push(...c));
  ada.localParticipant.setName("Ada L");
  ada.localParticipant.setHandRaised(true);
  ada.localParticipant.setMetadata({ status: "presenting" });
  await until(() => remote.name === "Ada L" && remote.handRaised && remote.metadata.status === "presenting", "the changes");
  assert.ok(changes.includes("name") && changes.includes("handRaised") && changes.includes("metadata"));
  await t.done();
});

test("leaving tells the others, stops the devices and ends media", async () => {
  const t = await setup();
  const ada = t.make("Ada");
  const bob = t.make("Bob");
  const bobEvents = record(bob);
  const adaEvents = record(ada);
  await ada.join();
  await bob.join();
  await until(() => ada.mediaState === "connected", "media");
  await ada.localParticipant.setCameraEnabled(true);
  const camera = ada.localParticipant.videoTrack.mediaStreamTrack;
  await until(() => bobEvents.of("trackStarted").length === 1, "the camera");
  await ada.leave();
  await until(() => bobEvents.of("participantLeft").length === 1, "Bob to see Ada leave");
  assert.equal(bobEvents.of("trackUnpublished").length, 1);
  assert.equal(camera.readyState, "ended");
  assert.equal(ada.connectionState, "disconnected");
  assert.equal(ada.mediaState, "off");
  assert.deepEqual(adaEvents.of("disconnected")[0].args, ["left"]);
  assert.equal(t.moq.sessions.find((s) => s.announced[0]?.endsWith(ada.localParticipant.id)).open, false);
  await t.done();
});

test("joining a room that does not exist rejects with not-found", async () => {
  const server = memoryServer();
  const room = new Room({ url: "wss://meet.test/api/meet/zzz-zzz-zzz/ws", WebSocket: server.WebSocket, media: fakeMedia(new FakeRelay()) });
  const events = record(room);
  await assert.rejects(room.join(), (e) => e instanceof MeetError && e.reason === "not-found");
  assert.deepEqual(events.of("disconnected")[0].args, ["not-found"]);
});

test("a dropped connection comes back as the same person, without a leave", async () => {
  const t = await setup();
  const ada = t.make("Ada");
  const bob = t.make("Bob");
  const bobEvents = record(bob);
  await ada.join();
  await bob.join();
  await until(() => ada.mediaState === "connected", "media");
  await ada.localParticipant.setCameraEnabled(true);
  await until(() => bobEvents.of("trackStarted").length === 1, "the camera");
  const id = ada.localParticipant.id;
  const socket = [...t.server.sockets].find((s) => s.room === t.server.room(t.id) && s.sent.some((m) => m.includes('"Ada"')));
  socket.drop();
  await until(() => ada.connectionState === "reconnecting", "reconnecting");
  await until(() => ada.connectionState === "connected", "connected again", 5000);
  assert.equal(ada.localParticipant.id, id);
  await tick(20);
  assert.equal([...bob.participants.values()][0].id, id);
  // Bob saw a leave and a join of the same person, and the chat says neither.
  assert.ok(!bob.messages.some((m) => m.kind === "leave"));
  await t.done();
});

test("a network change that leaves the old connection open does not add a second you", async () => {
  const t = await setup();
  const ada = t.make("Ada");
  const bob = t.make("Bob");
  const adaEvents = record(ada);
  const bobEvents = record(bob);
  await ada.join();
  await bob.join();
  await until(() => ada.participants.size === 1 && bob.participants.size === 1, "both in");
  const id = ada.localParticipant.id;
  const socket = [...t.server.sockets].find((s) => s.room === t.server.room(t.id) && s.sent.some((m) => m.includes('"Ada"')));
  socket.vanish();
  await until(() => ada.connectionState === "reconnecting", "reconnecting");
  await until(() => ada.connectionState === "connected", "connected again", 5000);
  await tick(20);
  assert.equal(ada.localParticipant.id, id, "Ada keeps her id");
  assert.deepEqual([...ada.participants.values()].map((p) => p.name), ["Bob"], "Ada does not see herself as someone else");
  assert.ok(![...ada.participants.keys()].includes(id));
  assert.deepEqual([...bob.participants.values()].map((p) => [p.id, p.name]), [[id, "Ada"]], "Bob sees one Ada");
  assert.equal(bobEvents.of("participantLeft").length, 0);
  assert.equal(bobEvents.of("participantJoined").length, 1);
  assert.equal(adaEvents.of("participantJoined").length, 1);
  assert.equal((await t.server.room(t.id).core.info()).count, 2);
  assert.ok(!bob.messages.some((m) => m.kind === "leave"), "no left line");
  assert.equal(bob.messages.filter((m) => m.kind === "join" && m.name === "Ada").length, 1, "one joined line for Ada");
  await t.done();
});

test("a media session that drops is reconnected and tracks published again", async () => {
  const t = await setup();
  const ada = t.make("Ada");
  const bob = t.make("Bob");
  const bobEvents = record(bob);
  const adaEvents = record(ada);
  await ada.join();
  await bob.join();
  await until(() => ada.mediaState === "connected", "media");
  await ada.localParticipant.setCameraEnabled(true);
  await until(() => bobEvents.of("trackStarted").length === 1, "the camera");
  const first = t.moq.sessions.find((s) => s.announced[0]?.endsWith(ada.localParticipant.id));
  first.close(0, "network");
  await until(() => adaEvents.of("mediaStateChanged").some((e) => e.args[0] === "reconnecting"), "reconnecting");
  await until(() => bobEvents.of("trackStarted").length === 2, "the camera again", 5000);
  assert.equal(ada.mediaState, "connected");
  await t.done();
});

test("a relay session opened before joining is the one the call uses", async () => {
  const t = await setup();
  const relay = openRelaySession("https://relay.test/token", { media: fakeMedia(t.moq) });
  await relay.ready;
  assert.equal(relay.state, "open");
  const ada = t.make("Ada", { relaySession: relay });
  await ada.join();
  await until(() => ada.mediaState === "connected", "media");
  assert.equal(t.moq.sessions.length, 1);
  assert.equal(relay.used, true);
  assert.deepEqual(t.moq.sessions[0].announced, [ada.prefix]);
  await t.done();
});

test("a relay session that failed, closed or went elsewhere is not used", async () => {
  const t = await setup();
  t.moq.failConnects = 1;
  const failed = openRelaySession("https://relay.test/token", { media: fakeMedia(t.moq) });
  await assert.rejects(failed.ready, /unreachable/);
  assert.equal(failed.state, "failed");
  const ada = t.make("Ada", { relaySession: failed });
  await ada.join();
  await until(() => ada.mediaState === "connected", "media");
  assert.equal(t.moq.sessions.length, 1);

  const closed = openRelaySession("https://relay.test/token", { media: fakeMedia(t.moq) });
  const dropped = await closed.ready;
  dropped.close(0, "idle");
  await tick();
  assert.equal(closed.state, "closed");
  const bob = t.make("Bob", { relaySession: closed });
  await bob.join();
  await until(() => bob.mediaState === "connected", "media");
  assert.equal(closed.used, false);

  const other = openRelaySession("https://elsewhere.test/token", { media: fakeMedia(t.moq) });
  const otherSession = await other.ready;
  const cy = t.make("Cy", { relaySession: other });
  await cy.join();
  await until(() => cy.mediaState === "connected", "media");
  assert.equal(other.used, false);
  assert.equal(otherSession.open, false);
  await t.done();
});

test("leaving before media starts closes the relay session opened before joining", async () => {
  const t = await setup({ relay: null });
  const relay = openRelaySession("https://relay.test/token", { media: fakeMedia(t.moq) });
  const session = await relay.ready;
  const ada = t.make("Ada", { relaySession: relay });
  await ada.join();
  await ada.leave();
  await tick();
  assert.equal(session.open, false);
  assert.equal(relay.used, false);
  await t.done();
});

test("without a relay the call has chat only", async () => {
  const t = await setup({ relay: null });
  const ada = t.make("Ada");
  await ada.join();
  await ada.localParticipant.setCameraEnabled(true);
  assert.equal(ada.mediaState, "off");
  assert.equal(t.moq.sessions.length, 0);
  assert.equal(ada.localParticipant.videoTrack.published, false);
  await t.done();
});

test("a device that cannot be opened is an error event and a rejection", async () => {
  const t = await setup();
  const ada = t.make("Ada");
  ada.options.mediaDevices = fakeDevices({ deny: ["video"] });
  const events = record(ada);
  await assert.rejects(ada.localParticipant.setCameraEnabled(true), (e) => e.reason === "device");
  assert.equal(events.of("error")[0].args[0].reason, "device");
  assert.equal(ada.localParticipant.isCameraEnabled, false);
});


for (const kind of ["video", "audio", "screen"]) {
  for (const cancel of ["leave", "disable"]) {
    test(`pending ${kind} permission is cancelled by ${cancel}`, async () => {
      let grant;
      const track = new FakeTrack(kind === "audio" ? "audio" : "video");
      const request = () => new Promise(resolve => { grant = () => resolve({getVideoTracks: () => [track], getAudioTracks: () => [track]}); });
      const room = new Room({url: "https://meet.test/room", mediaDevices: {getUserMedia: request, getDisplayMedia: request}});
      const toggle = kind === "audio" ? "setMicrophoneEnabled" : kind === "video" ? "setCameraEnabled" : "setScreenShareEnabled";
      const pending = room.localParticipant[toggle](true);
      if (cancel === "leave") await room.leave();
      else await room.localParticipant[toggle](false);
      grant(); await pending;
      assert.equal(track.readyState, "ended");
      assert.equal(room.localParticipant.tracks.size, 0);
      await room.leave();
    });
  }
}

test("microphone device selection replaces an already open device", async () => {
  const t = await setup(); const r = t.make("Ada");
  try {
    await r.localParticipant.setMicrophoneEnabled(true, {deviceId: "mic1"});
    const old = r.localParticipant.audioTrack.mediaStreamTrack;
    await r.localParticipant.setMicrophoneEnabled(true, {deviceId: "mic2"});
    assert.equal(r.localParticipant.audioTrack.mediaStreamTrack.label, "mic2");
    assert.equal(old.readyState, "ended");
  } finally { await t.done(); }
});

test("namespace rejection closes its connected media session", async () => {
  const t = await setup(); let session;
  const r = t.make("Ada", {media: {connect: async () => session = {publishNamespace: async () => {throw Error("denied");}, close() {this.closed = true;}}}});
  try {
    await r.join();
    await until(() => r.mediaState === "failed");
    assert.equal(session.closed, true);
  } finally { await t.done(); }
});

test("an interrupted subscription retries the same advertised run", async () => {
  const t = await setup(); const a = t.make("Ada"), b = t.make("Bob");
  try {
    await a.join(); await b.join();
    await a.localParticipant.setCameraEnabled(true);
    const track = await until(() => [...b.participants.values()][0]?.videoTrack.state === "live" && [...b.participants.values()][0].videoTrack);
    const player = track.player, run = track.run;
    player.end();
    await until(() => track.player && track.player !== player && track.state === "live");
    assert.equal(track.run, run);
  } finally { await t.done(); }
});

for (const kind of ["video", "audio", "screen"]) {
  for (const cancel of ["leave", "disable", "replace"]) {
    test(`${kind} installation rechecks cancellation across acquisition continuations (${cancel})`, async () => {
      // Sweep each microtask boundary, including the gap after acquisition's
      // check but before its caller installs the track.
      for (let boundary = 0; boundary < 12; boundary++) {
        let grant;
        const owned = new FakeTrack(kind === "audio" ? "audio" : "video");
        const replacement = new FakeTrack(owned.kind);
        const request = () => new Promise(resolve => { grant = () => resolve({getVideoTracks: () => [owned], getAudioTracks: () => [owned]}); });
        const room = new Room({url: "https://meet.test/room", mediaDevices: {getUserMedia: request, getDisplayMedia: request}});
        const toggle = kind === "audio" ? "setMicrophoneEnabled" : kind === "video" ? "setCameraEnabled" : "setScreenShareEnabled";
        const pending = room.localParticipant[toggle](true);
        grant();
        let remaining = boundary;
        let cancelled, wasInstalled;
        const schedule = () => {
          if (remaining-- > 0) return queueMicrotask(schedule);
          wasInstalled = room.localParticipant.tracks.has(kind);
          cancelled = cancel === "leave" ? room.leave() : cancel === "disable" ? room.localParticipant[toggle](false) : room.localParticipant.publishTrack(kind, replacement);
        };
        queueMicrotask(schedule);
        await pending;
        await tick();
        await cancelled;
        if (kind === "audio" && cancel === "disable" && wasInstalled) {
          // Muting an installed microphone intentionally retains the device.
          assert.equal(owned.enabled, false);
          assert.equal(room.localParticipant.audioTrack.mediaStreamTrack, owned);
          await room.leave();
          continue;
        }
        assert.equal(owned.readyState, "ended", `owned ${kind} survived boundary ${boundary}`);
        if (cancel === "replace") {
          assert.equal(room.localParticipant.tracks.get(kind).mediaStreamTrack, replacement);
          assert.equal(replacement.readyState, "live");
        } else assert.equal(room.localParticipant.tracks.size, 0);
        await room.leave();
      }
    });
  }
}

function networkEvents() {
  const target = new EventTarget();
  const oldAdd = globalThis.addEventListener, oldRemove = globalThis.removeEventListener;
  globalThis.addEventListener = target.addEventListener.bind(target);
  globalThis.removeEventListener = target.removeEventListener.bind(target);
  return { target, restore() { globalThis.addEventListener = oldAdd; globalThis.removeEventListener = oldRemove; } };
}

test("a network switch replaces open media, republishes tracks and resubscribes without duplicating people", async () => {
  const net = networkEvents(), t = await setup();
  const ada = t.make("Ada"), bob = t.make("Bob");
  try {
    await ada.join(); await bob.join();
    await ada.localParticipant.setCameraEnabled(true);
    await ada.localParticipant.setMicrophoneEnabled(true);
    await until(() => [...bob.participants.values()][0]?.videoTrack.state === "live");
    const id = ada.localParticipant.id, camera = ada.localParticipant.videoTrack.mediaStreamTrack;
    const run = ada.localParticipant.videoTrack.run;
    const old = [...t.moq.sessions];
    net.target.dispatchEvent(new Event("online"));
    net.target.dispatchEvent(new Event("online"));
    await until(() => t.moq.sessions.length === 4 && old.every(s => !s.open));
    await until(() => ada.localParticipant.videoTrack.run > run && [...bob.participants.values()][0]?.videoTrack.state === "live");
    assert.equal(ada.localParticipant.id, id);
    assert.equal(ada.localParticipant.videoTrack.mediaStreamTrack, camera);
    assert.equal(camera.readyState, "live");
    assert.equal((await t.server.room(t.id).core.info()).count, 2);
    await tick(300);
    assert.equal(t.moq.sessions.length, 4, "duplicate network notifications coalesce");
  } finally { await t.done(); net.restore(); }
});

test("signaling recovery replaces media even when no network event or media close arrives", async () => {
  const t = await setup(); const a = t.make("Ada");
  try {
    await a.join(); await until(() => a.mediaState === "connected");
    const id = a.localParticipant.id, first = t.moq.sessions[0];
    [...t.server.sockets][0].vanish();
    await until(() => t.moq.sessions.length === 2 && a.mediaState === "connected");
    assert.equal(first.open, false);
    assert.equal(a.localParticipant.id, id);
  } finally { await t.done(); }
});

test("a startup deadline retries a hanging custom connect and closes a late result", async () => {
  const t = await setup(); let complete, signal, calls = 0;
  const a = t.make("Ada", {mediaConnectTimeoutMs: 30, media: {connect: (_url, options) => {
    calls++; signal = options.signal;
    if (calls === 1) return new Promise(resolve => complete = resolve);
    return t.moq.connect();
  }}});
  try {
    const errors = []; a.on("error", e => errors.push(e));
    await a.join();
    await until(() => signal?.aborted);
    assert.ok(errors.some(e => /timed out/.test(e.message)));
    await until(() => calls === 2 && a.mediaState === "connected");
    const good = t.moq.sessions[0];
    const late = await t.moq.connect(); complete(late);
    await until(() => !late.open);
    assert.equal(good.open, true);
    assert.equal(a.mediaState, "connected");
  } finally { await t.done(); }
});

test("namespace startup times out, closes its session, and retries", async () => {
  const t = await setup(); let first, calls = 0;
  const a = t.make("Ada", {mediaConnectTimeoutMs: 30, media: {connect: async () => {
    const session = await t.moq.connect();
    if (++calls === 1) { first = session; session.publishNamespace = () => new Promise(() => {}); }
    return session;
  }}});
  try {
    await a.join();
    await until(() => first && !first.open);
    await until(() => calls === 2 && a.mediaState === "connected");
  } finally { await t.done(); }
});

test("leaving cancels a hanging connection and closes any late session", async () => {
  const t = await setup(); let complete, signal;
  const a = t.make("Ada", {media: {connect: (_url, options) => { signal = options.signal; return new Promise(resolve => complete = resolve); }}});
  await a.join(); await until(() => !!signal);
  await a.leave();
  assert.equal(signal.aborted, true);
  const late = await t.moq.connect(); complete(late);
  await until(() => !late.open);
  assert.equal(a.mediaState, "off");
});

test("a network switch invalidates pending namespace startup; its late failure cannot drop the replacement", async () => {
  const net = networkEvents(), t = await setup(); let rejectOld, first, calls = 0;
  const a = t.make("Ada", {media: {connect: async () => {
    const s = await t.moq.connect();
    if (++calls === 1) { first = s; s.publishNamespace = () => new Promise((_resolve, reject) => rejectOld = reject); }
    return s;
  }}});
  try {
    await a.join(); await until(() => !!rejectOld);
    net.target.dispatchEvent(new Event("online"));
    await until(() => calls === 2 && a.mediaState === "connected");
    assert.equal(first.open, false);
    rejectOld(new Error("old network failed"));
    await tick(20);
    assert.equal(a.mediaState, "connected");
    assert.equal(t.moq.sessions[1].open, true);
  } finally { await t.done(); net.restore(); }
});

test("a stalled incoming media path recovers without network events or transport closure", async () => {
  const t = await setup();
  const a = t.make("Ada", {mediaStallTimeoutMs: 60}), b = t.make("Bob");
  try {
    await a.join(); await b.join();
    await b.localParticipant.setCameraEnabled(true);
    await until(() => [...a.participants.values()][0]?.videoTrack.state === "live");
    const first = t.moq.sessions.find(s => s.announced[0]?.endsWith(a.localParticipant.id));
    const id = a.localParticipant.id;
    // FakePlayer emits a first frame but no subsequent frames: a half-open
    // path. No online event, socket drop, or session.closed signal is sent.
    await until(() => !first.open && t.moq.sessions.length >= 3);
    await until(() => [...a.participants.values()][0]?.videoTrack.state === "live");
    assert.equal(a.localParticipant.id, id);
    assert.equal(a.mediaState, "connected");
  } finally { await t.done(); }
});

test("quiet rooms do not trigger the media watchdog or retry after leaving", async () => {
  const net = networkEvents(), t = await setup(); const a = t.make("Ada", {mediaStallTimeoutMs: 30});
  try {
    await a.join(); await until(() => a.mediaState === "connected");
    await tick(120);
    assert.equal(t.moq.sessions.length, 1);
    net.target.dispatchEvent(new Event("online"));
    await a.leave();
    await tick(300);
    assert.equal(t.moq.sessions.length, 1);
    assert.equal(a.mediaState, "off");
  } finally { await t.done(); net.restore(); }
});

test("leaving from a media state listener does not install watchdogs or schedule retries", async () => {
  const t = await setup(); const a = t.make("Ada", {mediaStallTimeoutMs: 20});
  a.on("mediaStateChanged", state => { if (state === "connected") a.leave(); });
  await a.join();
  await until(() => a.connectionState === "disconnected");
  await tick(40);
  assert.equal(a.mediaState, "off");
  assert.ok(t.moq.sessions.every(s => !s.open));
  await t.done();
});

test("returning to the foreground preserves a healthy media session", async () => {
  const original = Object.getOwnPropertyDescriptor(globalThis, "document");
  const doc = new EventTarget(); doc.visibilityState = "hidden";
  Object.defineProperty(globalThis, "document", { value: doc, configurable: true });
  const t = await setup(); const a = t.make("Ada");
  try {
    await a.join(); await until(() => a.mediaState === "connected");
    const first = t.moq.sessions[0];
    doc.dispatchEvent(new Event("visibilitychange"));
    await tick(300); assert.equal(t.moq.sessions.length, 1);
    doc.visibilityState = "visible";
    doc.dispatchEvent(new Event("visibilitychange"));
    await tick(350);
    assert.equal(t.moq.sessions.length, 1);
    assert.equal(first.open, true);
  } finally {
    await t.done();
    if (original) Object.defineProperty(globalThis, "document", original);
    else delete globalThis.document;
  }
});


test("a timed-out publisher cannot clear a replacement publisher when it fails late", async () => {
  const t = await setup(); let rejectOld; const publishers = [];
  class Publisher extends FakeVideoPublisher {
    constructor(...args) { super(...args); publishers.push(this); }
    async start(track) {
      if (publishers.length === 1) return new Promise((_resolve, reject) => rejectOld = reject);
      return super.start(track);
    }
    async stop() { if (!this.stopped) await super.stop(); }
  }
  const a = t.make("Ada", {mediaConnectTimeoutMs: 30, media: {...fakeMedia(t.moq), VideoPublisher: Publisher}});
  try {
    await a.localParticipant.setCameraEnabled(true);
    const device = a.localParticipant.videoTrack.mediaStreamTrack;
    await a.join();
    await until(() => publishers.length === 2 && a.localParticipant.videoTrack.published);
    const replacement = a.localParticipant.videoTrack.publisher;
    rejectOld(new Error("old publisher failed late"));
    await tick(20);
    assert.equal(a.localParticipant.videoTrack.publisher, replacement);
    assert.equal(a.localParticipant.videoTrack.published, true);
    assert.equal(device.readyState, "live");
  } finally { await t.done(); }
});

test("network estimate changes preserve media but interface changes replace it", async () => {
  const connection = new EventTarget();
  connection.type = "wifi";
  const descriptor = Object.getOwnPropertyDescriptor(navigator, "connection");
  Object.defineProperty(navigator, "connection", { value: connection, configurable: true });
  const t = await setup();
  const a = t.make("Ada");
  try {
    await a.join();
    await until(() => a.mediaState === "connected");
    const first = t.moq.sessions[0];
    connection.dispatchEvent(new Event("change"));
    await tick(350);
    assert.equal(t.moq.sessions.length, 1);
    assert.equal(first.open, true);
    connection.type = "cellular";
    connection.dispatchEvent(new Event("change"));
    await until(() => t.moq.sessions.length === 2 && a.mediaState === "connected");
    assert.equal(first.open, false);
  } finally {
    await t.done();
    if (descriptor) Object.defineProperty(navigator, "connection", descriptor);
    else delete navigator.connection;
  }
});

/** The server end of a person's open WebSocket, found by their name. */
const socketOf = (t, name) => [...t.server.sockets].find((s) => s.readyState === 1 && s.sent.some((m) => m.includes(`"${name}"`)));

test("someone whose connection drops is shown as away, not gone, until they are back", async () => {
  const t = await setup();
  const ada = t.make("Ada"), bob = t.make("Bob");
  const adaEvents = record(ada);
  const away = [];
  ada.on("participantUpdated", (p, changed) => changed.includes("isAway") && away.push(p.isAway));
  try {
    await ada.join(); await bob.join();
    await until(() => ada.participants.size === 1);
    const seen = [...ada.participants.values()][0];
    socketOf(t, "Bob").drop();
    await until(() => away.length >= 2, "away, then back", 5000);
    assert.deepEqual(away, [true, false]);
    assert.equal(adaEvents.of("participantLeft").length, 0);
    assert.equal(ada.participants.get(seen.id), seen);
    assert.equal(seen.isAway, false);
  } finally { await t.done(); }
});

test("someone away who does not come back leaves when the room says so", async () => {
  const t = await setup({ options: { leaveGraceMs: 50 } });
  const ada = t.make("Ada");
  let connects = 0;
  // Bob's second connection goes to a room that does not exist, so he never comes back.
  const Once = class extends t.server.WebSocket {
    constructor(url) { super(connects++ ? String(url).replace(t.id, "zzz-zzz-zzz") : url); }
  };
  const bob = t.make("Bob", { WebSocket: Once });
  const adaEvents = record(ada);
  try {
    await ada.join(); await bob.join();
    await until(() => ada.participants.size === 1);
    socketOf(t, "Bob").drop();
    await until(() => [...ada.participants.values()][0]?.isAway, "Bob away");
    await until(() => bob.connectionState === "disconnected", "Bob gives up");
    assert.equal(adaEvents.of("participantLeft").length, 0);
    await tick(60);
    await t.server.room(t.id).tick(Date.now());
    await until(() => ada.participants.size === 0, "Bob gone");
    assert.equal(adaEvents.of("participantLeft").length, 1);
  } finally { await t.done(); }
});

test("everyone sees who cannot reach the relay, and when they get through", async () => {
  const t = await setup();
  const ada = t.make("Ada"), bob = t.make("Bob");
  try {
    await ada.join(); await until(() => ada.mediaState === "connected");
    const adaSelf = ada.localParticipant;
    assert.equal(adaSelf.mediaState, "connected");
    t.moq.failConnects = 1000;
    await bob.join();
    await until(() => bob.mediaState === "failed", "Bob failed");
    assert.ok(bob.mediaFailures >= 1);
    assert.ok(bob.mediaError instanceof MeetError);
    assert.equal(bob.localParticipant.mediaState, "failed");
    await until(() => [...ada.participants.values()][0]?.mediaState === "failed", "Ada sees Bob failed");
    assert.equal([...bob.participants.values()][0].mediaState, "connected", "Bob sees Ada connected");
    t.moq.failConnects = 0;
    await until(() => bob.mediaState === "connected", "Bob connects", 5000);
    assert.equal(bob.mediaFailures, 0);
    assert.equal(bob.mediaError, null);
    await until(() => [...ada.participants.values()][0]?.mediaState === "connected", "Ada sees Bob connected");
  } finally { await t.done(); }
});

test("media that drops after working shows reconnecting, not failed, at first", async () => {
  const t = await setup();
  const ada = t.make("Ada");
  try {
    await ada.join(); await until(() => ada.mediaState === "connected");
    t.moq.failConnects = 1;
    t.moq.sessions[0].close(0, "gone");
    await until(() => ada.mediaFailures === 1, "one failed reconnect");
    assert.equal(ada.mediaState, "reconnecting");
    await until(() => ada.mediaState === "connected", "back", 5000);
  } finally { await t.done(); }
});

test("when a fresh media connection gets nothing either, it is not restarted again and again", async () => {
  const t = await setup();
  const a = t.make("Ada", { mediaStallTimeoutMs: 60 }), b = t.make("Bob");
  try {
    await a.join(); await b.join();
    await b.localParticipant.setCameraEnabled(true);
    await until(() => [...a.participants.values()][0]?.videoTrack.state === "live");
    const mine = () => t.moq.sessions.filter((s) => s.announced[0]?.endsWith(a.localParticipant.id)).length;
    // Bob's network is gone, but the room has not noticed yet.
    t.moq.silent = true;
    await until(() => mine() === 2, "one restart");
    await until(() => a.mediaState === "connected");
    await tick(400);
    assert.equal(mine(), 2, "no restart loop");
    assert.equal(a.mediaState, "connected");
  } finally { await t.done(); }
});
