// The moqqy.com Worker for the Meet browser test (e2e/meet.mjs), and only
// for it: never deployed.
//
// A headless browser cannot be relied on to pass a real Turnstile check, so
// here creating a meeting skips the check. Everything else is the real
// Worker and the real MeetRoom Durable Object.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

import worker, { MeetRoom } from "../worker/index.js";
import { meetingCode } from "../worker/meet.js";

export { MeetRoom };

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/api/meet/config") {
      const config = await (await worker.fetch(request, env, ctx)).json();
      // The page runs Turnstile's always-pass test key; its token is not checked here.
      return Response.json({ ...config, create: { turnstileSiteKey: "1x00000000000000000000AA" } });
    }
    if (url.pathname === "/api/meet" && request.method === "POST") {
      const code = meetingCode();
      const room = env.MEET_ROOM.get(env.MEET_ROOM.idFromName(code));
      await room.fetch("https://room/create", { method: "POST", headers: { "X-Meet-Code": code } });
      return Response.json({ code, url: new URL(`/meet/${code}`, url).toString() }, { status: 201 });
    }
    return worker.fetch(request, env, ctx);
  },
};
