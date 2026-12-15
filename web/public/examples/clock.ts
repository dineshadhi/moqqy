import { MoqSession } from "../js/moqqy/session.js";

export async function readClock(url: string): Promise<void> {
  const session = await MoqSession.connect(url);
  const decoder = new TextDecoder();

  try {
    const track = await session.subscribe("moqqy/clock", "now", {
      filter: { type: "largest-object" },
    });

    for await (const { payload } of track) {
      console.log(decoder.decode(payload));
    }
  } finally {
    session.close();
  }
}
