// Opening cameras, microphones and screens with settings that suit calls.
// The Room uses these when you turn a device on; you can use them too, for
// a preview before joining or a device picker.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

export const CAMERA_CONSTRAINTS = Object.freeze({ width: { ideal: 1280 }, height: { ideal: 720 }, frameRate: { ideal: 30 } });
export const MICROPHONE_CONSTRAINTS = Object.freeze({ echoCancellation: true, noiseSuppression: true, autoGainControl: true, channelCount: 1 });
export const SCREEN_CONSTRAINTS = Object.freeze({ frameRate: { ideal: 15, max: 30 } });

const devices = (mediaDevices) => {
  const d = mediaDevices ?? globalThis.navigator?.mediaDevices;
  if (!d?.getUserMedia) throw new Error("This browser cannot use a camera or microphone here (it needs HTTPS or localhost).");
  return d;
};

async function open(kind, deviceId, base, mediaDevices) {
  const d = devices(mediaDevices);
  const get = async (constraints) => {
    const stream = await d.getUserMedia({ [kind]: constraints });
    return kind === "video" ? stream.getVideoTracks()[0] : stream.getAudioTracks()[0];
  };
  if (deviceId) {
    try {
      return await get({ ...base, deviceId: { exact: deviceId } });
    } catch (e) {
      // The chosen device is gone: use the default one.
      if (e?.name !== "OverconstrainedError" && e?.name !== "NotFoundError") throw e;
    }
  }
  return get(base);
}

/** Opens a camera (the default one, or `deviceId`). Resolves with its MediaStreamTrack. */
export function openCamera({ deviceId, constraints = CAMERA_CONSTRAINTS, mediaDevices } = {}) {
  return open("video", deviceId, constraints, mediaDevices);
}

/** Opens a microphone with echo cancellation and noise suppression. Resolves with its MediaStreamTrack. */
export function openMicrophone({ deviceId, constraints = MICROPHONE_CONSTRAINTS, mediaDevices } = {}) {
  return open("audio", deviceId, constraints, mediaDevices);
}

/** Asks to share a screen, window or tab. Resolves with its MediaStreamTrack. */
export async function openScreen({ constraints = SCREEN_CONSTRAINTS, mediaDevices } = {}) {
  const d = mediaDevices ?? globalThis.navigator?.mediaDevices;
  if (!d?.getDisplayMedia) throw new Error("This browser cannot share a screen.");
  const stream = await d.getDisplayMedia({ video: constraints, audio: false });
  const [track] = stream.getVideoTracks();
  if ("contentHint" in track) track.contentHint = "detail";
  return track;
}

/** The cameras and microphones, for a picker. Labels are empty until the page has been allowed one. */
export async function listDevices({ mediaDevices } = {}) {
  const all = await devices(mediaDevices).enumerateDevices();
  return {
    cameras: all.filter((d) => d.kind === "videoinput"),
    microphones: all.filter((d) => d.kind === "audioinput"),
    speakers: all.filter((d) => d.kind === "audiooutput"),
  };
}
