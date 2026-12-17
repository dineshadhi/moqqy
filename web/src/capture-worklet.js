// An AudioWorklet that hands microphone samples, mixed to mono, back to the
// page in blocks of 1024. Used by audio.js where the browser has no
// MediaStreamTrackProcessor (Firefox, Safari).
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

const BLOCK = 1024;

class MoqqyCapture extends AudioWorkletProcessor {
  constructor() {
    super();
    this.block = new Float32Array(BLOCK);
    this.filled = 0;
  }

  process(inputs) {
    const channels = inputs[0];
    if (!channels || channels.length === 0) return true;
    const frames = channels[0].length;
    for (let i = 0; i < frames; i++) {
      let sum = 0;
      for (const channel of channels) sum += channel[i];
      this.block[this.filled++] = sum / channels.length;
      if (this.filled === BLOCK) {
        this.port.postMessage(this.block, [this.block.buffer]);
        this.block = new Float32Array(BLOCK);
        this.filled = 0;
      }
    }
    return true;
  }
}

registerProcessor("moqqy-capture", MoqqyCapture);
