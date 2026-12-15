import { ChatMakerWorker } from './chat-maker-worker-core';
import { SharedMessageRingBufferReader, SharedMessageRingBufferWriter } from '../ring';

// Single producer and single consumer in each direction. No generic RPC or
// dynamic-code executor is needed for the chat protocol.
self.onmessage = async ({ data }: MessageEvent) => {
  self.onmessage = null;
  const commands = new SharedMessageRingBufferReader(data.commands);
  const events = new SharedMessageRingBufferWriter(data.events);
  const encoder = new TextEncoder(), decoder = new TextDecoder();
  const worker = new ChatMakerWorker();
  worker.setEmitter((event, payload) =>
    events.writeAsync(encoder.encode(JSON.stringify({ kind: 'event', event, data: payload })))
      .catch(() => self.postMessage({ type: 'ring-error' })));
  try {
    for (;;) {
      const entry = JSON.parse(decoder.decode(await commands.readAsync()));
      worker.onEvent(entry.type, entry.payload);
    }
  } catch {
    self.postMessage({ type: 'ring-error' });
  }
};
