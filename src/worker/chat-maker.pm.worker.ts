import { ChatMakerWorker } from './chat-maker-worker-core';

// postMessage transport entry: plain structured-clone messaging, no
// SharedArrayBuffer, no JSON serializer. Works even without crossOriginIsolated.
// Main -> worker: { type, payload }  ;  worker -> main: { event, data }.
const worker = new ChatMakerWorker();
worker.setEmitter((event, data) => (self as any).postMessage({ event, data }));

(self as any).onmessage = (e: MessageEvent) => {
  const m = e.data;
  if (m && typeof m.type === 'string') worker.onEvent(m.type, m.payload);
};
