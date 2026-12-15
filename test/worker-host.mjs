import { parentPort, workerData } from 'node:worker_threads';
globalThis.self = globalThis;
globalThis.postMessage = packet => parentPort.postMessage(packet);
await import(workerData);
parentPort.on('message', data => self.onmessage({data}));
