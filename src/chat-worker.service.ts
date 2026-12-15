import { Injectable, signal } from '@angular/core';
import { Subject } from 'rxjs';
import { SharedMessageRingBufferReader, SharedMessageRingBufferWriter } from './ring';
import type { HtmlOp } from '@adsq/chat-maker-core/runtime';

export type WorkerConfig = {
  idField?: string | null;
  roleField?: string | null;
  contentField?: string | null;
  splitOnRoleChange?: boolean;
};

export type FieldDeltaEvent = {
  id: string;
  path: string;
  ops: HtmlOp[];
  reset?: boolean;
  complete?: boolean;
};

export type StreamConfig = {
  url: string;
  method?: 'GET' | 'POST';
  headers?: Record<string, string>;
  body?: any;
  streamId?: string;
  protocol?: 'ndjson' | 'sse';
};

export type StreamEvent = {
  streamId: string;
  error?: string;
  reason?: string;
};

// Shared state shape for bidirectional communication
type WorkerEventEnvelope = { kind: 'event'; event: string; data: any };

@Injectable()
export class ChatWorkerService {
  private ring?: {
    send: SharedMessageRingBufferWriter;
    receive: SharedMessageRingBufferReader;
    signal: AbortSignal;
    close: () => void;
  };
  private readonly encoder = new TextEncoder();
  private ready = false;
  private pendingChunks: any[] = [];
  private registeredKeys = new Set<string>();
  private currentConfig: WorkerConfig | null = null;
  private commandChain: Promise<void> = Promise.resolve();
  private pmWorker: Worker | null = null;
  private transport: 'ring' | 'postmessage' | 'postmessage-guarded' = 'ring';

  active = signal(false);

  // Existing subjects for Angular consumption
  fieldDeltas$ = new Subject<FieldDeltaEvent>();
  messageUpserts$ = new Subject<any>();

  // Stream events
  streamStarted$ = new Subject<StreamEvent>();
  streamEnded$ = new Subject<StreamEvent>();
  streamError$ = new Subject<StreamEvent>();
  streamStopped$ = new Subject<StreamEvent>();

  isActive(): boolean {
    return this.active();
  }

  start(config: WorkerConfig, transport: 'ring' | 'postmessage' | 'postmessage-guarded' = 'ring'): boolean {
    this.currentConfig = config;
    if (this.pmWorker && this.active()) {
      if (this.transport === transport) {
        this.sendCommand('config', config);
        return true;
      }
      // Transport switched at runtime — tear down and restart with the new one.
      this.stop();
    }
    this.transport = transport;
    if (transport !== 'ring') {
      return this.startPostMessage(config);
    }
    if (!this.canUseWorker()) return false;

    try {
      const commands = new SharedArrayBuffer(1024 * 1024);
      const events = new SharedArrayBuffer(1024 * 1024);
      const controller = new AbortController();
      const worker = new Worker(new URL('./chat-maker.worker.mjs', import.meta.url), { type: 'module' });
      this.pmWorker = worker;
      this.ring = {
        send: new SharedMessageRingBufferWriter(commands),
        receive: new SharedMessageRingBufferReader(events),
        signal: controller.signal,
        close: () => {
          controller.abort();
          Atomics.notify(new Int32Array(commands, 0, 2), 1);
          Atomics.notify(new Int32Array(events, 0, 2), 0);
        },
      };
      worker.onerror = () => this.handleWorkerError();
      worker.onmessage = e => { if(e.data?.type === 'ring-error') this.handleWorkerError(); };
      worker.postMessage({commands, events});
      void this.consumeEvents(this.ring.receive, controller.signal);
    } catch {
      this.stop();
      return false;
    }

    this.active.set(true);
    this.ready = false;
    this.sendCommand('reset', null);
    this.sendCommand('config', config);
    this.ready = true;
    this.flushPending();

    return true;
  }

  private async consumeEvents(reader: SharedMessageRingBufferReader, signal: AbortSignal) {
    const decoder = new TextDecoder();
    try {
      while (!signal.aborted) {
        const bytes = await reader.readAsync(signal);
        if (signal.aborted) return;
        const msg: WorkerEventEnvelope = JSON.parse(decoder.decode(bytes));
        if (msg.kind === 'event') this.handleWorkerEvent({type: msg.event, payload: msg.data});
      }
    } catch {
      if (!signal.aborted) this.handleWorkerError();
    }
  }

  // postMessage transport: plain Worker, structured clone, no SAB / no JSON
  // serializer. Does not require crossOriginIsolated.
  private startPostMessage(config: WorkerConfig): boolean {
    if (typeof Worker === 'undefined') return false;
    try {
      this.pmWorker = this.transport === 'postmessage-guarded' ? new Worker(new URL('./chat-maker.guarded.worker.mjs', import.meta.url), { type: 'module' }) : new Worker(new URL('./chat-maker.pm.worker.mjs', import.meta.url), { type: 'module' });
    } catch {
      this.pmWorker = null;
      this.active.set(false);
      return false;
    }
    this.pmWorker.onmessage = (e: MessageEvent) => {
      const msg = e.data;
      if (msg?.event === 'batch' && Array.isArray(msg.data)) {
        for (const packet of msg.data) if (typeof packet?.event === 'string') this.handleWorkerEvent({type: packet.event, payload: packet.data});
      } else if (msg && typeof msg.event === 'string') {
        this.handleWorkerEvent({ type: msg.event, payload: msg.data });
      }
    };
    this.pmWorker.onerror = () => this.handleWorkerError();

    this.active.set(true);
    this.ready = false;
    this.sendCommand('reset', null);
    this.sendCommand('config', config);
    this.ready = true;
    this.flushPending();
    return true;
  }

  private handleWorkerEvent(event: { type: string; payload?: any }) {
    switch (event.type) {
      case 'field_delta':
        this.fieldDeltas$.next(event.payload);
        break;
      case 'message_upsert':
        this.messageUpserts$.next(event.payload);
        break;
      case 'stream_started':
        this.streamStarted$.next(event.payload);
        break;
      case 'stream_ended':
        this.streamEnded$.next(event.payload);
        break;
      case 'stream_error':
        this.streamError$.next(event.payload);
        break;
      case 'stream_stopped':
        this.streamStopped$.next(event.payload);
        break;
    }
  }

  stop(): void {
    this.active.set(false);
    this.ready = false;
    this.pendingChunks.length = 0;
    this.registeredKeys.clear();
    this.commandChain = Promise.resolve();
    this.ring?.close();
    this.ring = undefined;
    if (this.pmWorker) {
      this.pmWorker.terminate();
      this.pmWorker = null;
    }
  }

  // Send command through shared state (main -> worker)
  private sendCommand(type: string, payload: any): void {
    if (this.transport !== 'ring') {
      const w = this.pmWorker;
      if (!w) return;
      try { w.postMessage({ type, payload }); } catch { this.handleWorkerError(); }
      return;
    }
    const ring = this.ring;
    if (!ring) return;
    this.commandChain = this.commandChain
      .then(() => ring.send.writeAsync(this.encoder.encode(JSON.stringify({type, payload})), ring.signal))
      .catch(() => { if (!ring.signal.aborted) this.handleWorkerError(); });
  }

  sendChunk(chunk: any): void {
    if (!this.active()) return;
    if (!this.ready) {
      this.pendingChunks.push(chunk);
      return;
    }
    this.sendCommand('chunk', chunk);
  }

  registerField(id: string, path: string, type: 'markdown' | 'text' | 'code' | 'json' = 'markdown'): void {
    if (!this.active()) return;
    const key = `${id}::${path}`;
    if (this.registeredKeys.has(key)) return;
    this.registeredKeys.add(key);
    this.sendCommand('register', { id, path, type });
  }

  unregisterField(id: string, path: string): void {
    if (!this.active()) return;
    const key = `${id}::${path}`;
    if (!this.registeredKeys.has(key)) return;
    this.registeredKeys.delete(key);
    this.sendCommand('unregister', { id, path });
  }

  // ============ STREAM METHODS ============

  startStream(config: StreamConfig): string {
    if (!this.active()) {
      throw new Error('Worker not active');
    }
    const streamId = config.streamId || crypto.randomUUID();
    this.sendCommand('start_stream', { ...config, streamId });
    return streamId;
  }

  stopStream(streamId: string): void {
    if (!this.active()) return;
    this.sendCommand('stop_stream', { streamId });
  }

  stopAllStreams(): void {
    if (!this.active()) return;
    this.sendCommand('stop_all_streams', null);
  }

  reset(): void {
    if (!this.active()) return;
    this.sendCommand('reset', null);
  }

  private flushPending(): void {
    if (!this.ready) return;
    if (this.pendingChunks.length === 0) return;
    const list = this.pendingChunks.splice(0, this.pendingChunks.length);
    for (const c of list) {
      this.sendChunk(c);
    }
  }

  private canUseWorker(): boolean {
    try {
      const hasSAB = typeof SharedArrayBuffer !== 'undefined';
      const iso = (globalThis as any).crossOriginIsolated === true;
      const hasAtomics = typeof Atomics !== 'undefined';
      return hasSAB && iso && hasAtomics;
    } catch {
      return false;
    }
  }

  private handleWorkerError(): void {
    this.stop();
  }
}
