import { Injectable, signal } from '@angular/core';
import { Subject } from 'rxjs';
import { SharedMessageRingBufferReader, SharedMessageRingBufferWriter } from './ring';
import { type ChatEngineOptions, rowKey, type ChatRow, type FieldPatch } from '@adsq/chat-maker-core/runtime';
import { applyRowPatch, type RowPatch } from './row-patches';

export type WorkerConfig = ChatEngineOptions;

export type FieldDeltaEvent = FieldPatch & {
  id: string;
  path: string;
  role?: string;
  slot?: string;
};

export type StreamConfig = {
  url: string;
  method?: 'GET' | 'POST';
  headers?: Record<string, string>;
  body?: unknown;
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
  private readonly registered = new Map<string, {
    id: string; path: string; role?: string; slot?: string; type: string;
  }>();
  private readonly sinks = new Map<string, (event: FieldDeltaEvent) => void>();
  private readonly streams = new Set<string>();
  private sequence = 0;
  private waiting = 0;
  private readonly stopping = new Map<string, number>();
  private resetBeforeStart = false;
  private lastEnded?: string;
  private commandChain: Promise<void> = Promise.resolve();
  private pmWorker: Worker | null = null;
  private transport: 'ring' | 'postmessage' | 'postmessage-guarded' = 'ring';

  active = signal(false);

  // Existing subjects for Angular consumption
  fieldDeltas$ = new Subject<FieldDeltaEvent>();
  messageUpserts$ = new Subject<ChatRow>();
  private readonly rows = new Map<string,ChatRow>();
  private readonly restored = new Set<string>();
  private split = false;

  // Stream events
  streamStarted$ = new Subject<StreamEvent>();
  streamEnded$ = new Subject<StreamEvent>();
  streamError$ = new Subject<StreamEvent>();
  streamStopped$ = new Subject<StreamEvent>();

  isActive(): boolean {
    return this.active();
  }

  start(config: WorkerConfig, transport: 'ring' | 'postmessage' | 'postmessage-guarded' = 'ring', history?: readonly object[]): boolean {
    // A structured-clone port keeps the worker available on browsers without
    // asynchronous atomic waits. Never poll an idle queue with zero-delay timers.
    if (transport === 'ring' && this.canUseWorker() && typeof Atomics.waitAsync !== 'function') {
      transport = 'postmessage';
    }
    if (this.split !== !!config.splitOnRoleChange) this.rows.clear();
    this.split = !!config.splitOnRoleChange;
    if (this.pmWorker) {
      if (this.transport === transport) {
        this.sendCommand('config', config);
        return true;
      }
      // A transport change can leave Angular's active signal true by the
      // next render pass. Re-register mounted slots on the new worker now.
      const fields = [...this.registered];
      const sinks = [...this.sinks];
      this.stop();
      for (const [key,sink] of sinks) this.sinks.set(key,sink);
      for (const [key,field] of fields) this.registered.set(key,field);
    }
    this.transport = transport;
    const started = transport === 'ring' ? this.startRing() : this.startPostMessage();
    if (!started) {
      this.stop();
      return false;
    }
    this.active.set(true);
    this.ready = false;
    this.sendCommand('reset', null);
    this.sendCommand('config', config);
    if (history?.length) this.setMessages(history);
    for (const field of this.registered.values()) this.sendCommand('register', field);
    if (!this.pmWorker) return false;
    this.ready = true;
    this.flushPending();
    return true;
  }

  private startRing(): boolean {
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
      worker.onerror = worker.onmessageerror = () => {
        if (worker === this.pmWorker) this.handleWorkerError();
      };
      worker.onmessage = e => {
        if (worker === this.pmWorker && e.data?.type === 'ring-error') this.handleWorkerError();
      };
      worker.postMessage({commands, events});
      void this.consumeEvents(this.ring.receive, controller.signal);
    } catch {
      this.stop();
      return false;
    }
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
  private startPostMessage(): boolean {
    if (typeof Worker === 'undefined') return false;
    try {
      this.pmWorker = this.transport === 'postmessage-guarded' ? new Worker(new URL('./chat-maker.guarded.worker.mjs', import.meta.url), { type: 'module' }) : new Worker(new URL('./chat-maker.pm.worker.mjs', import.meta.url), { type: 'module' });
    } catch {
      this.pmWorker = null;
      this.active.set(false);
      return false;
    }
    const worker = this.pmWorker;
    worker.onmessage = (e: MessageEvent) => {
      if (worker !== this.pmWorker) return;
      const msg = e.data;
      if (msg?.event === 'batch' && Array.isArray(msg.data)) {
        for (const packet of msg.data) {
          if (worker !== this.pmWorker) return;
          if (typeof packet?.event === 'string') this.handleWorkerEvent({type: packet.event, payload: packet.data});
        }
      } else if (msg && typeof msg.event === 'string') {
        this.handleWorkerEvent({ type: msg.event, payload: msg.data });
      }
    };
    worker.onerror = worker.onmessageerror = () => {
      if (worker === this.pmWorker) this.handleWorkerError();
    };

    return true;
  }

  /** An explicit host snapshot wins over a late result from an in-flight
   * fetch for the same row. Do not cancel or discard unrelated messages. */
  restoreRow(key: string): void {
    if (this.streams.size) this.restored.add(key);
  }

  private deliverField(key: string, patch: FieldDeltaEvent): void {
    this.sinks.get(key)?.(patch);
    if (this.fieldDeltas$.observed) this.fieldDeltas$.next(patch);
  }

  private handleWorkerEvent(event: { type: string; payload?: any }) {
    if (event.type === 'barrier') {
      const {streamId,generation} = event.payload;
      if (streamId && this.stopping.get(streamId) === generation) this.stopping.delete(streamId);
      else if (generation === this.waiting) this.waiting = 0;
      return;
    }
    if (this.waiting || !this.pmWorker) return;
    if (event.type.startsWith('stream_') && this.stopping.has(event.payload?.streamId)) return;
    switch (event.type) {
      case 'field_delta':
        const {id,path,role,slot} = event.payload;
        if (this.restored.has(rowKey(id,role,this.split))) return;
        const fieldKey = JSON.stringify([id,path,role,slot]);
        if (this.registered.has(fieldKey)) this.deliverField(fieldKey,event.payload);
        break;
      case 'message_upsert': {
        const row: ChatRow = event.payload;
        const key = rowKey(row.id,row.role,this.split);
        this.rows.set(key,row);
        if (this.restored.has(key)) return;
        this.messageUpserts$.next(row);
        break;
      }
      case 'message_patch': {
        const owner = this.pmWorker;
        for (const patch of event.payload as RowPatch[]) {
          if (owner !== this.pmWorker || this.waiting) return;
          const before = this.rows.get(patch.key);
          if (!before) continue; // detached generation
          const row = applyRowPatch(before,patch);
          this.rows.set(patch.key,row);
          if (this.restored.has(patch.key)) continue;
          this.messageUpserts$.next(row);
        }
        break;
      }
      case 'stream_started':
        if (this.streams.has(event.payload.streamId)) this.streamStarted$.next(event.payload);
        break;
      case 'stream_ended':
        if (!this.streams.delete(event.payload.streamId)) return;
        if (!this.streams.size) this.restored.clear();
        this.lastEnded = event.payload.streamId;
        this.streamEnded$.next(event.payload);
        break;
      case 'stream_error':
        if (this.streams.has(event.payload.streamId)) this.streamError$.next(event.payload);
        break;
      // Stop notifications are synchronous on the host. A delayed acknowledgement
      // must not mark a subsequent run with the same stream ID as stopped.
    }
  }

  stop(): void {
    this.active.set(false);
    this.ready = false;
    this.pendingChunks.length = 0;
    this.registered.clear();
    this.sinks.clear();
    this.rows.clear();
    this.streams.clear();
    this.restored.clear();
    this.waiting = 0;
    this.stopping.clear();
    this.lastEnded = undefined;
    this.resetBeforeStart = false;
    this.commandChain = Promise.resolve();
    this.ring?.close();
    this.ring = undefined;
    if (this.pmWorker) {
      const worker = this.pmWorker;
      this.pmWorker = null;
      worker.onmessage = worker.onerror = worker.onmessageerror = null;
      worker.terminate();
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

  setMessages(history: readonly object[]): void {
    this.rows.clear();
    this.sendCommand('set_messages',history);
  }

  sendChunk(chunk: unknown): void {
    if (!this.active()) return;
    if (!this.ready) {
      this.pendingChunks.push(chunk);
      return;
    }
    this.sendCommand('chunk', chunk);
  }

  registerField(id: string, path: string, type: 'markdown' | 'text' | 'code' | 'json' = 'markdown',
                role?: string, slot?: string, sink?: (event: FieldDeltaEvent) => void): void {
    if (!this.active()) return;
    const key = JSON.stringify([id,path,role,slot]);
    if (this.registered.has(key)) return;
    const field = {id,path,type,role,slot};
    this.registered.set(key, field);
    if (sink) this.sinks.set(key,sink);
    this.sendCommand('register', field);
  }

  unregisterField(id: string, path: string, role?: string, slot?: string): void {
    if (!this.active()) return;
    const key = JSON.stringify([id,path,role,slot]);
    if (this.registered.delete(key)) {
      this.sinks.delete(key);
      this.sendCommand('unregister', {id,path,role,slot});
    }
  }

  // The worker echoes barriers after preceding commands and buffered events.
  // Never gate the entire queue when another independent stream is still active.
  private fence(): void {
    this.stopping.clear();
    this.waiting = ++this.sequence;
    this.sendCommand('barrier', {generation: this.waiting});
  }

  startStream(config: StreamConfig): string {
    if (!this.active()) throw new Error('Worker not active');
    if (!config.url) throw new Error('Missing stream URL');
    const streamId = config.streamId || crypto.randomUUID();
    if (this.streams.has(streamId)) this.stopStream(streamId);
    if (!this.streams.size && (this.resetBeforeStart || this.lastEnded === streamId)) this.reset();
    this.streams.add(streamId);
    this.sendCommand('start_stream', { ...config, streamId });
    return streamId;
  }

  stopStream(streamId: string): void {
    if (!this.active() || !this.streams.delete(streamId)) return;
    this.sendCommand('stop_stream', {streamId});
    if (this.streams.size === 0) {
      this.restored.clear();
      this.resetBeforeStart = true;
      this.fence();
    } else {
      // Only fence this stream's lifecycle acknowledgements, not valid data
      // queued by unrelated streams sharing the port.
      const generation = ++this.sequence;
      this.stopping.set(streamId, generation);
      this.sendCommand('barrier', {streamId,generation});
    }
    this.streamStopped$.next({streamId,reason:'aborted'});
  }

  stopAllStreams(): void {
    if (!this.active() || !this.streams.size) return;
    const ids = [...this.streams];
    this.streams.clear();
    this.restored.clear();
    this.sendCommand('stop_all_streams', null);
    this.resetBeforeStart = true;
    this.fence();
    for (const streamId of ids) this.streamStopped$.next({streamId});
  }

  reset(): void {
    if (!this.active()) return;
    const ids = [...this.streams];
    this.streams.clear();
    this.restored.clear();
    this.lastEnded = undefined;
    this.resetBeforeStart = false;
    this.pendingChunks.length = 0;
    this.rows.clear();
    this.sendCommand('reset', null);
    this.fence();
    // The pre-barrier reset events emitted by the worker are intentionally
    // dropped with older packets, so reset each mounted slot locally now.
    for (const [key,{id,path,role,slot}] of [...this.registered]) {
      this.deliverField(key,{id,path,role,slot,ops:[],reset:true});
    }
    for (const streamId of ids) this.streamStopped$.next({streamId});
  }

  ngOnDestroy(): void {
    this.stop();
    this.fieldDeltas$.complete();
    this.messageUpserts$.complete();
    this.streamStarted$.complete();
    this.streamEnded$.complete();
    this.streamError$.complete();
    this.streamStopped$.complete();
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
    const ids = [...this.streams];
    this.stop();
    for (const streamId of ids) this.streamError$.next({streamId,error:'Chat Worker failed'});
  }
}
