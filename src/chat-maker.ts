import { Component, Directive, signal, input, effect, ChangeDetectionStrategy, ContentChild, TemplateRef, ViewEncapsulation, OnDestroy } from '@angular/core';
import { bufferTime, filter, animationFrameScheduler, Subscription } from 'rxjs';
import { NgTemplateOutlet } from '@angular/common';
import { ChatService } from './chat-maker.service';
import { pickPath, mergeStreamed, getIncomingId, getIncomingRole, hasMeaningfulContent, safePayload, preserveRepeatedText } from '@adsq/chat-maker-core/runtime';
import { ChatWorkerService, StreamConfig } from './chat-worker.service';

@Directive({
  selector: 'chat-role'
})
export class RoleDirective {
  role = input<string>('');
}

@Component({
  selector: 'chat-maker',
  imports: [NgTemplateOutlet],
  templateUrl: './chat-maker.html',
  styleUrl: './chat-maker.scss',
  changeDetection: ChangeDetectionStrategy.OnPush,
  encapsulation: ViewEncapsulation.Emulated,
  providers: [ChatWorkerService]
})
export class ChatMaker implements OnDestroy {
  // Zewnętrzna lista wiadomości (np. historia) - mergowana z chunkami
  externalMessages = input<any[] | null>(null, { alias: 'allMessages' });
  // Lokalny stan wiadomości używany do renderowania
  messages = signal<any[]>([])
  // Allow custom field names coming from backend
  roleField = input<string>('role')
  idField = input<string | null>('message.message_id')
  // Optional path(s) used to decide if a chunk has meaningful content.
  // Supports fallbacks with ||, e.g. "content || choices[0].delta.content".
  contentField = input<string | null>(null)
  // Group updates strictly by message_id (role changes won't split the stream unless you opt-in)
  splitOnRoleChange = input<boolean>(false)
  // Enable worker-mode processing when available.
  useWorker = input<boolean>(false)
  // Stream config - when provided, worker will fetch the stream directly
  streamConfig = input<StreamConfig | null>(null)
  // Worker transport: 'ring' (SharedArrayBuffer + JSON, needs crossOriginIsolated)
  // or 'postmessage' (structured clone, works without cross-origin isolation).
  transport = input<'ring' | 'postmessage' | 'postmessage-guarded'>('ring')

  // Stream state signals
  isStreaming = signal(false)
  currentStreamId = signal<string | null>(null)

  prevoriusRole = signal(null)
  messageId: any = signal(null)
  private idIndexMap = new Map<string, number>();
  private lastExternalRef: any[] | null = null;
  // trackBy function for @for
  trackById = (_: number, msg: any) => {
    const idKey = this.idField();
    return pickPath(msg, idKey) ?? msg?.id ?? msg?.message_id ?? _;
  };

  @ContentChild(TemplateRef) template!: TemplateRef<any>;

  private chunksSub: Subscription | null = null;
  private workerMsgSub: Subscription | null = null;
  private streamEventsSub: Subscription | null = null;
  private upsertQueue = new Map<string, any>();
  private upsertScheduled = false;

  constructor(private chatService: ChatService, private workerService: ChatWorkerService) {
    // Merge external messages - tylko nowe wiadomości są dodawane
    effect(() => {
      const ext = this.externalMessages();
      if (ext === null || ext === undefined) return;
      if (!Array.isArray(ext)) {
        this.messages.set([]);
        this.idIndexMap.clear();
        this.lastExternalRef = null;
        return;
      }

      // Skip jeśli ta sama referencja
      if (ext === this.lastExternalRef) return;
      this.lastExternalRef = ext;

      // FIX: If external is empty array (e.g. session cleared), clear local messages
      if (ext.length === 0) {
          this.messages.set([]);
          this.idIndexMap.clear();
          // Also reset worker state to ensure clean slate for new session
          if (this.workerService.isActive()) {
              this.workerService.reset();
          }
          return;
      }

      // Merge: zachowaj istniejące wiadomości, dodaj nowe z external
      const current = this.messages();
      const currentIds = new Set(current.map(m => m?.id).filter(Boolean));

      // Znajdź nowe wiadomości z external których nie ma w current
      const newFromExternal = ext.filter(m => m?.id && !currentIds.has(m.id));

      if (newFromExternal.length > 0 || current.length === 0) {
        // Jeśli current pusty - użyj external jako bazy
        // Jeśli są nowe - dodaj je
        const merged = current.length === 0
          ? [...ext]
          : [...current, ...newFromExternal];
        this.messages.set(merged);
        this.rebuildIndexMap(merged);
      }
    });

    // Switch between worker-mode and main-thread mode based on input + capability.
    effect(() => {
      this.cleanupStreamingSubs();

      const wantWorker = this.useWorker();
      const streamCfg = this.streamConfig();
      if (!wantWorker && this.workerService.isActive()) {
        this.workerService.stop();
      }
      const workerActive = wantWorker && this.workerService.start({
        idField: this.idField(),
        roleField: this.roleField(),
        contentField: this.contentField(),
        splitOnRoleChange: this.splitOnRoleChange(),
      }, this.transport());

      if (workerActive) {
        this.workerMsgSub = this.workerService.messageUpserts$
          .pipe(
            bufferTime(80, undefined, Number.POSITIVE_INFINITY, animationFrameScheduler),
            filter((msgs: any[]) => msgs.length > 0)
          )
          .subscribe((msgs: any[]) => {
            msgs.forEach(msg => this.queueWorkerUpsert(msg));
          });

        // Subscribe to stream events
        this.streamEventsSub = new Subscription();
        this.streamEventsSub.add(this.workerService.streamStarted$.subscribe((evt) => {
          this.isStreaming.set(true);
          this.currentStreamId.set(evt.streamId);
        }));
        this.streamEventsSub.add(this.workerService.streamStopped$.subscribe(evt => {
          if (evt.streamId === this.currentStreamId()) {
            this.isStreaming.set(false);
            this.currentStreamId.set(null);
          }
        }));
        this.streamEventsSub.add(this.workerService.streamEnded$.subscribe((evt) => {
          if (evt.streamId === this.currentStreamId()) {
            this.isStreaming.set(false);
            this.currentStreamId.set(null);
          }
        }));
        this.streamEventsSub.add(this.workerService.streamError$.subscribe((evt) => {
          console.error('[ChatMaker] Stream error:', evt.error);
          if (evt.streamId === this.currentStreamId()) {
            this.isStreaming.set(false);
          }
        }));

        // If streamConfig provided, start stream in worker (fetch happens in worker)
        if (streamCfg?.url) {
          this.workerService.startStream(streamCfg);
        } else {
          // Fallback: chunks come from ChatService, forward to worker
          this.chunksSub = this.chatService.chunks
            .pipe(
              bufferTime(80, undefined, Number.POSITIVE_INFINITY, animationFrameScheduler),
              filter((buf: any[]) => Array.isArray(buf) && buf.length > 0)
            )
            .subscribe((buf: any[]) => {
              this.workerService.sendChunk(buf);
            });
        }
        return;
      }

      // Main-thread fallback
      this.chunksSub = this.chatService.chunks
        .pipe(
          bufferTime(0, undefined, Number.POSITIVE_INFINITY, animationFrameScheduler),
          filter((buf: any[]) => Array.isArray(buf) && buf.length > 0)
        )
        .subscribe((buffer: any[]) => this.processChunkBuffer(buffer));
    });
  }

  // Używane przez template @for
  viewMessages() {
    return this.messages() || [];
  }

  private rebuildIndexMap(list: any[]) {
    this.idIndexMap.clear();
    list.forEach((msg, idx) => {
      if (!msg?.id) return;
      const key = this.splitOnRoleChange()
        ? `${msg.id}::${msg.role ?? ''}`
        : msg.id;
      this.idIndexMap.set(key, idx);
    });
  }

  roleValue(msg: any) {
    const roleKey = this.roleField() || 'role';
    return pickPath(msg, roleKey) ?? msg?.role ?? msg?.type ?? '';
  }


  ngOnDestroy(): void {
    this.cleanupStreamingSubs();
    this.workerService.stop();
  }

  private cleanupStreamingSubs(): void {
    if (this.chunksSub) {
      this.chunksSub.unsubscribe();
      this.chunksSub = null;
    }
    if (this.workerMsgSub) {
      this.workerMsgSub.unsubscribe();
      this.workerMsgSub = null;
    }
    if (this.streamEventsSub) {
      this.streamEventsSub.unsubscribe();
      this.streamEventsSub = null;
    }
    this.upsertQueue.clear();
    this.upsertScheduled = false;
    this.isStreaming.set(false);
    this.currentStreamId.set(null);
  }

  // ============ PUBLIC STREAM METHODS ============

  /**
   * Start a new stream with the given config.
   * Worker must be active (useWorker=true).
   */
  startStream(config: StreamConfig): string | null {
    if (!this.workerService.isActive()) {
      console.warn('[ChatMaker] Cannot start stream - worker not active');
      return null;
    }
    return this.workerService.startStream(config);
  }

  /**
   * Stop the current stream
   */
  stopStream(streamId?: string): void {
    const id = streamId || this.currentStreamId();
    if (id) {
      this.workerService.stopStream(id);
    }
  }

  /**
   * Stop all active streams
   */
  stopAllStreams(): void {
    this.workerService.stopAllStreams();
  }

  private queueWorkerUpsert(msg: any): void {
    if (!msg?.id) return;
    const key = this.splitOnRoleChange()
      ? `${msg.id}::${msg.role ?? ''}`
      : msg.id;

    const existing = this.upsertQueue.get(key);
    if (existing) {
       const merged = { ...msg };
       if (!merged.agent && existing.agent) merged.agent = existing.agent;
       this.upsertQueue.set(key, merged);
    } else {
       this.upsertQueue.set(key, msg);
    }

    if (this.upsertScheduled) return;
    this.upsertScheduled = true;
    requestAnimationFrame(() => {
      this.upsertScheduled = false;
      this.flushWorkerUpserts();
    });
  }

  private flushWorkerUpserts(): void {
    if (this.upsertQueue.size === 0) return;
    const list = [...(this.messages() || [])];
    for (const [key, msg] of this.upsertQueue) {
      const idx = this.idIndexMap.get(key);
      if (idx === undefined) {
        this.idIndexMap.set(key, list.length);
        list.push(msg);
      } else {
        const updatedMsg = { ...msg };
        if (!updatedMsg.agent && list[idx].agent) {
          updatedMsg.agent = list[idx].agent;
        }
        list[idx] = updatedMsg;
      }
    }
    this.upsertQueue.clear();
    this.messages.set(list);
  }

  private processChunkBuffer(buffer: any[]): void {
    let nextVal = [...(this.messages() || [])];
    this.rebuildIndexMap(nextVal);

    let currentRole = this.prevoriusRole();
    let currentMessageId = this.messageId();
    let currentAgent = null;
    let pending: any = null;

    const flushPending = (role: any, agent: any) => {
      if (!pending) return;

      const lookupKey = this.splitOnRoleChange()
        ? `${currentMessageId}::${role ?? ''}`
        : currentMessageId;

      if (currentMessageId && this.idIndexMap.has(lookupKey)) {
        const idx = this.idIndexMap.get(lookupKey)!;
        const target = nextVal[idx];
        const merged = preserveRepeatedText(mergeStreamed(target,pending), target,pending,this.contentField());
        merged.id = currentMessageId;
        merged.role = role;
        if (agent) merged.agent = agent;
        nextVal[idx] = merged;
      } else {
        const base = { id: currentMessageId, role: role, agent: agent };
        const merged = mergeStreamed(base, pending);
        merged.id = currentMessageId;
        merged.role = role;
        if (agent) merged.agent = agent;
        this.idIndexMap.set(lookupKey, nextVal.length);
        nextVal.push(merged);
      }
      pending = null;
    };

    for (const raw of buffer) {
      const value: any = safePayload(raw);
      if (!value) continue;

      const idKey = this.idField();
      const roleKey = this.roleField() || 'role';
      const incomingId = getIncomingId(value, idKey);
      const incomingRole = getIncomingRole(value, roleKey);
      const incomingAgent = value.agent;

      const hasContent = hasMeaningfulContent(value, this.contentField());

      if ((incomingRole === 'thinking' || value.type === 'thinking') && !hasContent && !incomingId) {
        continue;
      }

      let shouldStartNew = false;

      if (incomingId) {
        if (currentMessageId !== incomingId) {
          shouldStartNew = true;
        } else if (this.splitOnRoleChange() && currentRole !== incomingRole && incomingRole) {
          shouldStartNew = true;
        }
      } else {
        if (currentRole !== incomingRole || !currentMessageId) {
          shouldStartNew = true;
        }
      }

      if (shouldStartNew) {
        flushPending(currentRole, currentAgent);
        currentRole = incomingRole;
        currentMessageId = incomingId || crypto.randomUUID();
        currentAgent = incomingAgent;

        this.prevoriusRole.set(currentRole);
        this.messageId.set(currentMessageId);
      } else if (incomingRole && incomingRole !== currentRole) {
        currentRole = incomingRole;
        this.prevoriusRole.set(currentRole);
      }

      if (incomingAgent) {
        currentAgent = incomingAgent;
      }

      const normalizedValue: any = { ...value, id: incomingId };
      pending = pending ? preserveRepeatedText(mergeStreamed(pending, normalizedValue),pending,normalizedValue,this.contentField()) : normalizedValue;
    }

    flushPending(currentRole, currentAgent);

    this.messages.set(nextVal);
  }

}
