import {fromWorker} from './worker-rows';
import { mergeHistory } from './history';
import { computed, inject, untracked, Component, Directive, signal, input, effect, ChangeDetectionStrategy, ContentChild, TemplateRef, ViewEncapsulation, OnDestroy } from '@angular/core';
import { Subscription } from 'rxjs';
import { NgTemplateOutlet } from '@angular/common';
import { ChatService } from './chat-maker.service';
import { MessageFieldDirective } from './message-field';
import { DEFAULT_MESSAGE_PATH, type ChatMakerHandle, type ChatMessage, type ChatRow, type FieldModes } from '@adsq/chat-maker-core';
import { messageRecord, metadataKey, ownArrayEntries, ownValue, pickPath, ChatEngine, rowKey } from '@adsq/chat-maker-core/runtime';
import { ChatWorkerService, StreamConfig } from './chat-worker.service';

@Directive({
  selector: 'chat-role'
})
export class RoleDirective {
  role = input<string>('');
}

export interface ChatMessageContext<T extends object = ChatMessage> {
  $implicit: T;
  index: number;
}

/** Give Angular's template checker a source for the implicit row type. */
@Directive({ selector: 'ng-template[chatMessage]' })
export class ChatMessageDirective<T extends object = ChatMessage> {
  readonly chatMessage = input.required<readonly T[] | ChatMakerHandle<T>>();

  static ngTemplateContextGuard<T extends object>(
    _directive: ChatMessageDirective<T>, _context: unknown,
  ): _context is ChatMessageContext<T> { return true; }
}

// The existing div remains the row host. Only changes to this row's inputs or
// signals from its template should run its selectors and projected bindings.
@Component({
  selector: 'div[chatMakerRow]',
  imports: [NgTemplateOutlet, MessageFieldDirective],
  changeDetection: ChangeDetectionStrategy.OnPush,
  host: {
    '[attr.data-message-id]': 'messageId()',
    '[attr.data-role]': 'role()',
  },
  template: `@if (template()) {
    <ng-container *ngTemplateOutlet="template(); context: {$implicit: chatMakerRow(), index: index()}"></ng-container>
  } @else {
    <div class="chat-answer" role="article" [attr.aria-label]="role() || null"
         [messageField]="chatMakerRow()" [path]="list().contentField() || defaultMessagePath"></div>
  }`,
})
export class ChatRowView<T extends object> {
  readonly chatMakerRow = input.required<T>();
  readonly list = input.required<ChatMaker<T>>();
  readonly index = input.required<number>();
  readonly template = input<TemplateRef<ChatMessageContext<T>>>();
  readonly messageId = computed(() => this.list().trackById(this.index(),this.chatMakerRow()));
  readonly role = computed(() => this.list().roleValue(this.chatMakerRow()));
  readonly defaultMessagePath = DEFAULT_MESSAGE_PATH;
}

@Component({
  selector: 'chat-maker',
  imports: [ChatRowView],
  templateUrl: './chat-maker.html',
  styleUrl: './chat-maker.scss',
  changeDetection: ChangeDetectionStrategy.OnPush,
  encapsulation: ViewEncapsulation.Emulated,
  providers: [ChatWorkerService]
})
export class ChatMaker<T extends object = ChatMessage> implements OnDestroy, ChatMakerHandle<T> {
  // Zewnętrzna lista wiadomości (np. historia) - mergowana z chunkami
  readonly chatService = inject(ChatService).openChannel();
  readonly channel = input<ChatService|null>(null);
  readonly contentMode = input<'delta'|'snapshot'>('delta');
  readonly fieldModes = input<FieldModes>();
  readonly maxMessages = input<number>();
  private engine=new ChatEngine();
  private connected?:ChatService;
  private frame:number|undefined;
  private readonly incoming:unknown[]=[];
  externalMessages = input<readonly T[] | null>(null, { alias: 'allMessages' });
  // Lokalny stan wiadomości używany do renderowania
  readonly messages = signal<T[]>([]);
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
  messageId = signal<string | number | null>(null);
  private idIndexMap = new Map<string, number>();
  private lastExternalRef: readonly T[] | null = null;
  trackById = (index: number, msg: T) => metadataKey(pickPath(msg, this.idField()))
    ?? metadataKey(ownValue(msg,'id')) ?? metadataKey(ownValue(msg,'message_id')) ?? index;

  @ContentChild(TemplateRef) template?: TemplateRef<ChatMessageContext<T>>;

  private chunksSub: Subscription | null = null;
  private workerMsgSub: Subscription | null = null;
  private streamEventsSub: Subscription | null = null;
  private readonly upsertQueue = new Map<string, ChatRow>();


  constructor(private workerService: ChatWorkerService) {
    // History is additive across different IDs, but a replacement with
    // the same identity is a snapshot: removed fields must disappear.
    effect(() => {
      const ext = this.externalMessages();
      if (ext == null || ext === this.lastExternalRef) return;
      this.lastExternalRef = ext;
      if (!Array.isArray(ext) || !ext.length) {
        untracked(() => this.reset());
        return;
      }

      const split = this.splitOnRoleChange();
      const records = ownArrayEntries(ext).map(messageRecord).filter(row => !!row);
      const merged = mergeHistory(untracked(() => this.messages()) as ChatMessage[], records);
      if (this.connected) this.engine.setMessages(merged);
      for (const row of records) {
        const key = row?.id == null ? undefined : rowKey(String(row.id), metadataKey(row.role), split);
        if (key !== undefined) {
          this.upsertQueue.delete(key);
          this.workerService.restoreRow(key);
        }
      }
      if (untracked(()=>this.workerService.isActive())) this.rebuildIndexMap(merged);
      this.messages.set(merged as T[]);
    });

    // Switch between worker-mode and main-thread mode based on input + capability.
    effect(onCleanup => {
      this.cleanupStreamingSubs();
      const explicit=this.channel(),target=explicit??this.chatService;
      onCleanup(target.connect(!!explicit));
      if(this.connected&&this.connected!==target){
        this.messages.set([]);
        this.idIndexMap.clear();
        this.workerService.reset();
      }
      this.connected=target;
      const wantWorker = this.useWorker();
      const streamCfg = wantWorker ? this.streamConfig() : null;
      if (!wantWorker && untracked(()=>this.workerService.isActive())) {
        this.workerService.stop();
      }
      const options={
        idField: this.idField(),
        roleField: this.roleField(),
        contentField: this.contentField(),
        splitOnRoleChange: this.splitOnRoleChange(),
        contentMode:this.contentMode(),
        fieldModes:this.fieldModes(),
        maxMessages:this.maxMessages(),
      };
      this.engine=new ChatEngine(options);
      const history=untracked(()=>this.messages());
      this.engine.setMessages(history);
      const transport=wantWorker ? this.transport() : 'ring';
      const workerActive=wantWorker&&untracked(()=>this.workerService.start(options,transport,this.engine.getMessages()));
      if(workerActive)this.rebuildIndexMap(history);

      if (workerActive) {
        this.workerMsgSub=this.workerService.messageUpserts$.subscribe(msg=>this.queueWorkerUpsert(msg));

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
          const id=untracked(()=>this.startStream(streamCfg));
          if(id)onCleanup(()=>untracked(()=>this.workerService.stopStream(id)));
        } else {
          // Fallback: chunks come from ChatService, forward to worker
          this.chunksSub=target.chunks.subscribe(chunk=>this.workerService.sendChunk(chunk));
        }
        return;
      }

      this.chunksSub=target.chunks.subscribe(chunk=>{
        if(Array.isArray(chunk)){for(const value of ownArrayEntries(chunk))this.incoming.push(value);}
        else this.incoming.push(chunk);
        this.schedule();
      });
    });
  }

  // Używane przez template @for
  viewMessages() {
    return this.messages() || [];
  }

  private rebuildIndexMap(list: readonly object[]) {
    this.idIndexMap.clear();
    list.forEach((msg, idx) => {
      const id = metadataKey(ownValue(msg,'id'));
      if (id === undefined) return;
      const key = rowKey(id,metadataKey(ownValue(msg,'role')),this.splitOnRoleChange());
      this.idIndexMap.set(key, idx);
    });
  }

  roleValue(msg: T) {
    return metadataKey(pickPath(msg,this.roleField())) ?? metadataKey(ownValue(msg,'role'))
      ?? metadataKey(ownValue(msg,'type')) ?? '';
  }

  /** Direct feeds are synchronous on main. Worker updates arrive via the port. */
  feed(chunk: unknown): void {
    if (this.workerService.isActive()) {
      this.workerService.sendChunk(chunk);
      return;
    }
    if (this.incoming.length) this.flushIncoming();
    this.applyChunks(chunk);
  }

  getMessages(): T[] { return this.messages(); }

  setMessages(history: readonly T[]): void {
    this.engine.setMessages(history);
    const rows = this.engine.getMessages();
    this.clearQueue();
    this.workerService.reset();
    if (this.workerService.isActive() && rows.length) this.workerService.setMessages(rows);
    if (this.workerService.isActive()) this.rebuildIndexMap(rows);
    this.messages.set(rows as T[]);
  }

  reset(): void { this.setMessages([]); }


  ngOnDestroy(): void {
    this.chatService.close();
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
    this.clearQueue();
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
    this.flushWorkerUpserts();
    const id=this.workerService.startStream(config);
    if(id)this.currentStreamId.set(id);
    return id;
  }

  /**
   * Stop the current stream
   */
  stopStream(streamId?: string): void {
    const id = streamId || this.currentStreamId();
    if (id) {
      this.flushWorkerUpserts();
      this.workerService.stopStream(id);
    }
  }

  /**
   * Stop all active streams
   */
  stopAllStreams(): void {
    this.clearQueue();
    this.workerService.stopAllStreams();
  }

  private queueWorkerUpsert(msg: ChatRow): void {
    if (!msg?.id) return;
    // Each event already contains the materialized row, including explicit nulls.
    this.upsertQueue.set(rowKey(msg.id,msg.role,this.splitOnRoleChange()),msg);
    this.schedule();
  }

  private flushIncoming(): void {
    if (!this.incoming.length) return;
    // ChatEngine owns the main-thread index. The host index is for worker rows.
    this.applyChunks(this.incoming.splice(0));
  }

  private applyChunks(input: unknown): void {
    // The engine may have normalized historical rows internally. Only publish
    // changed slots so the first token cannot invalidate every history view.
    let next: T[] | undefined;
    this.engine.feedChanges(input, ({ index, row }) => {
      next ??= untracked(this.messages).slice();
      next[index] = row as unknown as T;
    });
    if (next) this.messages.set(next);
  }

  private clearQueue(){
    this.incoming.length=0;
    this.upsertQueue.clear();
    if(this.frame!==undefined)cancelAnimationFrame(this.frame);
    this.frame=undefined;
  }
  private schedule(){
    if(this.frame!==undefined)return;
    const commit=()=>{
      this.frame=undefined;
      this.flushIncoming();
      this.flushWorkerUpserts();
    };
    if(typeof requestAnimationFrame==='undefined')commit();
    else this.frame=requestAnimationFrame(commit);
  }

  private flushWorkerUpserts(): void {
    if (this.upsertQueue.size === 0) return;
    const list = this.messages().slice();
    for (const [key, msg] of this.upsertQueue) {
      const idx = this.idIndexMap.get(key) ?? list.length;
      this.idIndexMap.set(key,idx);
      fromWorker(msg);
      list[idx] = msg as unknown as T;
    }
    this.upsertQueue.clear();
    this.messages.set(list);
  }
}
