import {fromWorker} from './worker-rows';
import { inject, untracked, Component, Directive, signal, input, effect, ChangeDetectionStrategy, ContentChild, TemplateRef, ViewEncapsulation, OnDestroy } from '@angular/core';
import { Subscription } from 'rxjs';
import { NgTemplateOutlet } from '@angular/common';
import { ChatService } from './chat-maker.service';
import { pickPath, ChatEngine, rowKey } from '@adsq/chat-maker-core/runtime';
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
  readonly chatService = inject(ChatService).openChannel();
  readonly channel = input<ChatService|null>(null);
  readonly contentMode = input<'delta'|'snapshot'>('delta');
  private engine=new ChatEngine();
  private connected?:ChatService;
  private frame:number|undefined;
  private readonly incoming:unknown[]=[];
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


  constructor(private workerService: ChatWorkerService) {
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
          this.clearQueue();
          this.engine.reset();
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
        this.engine.setMessages(merged);
        this.messages.set(merged);
        this.rebuildIndexMap(merged);
      }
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
      const streamCfg = this.streamConfig();
      if (!wantWorker && untracked(()=>this.workerService.isActive())) {
        this.workerService.stop();
      }
      const options={
        idField: this.idField(),
        roleField: this.roleField(),
        contentField: this.contentField(),
        splitOnRoleChange: this.splitOnRoleChange(),
        contentMode:this.contentMode(),
      };
      this.engine=new ChatEngine(options);
      this.engine.setMessages(untracked(()=>this.messages()));
      const transport=this.transport();
      const workerActive=wantWorker&&untracked(()=>this.workerService.start(options,transport));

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
          this.startStream(streamCfg);
        } else {
          // Fallback: chunks come from ChatService, forward to worker
          this.chunksSub=target.chunks.subscribe(chunk=>this.workerService.sendChunk(chunk));
        }
        return;
      }

      this.chunksSub=target.chunks.subscribe(chunk=>{
        if(Array.isArray(chunk)){for(const value of chunk)this.incoming.push(value);}
        else this.incoming.push(chunk);
        this.schedule();
      });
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
      const key = rowKey(msg.id,msg.role,this.splitOnRoleChange());
      this.idIndexMap.set(key, idx);
    });
  }

  roleValue(msg: any) {
    const roleKey = this.roleField() || 'role';
    return pickPath(msg, roleKey) ?? msg?.role ?? msg?.type ?? '';
  }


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
    this.clearQueue();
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
      this.clearQueue();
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

  private queueWorkerUpsert(msg: any): void {
    if (!msg?.id) return;
    const key = rowKey(msg.id,msg.role,this.splitOnRoleChange());

    const existing = this.upsertQueue.get(key);
    if (existing) {
       const merged = { ...msg };
       if (!merged.agent && existing.agent) merged.agent = existing.agent;
       this.upsertQueue.set(key, merged);
    } else {
       this.upsertQueue.set(key, msg);
    }

    this.schedule();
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
      if(this.incoming.length){
        const messages=this.engine.feed(this.incoming.splice(0));
        this.messages.set(messages);
        this.rebuildIndexMap(messages);
      }
      this.flushWorkerUpserts();
    };
    if(typeof requestAnimationFrame==='undefined')commit();
    else this.frame=requestAnimationFrame(commit);
  }

  private flushWorkerUpserts(): void {
    if (this.upsertQueue.size === 0) return;
    const list = [...(this.messages() || [])];
    for (const [key, msg] of this.upsertQueue) {
      const idx = this.idIndexMap.get(key);
      if (idx === undefined) {
        this.idIndexMap.set(key, list.length);
        fromWorker(msg);
        list.push(msg);
      } else {
        const updatedMsg = { ...msg };
        if (!updatedMsg.agent && list[idx].agent) {
          updatedMsg.agent = list[idx].agent;
        }
        fromWorker(updatedMsg);
        list[idx] = updatedMsg;
      }
    }
    this.upsertQueue.clear();
    this.messages.set(list);
  }

}
