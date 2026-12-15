import {
  MarkdownStreamParser, HtmlStreamParser, mergeStreamed, getId, getRole,
  hasContent, pickData, preserveRepeatedText, ProtocolFrames, safePayload,
} from '@adsq/chat-maker-core/runtime';

type FieldType = 'markdown' | 'text' | 'code' | 'json';

type SubState = {
  id: string;
  path: string;
  type: FieldType;
  mdParser: MarkdownStreamParser | null;
  htmlParser: HtmlStreamParser | null;
  renderedCount: number;
  lastStringLen: number;
  lastInputType: 'array' | 'string' | null;
  lastExtractedRef: any;
};

type StreamConfig = {
  url: string;
  method?: 'GET' | 'POST';
  headers?: Record<string, string>;
  body?: any;
  streamId?: string;
  protocol?: 'ndjson'|'sse';
};

const selfAny: any = self as any;

function uuid(): string {
  if (typeof crypto !== 'undefined' && typeof (crypto as any).randomUUID === 'function') {
    return (crypto as any).randomUUID();
  }
  return `msg_${Date.now()}_${Math.random().toString(16).slice(2)}`;
}

/**
 * Transport-agnostic chat streaming worker. Outbound events go through a
 * pluggable emitter: the SharedArrayBuffer ring sets `self.sharedEmit`, while
 * the postMessage entry calls setEmitter(self.postMessage). Inbound commands
 * arrive via onEvent(type, payload) regardless of transport.
 */
export class ChatMakerWorker {
  private roleField = 'role';
  private idField: string | null = 'message.message_id';
  private contentField: string | null = null;
  private splitOnRoleChange = false;

  private messages: any[] = [];
  private idIndexMap = new Map<string, number>();

  private currentRole: any = null;
  private currentMessageId: any = null;
  private pending: any = null;

  private subs = new Map<string, SubState>(); // key = id::path

  // Stream management
  private activeStreams = new Map<string, AbortController>();
  private chunkBuffer: {id:string;controller:AbortController;value:any}[] = [];
  private flushTimer?: ReturnType<typeof setTimeout>;
  private revision=0;

  // Ordered, backpressured event queue (worker -> main).
  private emitChain: Promise<void> = Promise.resolve();

  // Pluggable outbound transport. Defaults to the ring's self.sharedEmit.
  private emitter: ((event: string, data: any) => any) | null = null;
  setEmitter(fn: (event: string, data: any) => any) { this.emitter = fn; }

  private emitEvent(type: string, payload: any) {
    const emitFn = this.emitter ?? (selfAny.sharedEmit as undefined | ((event: string, data: any) => any));
    if (!emitFn) return;
    const revision=this.revision;
    this.emitChain = this.emitChain
      .then(() => {if(this.revision===revision)return emitFn(type, payload);})
      .catch(() => { });
  }

  // Inbound command handler (ring + postMessage both call this).
  onEvent(event: string, data: any) {
    switch (event) {
      case 'config':
        this.applyConfig(data);
        break;
      case 'reset':
        this.reset();
        break;
      case 'chunk':
        if (Array.isArray(data)) {
          for (const c of data) this.processChunk(safePayload(c));
        } else {
          this.processChunk(safePayload(data));
        }
        break;
      case 'register':
        this.registerField(data);
        break;
      case 'unregister':
        this.unregisterField(data);
        break;
      case 'start_stream':
        this.startStream(data);
        break;
      case 'stop_stream':
        this.stopStream(data?.streamId);
        break;
      case 'stop_all_streams':
        this.stopAllStreams();
        break;
      default:
        break;
    }
  }

  // ============ STREAM HANDLING ============

  private async startStream(config: StreamConfig) {
    if (!config?.url) {
      this.emitEvent('stream_error', { error: 'Nie podano URL strumienia.', streamId: config?.streamId });
      return;
    }
    const streamId = config.streamId || uuid();
    this.stopStream(streamId, false);
    const controller = new AbortController();
    this.activeStreams.set(streamId,controller);
    const current=()=>this.activeStreams.get(streamId)===controller&&!controller.signal.aborted;
    this.emitEvent('stream_started',{streamId});
    try{
      const headers=new Headers(config.headers);
      if(!headers.has("Accept"))headers.set("Accept","text/event-stream, application/x-ndjson");
      const method=config.method??"POST";
      if(method!=="GET"&&config.body!==undefined&&!headers.has("Content-Type"))headers.set("Content-Type","application/json");
      const response=await fetch(config.url,{
        method,headers,signal:controller.signal,cache:"no-store",redirect:"error",
        body:method!=="GET"&&config.body!==undefined?(typeof config.body==="string"?config.body:JSON.stringify(config.body)):undefined,
      });
      if(!current())return;
      if(!response.ok){void response.body?.cancel();throw new Error("HTTP "+response.status);}
      if(!response.body)throw new Error("Brak odpowiedzi strumieniowej.");
      const declared=response.headers.get("content-type")??"";
      const protocol=config.protocol??(declared.toLowerCase().includes("text/event-stream")?"sse":"ndjson");
      const reader=response.body.getReader();
      let first=true,received=0;
      const frames=new ProtocolFrames(protocol,frame=>{
        if(!current()||frame.kind!=="message")return;
        if(first){first=false;this.flushChunkBuffer();this.processChunk(frame.value);return;}
        this.chunkBuffer.push({id:streamId,controller,value:frame.value});
        if(this.chunkBuffer.length>=128)this.flushChunkBuffer();
        else this.flushTimer??=setTimeout(()=>this.flushChunkBuffer(),16);
      });
      try{
        while(current()&&!frames.ended){
          const {done,value}=await reader.read();
          if(!current())break;
          if(done){frames.finish();break;}
          received+=value.byteLength;
          if(received>16_000_000)throw new Error("Strumień przekroczył limit danych.");
          frames.push(value);
        }
        if(current())this.flushChunkBuffer();
      }finally{
        void reader.cancel().catch(()=>{});
        reader.releaseLock();
      }
    }catch(error){
      if(current()){
        this.flushChunkBuffer();
        this.emitEvent('stream_error',{streamId,error:error instanceof Error?error.message:"Błąd odczytu strumienia."});
      }
    }finally{
      if(this.activeStreams.get(streamId)===controller){
        this.activeStreams.delete(streamId);
        this.emitEvent('stream_ended',{streamId});
      }
    }
  }
  private flushChunkBuffer(){
    clearTimeout(this.flushTimer);this.flushTimer=undefined;
    const items=this.chunkBuffer.splice(0);
    for(const {id,controller,value} of items){
      if(this.activeStreams.get(id)===controller&&!controller.signal.aborted)this.processChunk(value);
    }
  }
  private stopStream(streamId?:string,notify=true){
    if(!streamId)return;
    const controller=this.activeStreams.get(streamId);
    if(!controller)return;
    this.activeStreams.delete(streamId);
    this.chunkBuffer=this.chunkBuffer.filter(c=>c.controller!==controller);
    controller.abort();
    if(notify){
      this.emitEvent('stream_stopped',{streamId,reason:'aborted'});
      this.emitEvent('stream_ended',{streamId});
    }
  }
  private stopAllStreams(notify=true){
    for(const id of this.activeStreams.keys())this.stopStream(id,notify);
    clearTimeout(this.flushTimer);this.flushTimer=undefined;
  }

  private applyConfig(cfg: any) {
    if (!cfg || typeof cfg !== 'object') return;
    if (typeof cfg.roleField === 'string') this.roleField = cfg.roleField;
    if (typeof cfg.idField === 'string' || cfg.idField === null) this.idField = cfg.idField;
    if (typeof cfg.contentField === 'string' || cfg.contentField === null) this.contentField = cfg.contentField;
    if (typeof cfg.splitOnRoleChange === 'boolean') this.splitOnRoleChange = cfg.splitOnRoleChange;
  }

  private reset() {
    this.revision++;
    this.stopAllStreams(false);
    this.messages = [];
    this.idIndexMap.clear();
    this.currentRole = null;
    this.currentMessageId = null;
    this.pending = null;
    for (const sub of this.subs.values()) {
      sub.mdParser = null;
      if (sub.htmlParser) sub.htmlParser.reset();
      sub.renderedCount = 0;
      sub.lastStringLen = 0;
      sub.lastInputType = null;
      sub.lastExtractedRef = null;
      this.emitEvent('field_delta', { id: sub.id, path: sub.path, ops: [], reset: true });
    }
  }

  private registerField(data: any) {
    const id = data?.id;
    const path = data?.path;
    const type = (data?.type as FieldType) || 'markdown';
    if (!id || !path) return;
    const key = `${id}::${path}`;
    if (this.subs.has(key)) return;
    const sub: SubState = {
      id,
      path,
      type,
      mdParser: null,
      htmlParser: null,
      renderedCount: 0,
      lastStringLen: 0,
      lastInputType: null,
      lastExtractedRef: null,
    };
    this.subs.set(key, sub);

    // Replay current value immediately so one-shot messages (e.g. user) don't get missed
    // if the field is registered after the chunk already arrived.
    const existing = this.messages.find((m) => m?.id === id);
    if (existing) {
      this.applySubDelta(sub, existing, !!existing?.complete);
    }
  }

  private unregisterField(data: any) {
    const id = data?.id;
    const path = data?.path;
    if (!id || !path) return;
    const key = `${id}::${path}`;
    this.subs.delete(key);
  }

  private flushPending(role: any, isComplete: boolean, emitUpsert: boolean) {
    if (!this.pending) return;

    const lookupKey = this.splitOnRoleChange
      ? `${this.currentMessageId}::${role ?? ''}`
      : this.currentMessageId;

    let merged: any;
    if (this.currentMessageId && this.idIndexMap.has(lookupKey)) {
      const idx = this.idIndexMap.get(lookupKey)!;
      const target = this.messages[idx];
      merged = preserveRepeatedText(mergeStreamed(target,this.pending),target,this.pending,this.contentField);
      merged.id = this.currentMessageId;
      merged.role = role;
      if (this.pending.agent) merged.agent = this.pending.agent;
      else if (target.agent) merged.agent = target.agent;
      this.messages[idx] = merged;
    } else {
      const base = { id: this.currentMessageId, role };
      merged = mergeStreamed(base, this.pending);
      merged.id = this.currentMessageId;
      merged.role = role;
      if (this.pending.agent) merged.agent = this.pending.agent;
      this.idIndexMap.set(lookupKey, this.messages.length);
      this.messages.push(merged);
    }

    if (emitUpsert) {
      this.emitEvent('message_upsert', merged);
    }
    this.handleSubscriptions(merged, isComplete);

    this.pending = null;
  }

  private processChunk(value: any) {
    if (!value) return;

    const incomingId = getId(value, this.idField);
    const incomingRole = getRole(value, this.roleField) ?? null;
    const meaningful = hasContent(value, this.contentField);

    if ((incomingRole === 'thinking' || value.type === 'thinking') && !meaningful && !incomingId) {
      return;
    }

    const isComplete = !!(value.complete || value.done || value.type === 'done');

    let shouldStartNew = false;

    if (incomingId) {
      if (this.currentMessageId !== incomingId) {
        shouldStartNew = true;
      } else if (this.splitOnRoleChange && this.currentRole !== incomingRole && incomingRole) {
        shouldStartNew = true;
      }
    } else {
      if (this.currentRole !== incomingRole || !this.currentMessageId) {
        shouldStartNew = true;
      }
    }

    if (shouldStartNew) {
      // Close previous message without spamming upserts.
      this.flushPending(this.currentRole, false, false);
      this.currentRole = incomingRole;
      this.currentMessageId = incomingId || uuid();
    } else if (incomingRole && incomingRole !== this.currentRole) {
      this.currentRole = incomingRole;
    }

    const normalizedValue: any = { ...value, id: incomingId };
    this.pending = this.pending ? mergeStreamed(this.pending, normalizedValue) : normalizedValue;

    // Only emit message_upsert when starting a new message or when complete.
    // Field deltas still stream every time.
    this.flushPending(this.currentRole, isComplete, shouldStartNew || isComplete);
  }

  private handleSubscriptions(msg: any, isComplete: boolean) {
    const id = msg?.id;
    if (!id) return;

    for (const sub of this.subs.values()) {
      if (sub.id !== id) continue;
      this.applySubDelta(sub, msg, isComplete);
    }
  }

  private resetSub(sub: SubState) {
    sub.mdParser = null;
    if (sub.htmlParser) sub.htmlParser.reset();
    sub.renderedCount = 0;
    sub.lastStringLen = 0;
    sub.lastInputType = null;
    sub.lastExtractedRef = null;
    this.emitEvent('field_delta', { id: sub.id, path: sub.path, ops: [], reset: true });
  }

  private ensureMd(sub: SubState) {
    if (!sub.mdParser) sub.mdParser = new MarkdownStreamParser();
    if (!sub.htmlParser) sub.htmlParser = new HtmlStreamParser();
  }

  private emitHtml(sub: SubState, mdDelta: string, isComplete: boolean) {
    if (!mdDelta && !isComplete) return;
    this.ensureMd(sub);
    const res = mdDelta ? sub.mdParser!.addChunk(mdDelta) : undefined;
    if (res?.output) {
      const ops = sub.htmlParser!.parseChunk(res.output);
      this.emitEvent('field_delta', { id: sub.id, path: sub.path, ops });
    }
    if (isComplete) {
      const fin = sub.mdParser!.flush();
      const ops=fin.output ? sub.htmlParser!.parseChunk(fin.output) : [];
      this.emitEvent('field_delta',{id:sub.id,path:sub.path,ops,complete:true});
    }
  }

  private applySubDelta(sub: SubState, msg: any, isComplete: boolean) {
    const content = pickData(msg, sub.path);

    if (content === sub.lastExtractedRef && !isComplete) return;
    sub.lastExtractedRef = content;

    if (content === undefined || content === null) {
      if (isComplete && sub.mdParser) {
        const fin = sub.mdParser.flush();
        if (fin.output) {
          if (!sub.htmlParser) sub.htmlParser = new HtmlStreamParser();
          const ops = sub.htmlParser.parseChunk(fin.output);
          this.emitEvent('field_delta', { id: sub.id, path: sub.path, ops, complete: true });
        }
      }
      return;
    }

    if (!(typeof content === 'string' || Array.isArray(content))) {
      const strContent = typeof content === 'object' ? JSON.stringify(content, null, 2) : String(content);
      // Only reset if switching FROM another type (not from null which is initial state)
      if (sub.lastInputType !== null && sub.lastInputType !== 'string') {
        this.resetSub(sub);
      }
      sub.lastInputType = 'string';
      sub.lastStringLen = strContent.length;
      sub.renderedCount = 1;
      this.emitHtml(sub, strContent, isComplete);
      return;
    }

    if (Array.isArray(content)) {
      // Only reset if switching FROM another type (not from null which is initial state)
      if (sub.lastInputType !== null && sub.lastInputType !== 'array') {
        this.resetSub(sub);
      }
      sub.lastInputType = 'array';

      if (content.length < sub.renderedCount) {
        // Array got shorter - need to reset and re-render
        this.resetSub(sub);
        sub.lastInputType = 'array';
        const all = content.filter(Boolean).join('');
        sub.renderedCount = content.length;
        sub.lastStringLen = all.length;
        if (all) this.emitHtml(sub, all, isComplete);
      } else if (content.length > sub.renderedCount) {
        // New chunks arrived - just emit deltas
        const pendingChunks: string[] = [];
        for (let i = sub.renderedCount; i < content.length; i++) {
          const c = content[i];
          if (c && c.length > 0) pendingChunks.push(c);
        }
        sub.renderedCount = content.length;
        if (pendingChunks.length) {
          this.emitHtml(sub, pendingChunks.join(''), isComplete);
        } else if (isComplete) {
          this.emitHtml(sub, '', true);
        }
      } else if (isComplete) {
        this.emitHtml(sub, '', true);
      }
      return;
    }

    // string
    const str = content || '';
    // Only reset if switching FROM another type (not from null which is initial state)
    if (sub.lastInputType !== null && sub.lastInputType !== 'string') {
      this.resetSub(sub);
    }
    sub.lastInputType = 'string';

    if (sub.renderedCount > 0 && str.length >= sub.lastStringLen) {
      const delta = str.slice(sub.lastStringLen);
      sub.lastStringLen = str.length;
      if (delta) this.emitHtml(sub, delta, isComplete);
      else if (isComplete) this.emitHtml(sub, '', true);
    } else if (str.length > 0) {
      // First render - just emit, don't reset (we already reset if type changed)
      if (sub.renderedCount === 0) {
        sub.lastStringLen = str.length;
        sub.renderedCount = 1;
        this.emitHtml(sub, str, isComplete);
      } else {
        // String got shorter - need to reset and re-render
        this.resetSub(sub);
        sub.lastInputType = 'string';
        sub.lastStringLen = str.length;
        sub.renderedCount = 1;
        this.emitHtml(sub, str, isComplete);
      }
    } else if (sub.renderedCount > 0) {
      // Only reset if we had content before
      this.resetSub(sub);
    }
  }
}
