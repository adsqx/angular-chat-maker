import { RowBatcher } from './row-batcher';
import {
  ChatEngine, FieldCodec, fieldText, pickPath, readFrames, rowKey,
  type ChatEngineOptions, type ChatRow, type FieldPatch,
} from '@adsq/chat-maker-core/runtime';

type Subscription = {id:string;path:string;role?:string;slot?:string;codec:FieldCodec;value?:unknown;complete?:boolean};
type Registration = Pick<Subscription,'id'|'path'|'role'|'slot'>;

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
  private config:ChatEngineOptions={};
  private engine=new ChatEngine();
  private subs=new Map<string,Map<string,Subscription>>();
  private activeStreams=new Map<string,AbortController>();

  private revision=0;
  private rows = new RowBatcher(
    row => this.emitEvent('message_upsert',row),
    patches => this.emitEvent('message_patch',patches),
    row => this.renderFields(row),
  );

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
      case 'barrier':
        this.emitEvent('barrier',data);
        break;
      case 'config':
        this.applyConfig(data);
        break;
      case 'reset':
        this.reset();
        break;
      case 'set_messages':
        this.rows.reset();
        this.engine.setMessages(data);
        break;
      case 'chunk':
        this.process(data);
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
    if(this.activeStreams.has(streamId)&&this.activeStreams.size===1)this.reset();
    else this.stopStream(streamId,false);
    const controller = new AbortController();
    this.activeStreams.set(streamId,controller);
    const current=()=>this.activeStreams.get(streamId)===controller&&!controller.signal.aborted;
    this.emitEvent('stream_started',{streamId});
    try{
      const method=config.method??'POST';
      const body=method==='GET'||config.body===undefined?undefined:
        typeof config.body==='string'?config.body:JSON.stringify(config.body);
      const touched=new Map<string,ChatRow>();
      await readFrames({url:config.url,method,body,headers:config.headers,protocol:config.protocol},
        controller.signal,value=>{if(current())this.process(value,touched);},()=>!current());
      if(current())for(const row of touched.values()){
        const completed=this.engine.finish(row);
        if(completed)this.publish(completed,true);
      }
    }catch(error){
      if(current()){
        this.rows.flush();
        this.emitEvent('stream_error',{streamId,error:error instanceof Error?error.message:"Błąd odczytu strumienia."});
      }
    }finally{
      if(this.activeStreams.get(streamId)===controller){
        this.rows.flush();
        this.activeStreams.delete(streamId);
        this.emitEvent('stream_ended',{streamId});
      }
    }
  }
  private stopStream(streamId?:string,notify=true){
    if(!streamId)return;
    const controller=this.activeStreams.get(streamId);
    if(!controller)return;
    this.activeStreams.delete(streamId);
    controller.abort();
    // A sole cancelled producer must not leave a timer able to emit after
    // the cancellation barrier. A shared stream still owns its other rows.
    if (!this.activeStreams.size) this.rows.reset();
    else this.rows.flush();
    if(notify){
      this.emitEvent('stream_stopped',{streamId,reason:'aborted'});
      this.emitEvent('stream_ended',{streamId});
    }
  }
  private stopAllStreams(notify=true){
    for(const id of this.activeStreams.keys())this.stopStream(id,notify);
  }

  private applyConfig(cfg:ChatEngineOptions){
    if(!cfg||typeof cfg!=='object')return;
    this.rows.flush();
    if (!!cfg.splitOnRoleChange !== !!this.config.splitOnRoleChange) this.rows.reset();
    const history=this.engine.getMessages();
    this.config={...cfg};
    this.engine=new ChatEngine(this.config);
    this.engine.setMessages(history);
  }
  private reset() {
    this.revision++;
    this.rows.reset();
    this.stopAllStreams(false);
    this.engine.reset();
    for(const fields of this.subs.values())for(const sub of fields.values()){
      sub.value=undefined;
      sub.complete=undefined;
      this.emitPatch(sub,sub.codec.reset());
    }
  }
  private key({id,path,role,slot}:Registration){return JSON.stringify([id,path,role,slot]);}
  private registerField(data:Registration){
    if(!data?.id||!data.path)return;
    const {id,path,role,slot}=data;
    const sub={id,path,role,slot,codec:new FieldCodec()};
    let fields=this.subs.get(id);
    if(!fields)this.subs.set(id,fields=new Map());
    const key=this.key(data);
    if(fields.has(key))return;
    fields.set(key,sub);
    const prior=this.engine.find(id,role);
    if(prior)this.write(sub,prior,!!prior.complete);
  }
  private unregisterField(data:Registration){
    const fields=this.subs.get(data?.id);
    if(!fields)return;
    fields.delete(this.key(data));
    if(!fields.size)this.subs.delete(data.id);
  }
  private process(input:unknown,touched?:Map<string,ChatRow>){
    this.engine.feedChanges(input,({row,complete})=>{
      touched?.set(rowKey(row.id,row.role,!!this.config.splitOnRoleChange),row);
      this.publish(row,complete);
    });
  }
  private publish(row:ChatRow,complete:boolean){
    this.rows.publish(row,!!this.config.splitOnRoleChange,complete);
  }
  private renderFields(row:ChatRow){
    const fields=this.subs.get(row.id);
    if(!fields)return;
    for(const sub of fields.values()){
      if(this.config.splitOnRoleChange&&sub.role!==undefined&&sub.role!==row.role)continue;
      this.write(sub,row,!!row.complete);
    }
  }
  private write(sub:Subscription,row:Record<string,unknown>,complete:boolean){
    const value=pickPath(row,sub.path);
    if(sub.complete===complete&&Object.is(sub.value,value))return;
    sub.value=value;
    sub.complete=complete;
    this.emitPatch(sub,sub.codec.write(fieldText(value ?? '',true),'snapshot',complete));
  }
  private emitPatch({id,path,role,slot}:Registration,patch:FieldPatch){
    if(patch.ops.length||patch.reset||patch.complete)this.emitEvent('field_delta',{id,path,role,slot,...patch});
  }
}
