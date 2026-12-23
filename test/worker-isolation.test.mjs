import assert from 'node:assert/strict';
import test from 'node:test';
import { build } from 'esbuild';

// Exercise the internal service without adding it to the public export map.
// A controlled port lets us re-order packets from an already terminated Worker.
const js = await build({
  entryPoints: ['src/chat-worker.service.ts'], bundle:true, write:false,
  format:'esm', target:'es2022', define:{'import.meta.url':JSON.stringify(import.meta.url)},
  plugins:[{name:'reuse-host-dependencies',setup(api) {
    api.onResolve({filter:/^(@angular\/core|rxjs)$/}, args =>
      ({path:import.meta.resolve(args.path),external:true}));
  }}]
});
const {ChatWorkerService} = await import('data:text/javascript;base64,'+
  Buffer.from(js.outputFiles[0].contents).toString('base64'));

function setup(t) {
  const workers = [], service = new ChatWorkerService();
  const original = globalThis.Worker;
  globalThis.Worker = class {
    commands = [];
    constructor() { workers.push(this); }
    postMessage(command) { this.commands.push(command); }
    emit(event,data) { this.onmessage({data:{event,data}}); }
    terminate() { this.stopped = true; }
  };
  t.after(() => {
    service.ngOnDestroy();
    if (original === undefined) delete globalThis.Worker;
    else globalThis.Worker = original;
  });
  assert.equal(service.start({},'postmessage'),true);
  return {service,workers,port:workers[0]};
}

test('restart fences delayed batches, obsolete barriers and same-ID completions', t => {
  const {service,port} = setup(t);
  const seen = [], ended = [], stopped = [];
  service.messageUpserts$.subscribe(message => seen.push(message.content));
  service.streamEnded$.subscribe(evt => ended.push(evt.streamId));
  service.streamStopped$.subscribe(evt => stopped.push(evt.streamId));
  const config = {url:'/fixture',streamId:'same'};
  service.startStream(config);
  service.startStream(config);
  const barriers = port.commands.filter(c=>c.type==='barrier');
  assert.equal(barriers.length,2);
  assert.deepEqual(stopped,['same']);
  port.emit('stream_ended',{streamId:'same'});
  port.emit('barrier',barriers[0].payload);
  port.emit('batch',[{event:'message_upsert',data:{content:'stale'}}]);
  port.emit('barrier',barriers[1].payload);
  port.emit('stream_stopped',{streamId:'same'});
  port.emit('message_upsert',{content:'fresh'});
  port.emit('stream_ended',{streamId:'same'});
  assert.deepEqual(seen,['fresh']);
  assert.deepEqual(ended,['same']);
  assert.deepEqual(stopped,['same']);
});

test('transport changes retain slots; late events and errors cannot reach the replacement', t => {
  const {service,workers,port} = setup(t);
  const late = port.onmessage, fail = port.onerror;
  const seen = [];
  service.fieldDeltas$.subscribe(evt => seen.push([evt.role,evt.slot]));
  for (const [role,slot] of [['user','a'],['assistant','a'],['user','b']]) {
    service.registerField('m','content','markdown',role,slot);
  }
  service.unregisterField('m','content','user','a');
  assert.equal(service.start({},'postmessage-guarded'),true);
  assert.ok(port.stopped);
  const next = workers[1];
  assert.equal(next.commands.filter(c=>c.type==='register').length,2);
  const field = {id:'m',path:'content',role:'assistant',slot:'a',ops:[]};
  late({data:{event:'field_delta',data:field}});
  fail();
  assert.ok(service.isActive());
  next.emit('field_delta',{...field,role:'user'});
  next.emit('field_delta',field);
  next.emit('field_delta',{...field,role:'user',slot:'b'});
  assert.deepEqual(seen,[['assistant','a'],['user','b']]);
});

test('aborting one stream preserves other streams and teardown stops a batch midway', t => {
  const {service,port} = setup(t);
  service.startStream({url:'/one',streamId:'one'});
  service.startStream({url:'/two',streamId:'two'});
  service.stopStream('one');
  const seen=[];
  service.messageUpserts$.subscribe(message => {
    seen.push(message.content);
    service.ngOnDestroy();
  });
  port.emit('batch',[
    {event:'message_upsert',data:{content:'two'}},
    {event:'message_upsert',data:{content:'after-destroy'}},
  ]);
  assert.deepEqual(seen,['two']);
  assert.ok(port.stopped);
  assert.equal(port.onmessage,null);
  assert.equal(service.isActive(),false);
});

test('native patches share untouched fields and an old generation cannot edit a new row', async t => {
  const {projectRow} = await import('./row-patches.mjs');
  const {service,port} = setup(t);
  const original = {id:'m',role:'assistant',content:'first',stable:{nested:1}};
  const updated = {...original,content:'first!'};
  const patch = projectRow('m',original,updated);
  const seen = [];
  service.messageUpserts$.subscribe(row => seen.push(row));
  service.startStream({url:'/first',streamId:'id'});
  port.emit('message_upsert',original);
  port.emit('message_patch',[patch]);
  assert.equal(seen[1].content,'first!');
  assert.equal(seen[1].stable,original.stable);
  service.startStream({url:'/second',streamId:'id'});
  port.emit('message_patch',[patch]);
  port.emit('barrier',port.commands.filter(c=>c.type==='barrier').at(-1).payload);
  port.emit('message_patch',[patch]); // no matching baseline after reset
  port.emit('message_upsert',{...original,content:'second'});
  assert.deepEqual(seen.map(row=>row.content),['first','first!','second']);
});

test('externally restored host snapshots ignore late network data only for matching rows', t => {
  const {service,port}=setup(t);
  const seen=[];
  service.messageUpserts$.subscribe(row => seen.push(row.id));
  service.startStream({url:'/first',streamId:'id'});
  port.emit('message_upsert',{id:'m',role:'assistant'});
  service.restoreRow('m');
  port.emit('message_patch',[{key:'m',change:['object',[['content',['set','late']]],[]]}]);
  port.emit('message_upsert',{id:'other',role:'assistant'});
  port.emit('stream_ended',{streamId:'id'});
  assert.deepEqual(seen,['m','other']);
});

test('field updates reach a single mounted sink and detach releases it across transports', t => {
  const {service,workers,port} = setup(t);
  const hits=[];
  for (let i=0;i<256;i++) {
    service.registerField('m','content','markdown','assistant',String(i),patch=>hits.push([i,patch.complete]));
  }
  assert.equal(service.fieldDeltas$.observed,false);
  const patch={id:'m',role:'assistant',path:'content',slot:'123',complete:true,ops:[]};
  port.emit('field_delta',patch);
  service.start({},'postmessage-guarded');
  workers[1].emit('field_delta',patch);
  service.unregisterField('m','content','assistant','123');
  workers[1].emit('field_delta',patch);
  assert.deepEqual(hits,[[123,true],[123,true]]);
});

test('isolated browsers without Atomics.waitAsync use a message port without polling', t=>{
  const {service,workers}=setup(t);
  const wait=Atomics.waitAsync;
  const prior=Object.getOwnPropertyDescriptor(globalThis,'crossOriginIsolated');
  t.after(()=>{
    Atomics.waitAsync=wait;
    if(prior)Object.defineProperty(globalThis,'crossOriginIsolated',prior);
    else delete globalThis.crossOriginIsolated;
  });
  Atomics.waitAsync=undefined;
  Object.defineProperty(globalThis,'crossOriginIsolated',{value:true,configurable:true});
  assert.equal(service.start({},'ring'),true);
  service.sendChunk({id:'m'});
  assert.equal(workers.at(-1).commands.at(-1).type,'chunk');
});
