import test from 'node:test';
import assert from 'node:assert/strict';
import { Worker } from 'node:worker_threads';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { projectRow, applyRowPatch } from './row-patches.mjs';

test('nested suffixes, corrections, array edits and literal keys preserve untouched references', () => {
  const original = {
    id:'row',role:'assistant','x.y':'one',x:{y:'two'},stable:{data:'a'.repeat(8192)},
    parts:[{label:'first',old:true},{label:'partial'}], numbers:[1,2,3]
  };
  const expected = {
    ...original,'x.y':'one!',x:{y:'correction'},parts:[{label:'first!'},{label:'partial'},false],
    numbers:[1,2]
  };
  const delta = projectRow('row', original, expected);
  assert.ok(JSON.stringify(delta).length < 512);
  assert.ok(JSON.stringify(delta).includes('"append","!"'));
  const next = applyRowPatch(original, JSON.parse(JSON.stringify(delta)));
  assert.deepEqual(next,expected);
  assert.equal(next.stable,original.stable);
  assert.equal(next.parts[1],original.parts[1]);
  assert.equal(original.parts[0].old,true);
  assert.equal(original.numbers.length,3);
  assert.equal(projectRow('row',next,expected),undefined);
});

test('record patch keys never walk a prototype', () => {
  const before = {id:'m',role:'assistant'};
  const change = ['object', [['__proto__',['set',{polluted:true}]],['constructor',['set',0]]], []];
  const after = applyRowPatch(before,{key:'m',change});
  assert.equal(Object.getPrototypeOf(after), Object.prototype);
  assert.equal(Object.hasOwn(after,'constructor'),false);
  assert.equal(after.polluted,undefined);
});

for (const [mode,protocol] of [['pm','ndjson'],['guarded','sse']]) {
  test(mode+' sends coalesced nested row changes before the server allows EOF', {timeout:8000}, async t => {
    const server = createServer();
    server.listen(0,'127.0.0.1');
    await once(server,'listening');
    t.after(()=>{server.closeAllConnections();server.close();});
    const worker = new Worker(new URL('./worker-host.mjs',import.meta.url), {
      workerData: import.meta.resolve('@adsq/chat-maker-angular/chat-maker.'+mode+'.worker.mjs')
    });
    t.after(()=>worker.terminate());
    const frame = value => protocol==='sse'
      ? 'data: '+JSON.stringify(value)+'\n\n' : JSON.stringify(value)+'\n';
    const row = (label,hot) => ({id:'m',role:'assistant',items:[{index:0,deep:{label}}],flags:{hot}});
    const request = once(server,'request');
    const first = once(worker,'message');
    worker.postMessage({type:'config',payload:{idField:'id',splitOnRoleChange:true,fieldModes:{'meta.label':'snapshot'}}});
    worker.postMessage({type:'start_stream',payload:{
      url:'http://127.0.0.1:'+server.address().port+'/',method:'GET',protocol,streamId:'live'
    }});
    assert.equal((await first)[0].event,'stream_started');
    const [,res] = await request;
    res.setHeader('content-type',protocol==='sse'?'text/event-stream':'application/x-ndjson');
    const initial = once(worker,'message');
    res.write(frame({...row('a',false),meta:{label:'w'},status:'searching',results:['a','b'],stable:'k'.repeat(8192)}));
    const [opening] = await initial;
    assert.equal(opening.event,'message_upsert');
    const middle = once(worker,'message');
    res.write(frame({...row('b',true),meta:{label:'x'},status:'found',results:['a']}).repeat(24));
    const [packet] = await middle;
    assert.equal(res.writableEnded,false);
    assert.equal(packet.event,'message_patch');
    assert.equal(packet.data.length,1);
    assert.ok(JSON.stringify(packet).length<512);
    const interim = applyRowPatch(opening.data,packet.data[0]);
    assert.equal(interim.items[0].deep.label,'a'+'b'.repeat(24));
    assert.equal(interim.flags.hot,true);
    assert.equal(interim.meta.label,'x');
    assert.equal(interim.status,'found');
    assert.deepEqual(interim.results,['a']);
    assert.ok(!interim.complete);
    const done = new Promise((resolve,reject)=>{
      let latest = interim;
      worker.on('error',reject);
      worker.on('message',message=>{
        if(message.event==='message_patch') latest=applyRowPatch(latest,message.data[0]);
        if(message.event==='stream_ended') resolve(latest);
        if(message.event==='message_upsert') reject(new Error('Unexpected full retransmission'));
      });
    });
    res.end(frame({...row('c',false),meta:null,status:null}));
    const last = await done;
    assert.equal(last.complete,true);
    assert.equal(last.meta,null);
    assert.equal(last.status,null);
    assert.deepEqual(last.results,['a']);
    assert.equal(last.stable,opening.data.stable);
    assert.equal(last.items[0].deep.label,'a'+'b'.repeat(24)+'c');
  });
}

test('worker reduces a burst into one field patch after restored tool history', {timeout:8000}, async t=>{
  const worker = new Worker(new URL('./worker-host.mjs',import.meta.url), {
    workerData: import.meta.resolve('@adsq/chat-maker-angular/chat-maker.pm.worker.mjs')
  });
  t.after(()=>worker.terminate());
  const packets=[];
  const done=new Promise((resolve,reject)=>{
    worker.on('error',reject);
    worker.on('message',packet=>{
      if(packet.event==='barrier')resolve();
      else packets.push(packet);
    });
  });
  const send=(type,payload)=>worker.postMessage({type,payload});
  send('config',{idField:'id'});
  send('set_messages',[{id:'m',role:'assistant',tool:{arguments:'A',status:'idle'}}]);
  send('register',{id:'m',path:'tool.arguments',role:'assistant',slot:'args'});
  send('chunk',Array.from({length:500},(_,index)=>({
    id:'m',agent:index===499?null:'a',tool:{arguments:'x',status:'running'},complete:index===499
  })));
  send('barrier',{generation:1});
  await done;
  const patches=packets.filter(packet=>packet.event==='field_delta');
  // Existing restored text, first update, then one coalesced completion.
  assert.equal(patches.length,3);
  assert.equal(patches.at(-1).data.complete,true);
  const first=packets.find(packet=>packet.event==='message_upsert');
  const changes=packets.filter(packet=>packet.event==='message_patch');
  assert.equal(changes.length,1);
  const result=applyRowPatch(first.data,changes[0].data[0]);
  assert.equal(result.tool.arguments,'A'+'x'.repeat(500));
  assert.equal(result.tool.status,'running');
  assert.equal(result.agent,null);
});
