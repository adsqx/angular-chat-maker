import {applyRowPatch} from './row-patches.mjs';
import '@angular/compiler';
import { createEnvironmentInjector, runInInjectionContext } from '@angular/core';
import { ChatMaker, ChatService, RoleDirective, MessageFieldDirective } from '@adsq/chat-maker-angular';
import { injectChatStream, injectTemplateStream } from '@adsq/chat-maker-angular/stream';
import { createServer } from 'node:http';
import { Worker } from 'node:worker_threads';
import { once } from 'node:events';
import test from 'node:test';
import assert from 'node:assert/strict';

test('partial Angular declarations link and expose the component and directives', () => {
  assert.ok(ChatMaker.ɵcmp.standalone);
  assert.ok(RoleDirective.ɵdir.standalone);
  assert.ok(MessageFieldDirective.ɵdir.standalone);
  assert.equal(typeof ChatService.prototype.addChunk, 'function');
});

test('stream injection stays lazy and cannot restart after injector destruction', async () => {
  const owner = createEnvironmentInjector([], null);
  let hostCalls = 0;
  const stream = runInInjectionContext(owner, () => {
    assert.equal(typeof injectTemplateStream, 'function');
    return injectChatStream(() => {hostCalls++; return null;}, {mode:'worker'});
  });
  assert.equal(hostCalls, 0);
  owner.destroy();
  await assert.rejects(async () => stream.start({url:'/unused'}), /disposed/i);
  assert.equal(hostCalls, 0);
});

for (const [mode,protocol] of [['pm','ndjson'],['guarded','sse']]) {
  test(mode+' Worker fetches and parses a split UTF-8 stream', {timeout: 8000}, async t => {
    const rows = ['Zażółć ', 'gęślą'].map((content, i) =>
      JSON.stringify({id:'msg',role:'assistant',content,complete:i===1}));
    const text = protocol === 'sse'
      ? rows.map(row=>'data: '+row+'\r\n\r\n').join('')+'data: [DONE]\n\n'
      : rows.join('\n')+'\n';
    const bytes = Buffer.from(text);
    const server = createServer((req,res) => {
      res.setHeader('content-type', protocol==='sse'?'text/event-stream':'application/x-ndjson');
      const cut = bytes.indexOf(Buffer.from('ż')) + 1;
      res.write(bytes.subarray(0,cut));
      setTimeout(()=>res.end(bytes.subarray(cut)), 10);
    });
    server.listen(0,'127.0.0.1');
    await once(server,'listening');
    t.after(()=>{server.closeAllConnections();server.close();});
    const worker = new Worker(new URL('./worker-host.mjs',import.meta.url), {
      workerData: import.meta.resolve('@adsq/chat-maker-angular/chat-maker.'+mode+'.worker.mjs')
    });
    t.after(()=>worker.terminate());
    const messages = [];
    const arrived = new Promise((resolve,reject) => {
      worker.on('error',reject);
      worker.on('message',packet=>{
        for (const msg of packet.event==='batch'?packet.data:[packet]) {
          if (msg.event==='stream_error') reject(new Error(msg.data.error));
          if (msg.event==='message_upsert') messages.push(msg.data);
          if (msg.event==='message_patch') {
            for (const patch of msg.data) messages.push(applyRowPatch(messages.at(-1),patch));
          }
          if (msg.event==='stream_ended') resolve(msg.data.streamId);
        }
      });
    });
    worker.postMessage({type:'config',payload:{idField:'id',contentField:'content'}});
    worker.postMessage({type:'start_stream',payload:{
      url:'http://127.0.0.1:'+server.address().port+'/',method:'GET',protocol,streamId:'one'
    }});
    assert.equal(await arrived,'one');
    assert.equal(messages.at(-1)?.content,'Zażółć gęślą');
    assert.equal(messages.at(-1)?.id,'msg');
    assert.equal(messages.at(-1)?.complete,true);
  });
}

test('ring Worker uses shared queues for both directions and wraps frames', {timeout: 8000}, async t => {
  const { build } = await import('esbuild');
  const js = await build({entryPoints:['src/ring.ts'],format:'esm',write:false});
  const {SharedMessageRingBufferReader, SharedMessageRingBufferWriter} = await import(
    'data:text/javascript;base64,'+Buffer.from(js.outputFiles[0].contents).toString('base64')
  );
  const commands = new SharedArrayBuffer(247);
  const events = new SharedArrayBuffer(373);
  const sender = new SharedMessageRingBufferWriter(commands);
  const receiver = new SharedMessageRingBufferReader(events);
  const worker = new Worker(new URL('./worker-host.mjs',import.meta.url), {
    workerData: import.meta.resolve('@adsq/chat-maker-angular/chat-maker.worker.mjs')
  });
  t.after(()=>worker.terminate());
  worker.postMessage({commands,events});
  const send = (type,payload)=>sender.writeAsync(Buffer.from(JSON.stringify({type,payload})));
  await send('config',{idField:'id',contentField:'content'});
  for (let i=0; i<24; i++) {
    const id = 'a'+i;
    await send('chunk',{id,role:'assistant',content:'cześć'+i,complete:true});
    const bytes = await receiver.readAsync();
    const packet = JSON.parse(new TextDecoder().decode(bytes));
    assert.equal(packet.kind,'event');
    assert.equal(packet.event,'message_upsert');
    assert.equal(packet.data.content,'cześć'+i);
    assert.equal(packet.data.id,id);
  }
  await assert.rejects(sender.writeAsync(new Uint8Array(300)),/too large/);
});
