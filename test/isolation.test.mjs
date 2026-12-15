import '@angular/compiler';
import assert from 'node:assert/strict';
import test from 'node:test';
import {ChatService, chunks} from '@adsq/chat-maker-angular';

test('same message ID, two mounted inboxes, no implicit broadcast and clean detach', t => {
  const previous = Object.getOwnPropertyDescriptor(globalThis,'window');
  Object.defineProperty(globalThis,'window',{value:{},configurable:true});
  t.after(() => previous ? Object.defineProperty(globalThis,'window',previous) : delete globalThis.window);
  const parent = new ChatService();
  const a = parent.openChannel(), b = parent.openChannel();
  const left = [], right = [];
  a.chunks.subscribe(value => left.push(value.content));
  b.chunks.subscribe(value => right.push(value.content));
  try {
    const disconnectA = a.connect();
    parent.addChunk({id:'m',content:'one'});
    chunks({id:'m',content:'two'});
    const disconnectB = b.connect();
    assert.equal(parent.addChunk({id:'m',content:'ambiguous'}), false);
    assert.equal(chunks({id:'m',content:'ambiguous'}), false);
    a.addChunk({id:'m',content:'left'});
    chunks({id:'m',content:'right'}, b);
    assert.deepEqual(left,['one','two','left']);
    assert.deepEqual(right,['right']);
    disconnectA();
    const disconnectAgain = a.connect();
    disconnectA(); // obsolete lease must not detach the new attachment
    assert.equal(chunks({id:'m',content:'ambiguous'}), false);
    disconnectAgain();
    parent.addChunk({id:'m',content:'last'});
    assert.deepEqual(right,['right','last']);
    disconnectB();
    assert.equal(chunks({id:'m'}),false);
  } finally { parent.close(); }
  assert.equal(a.addChunk({id:'m'}),false);
  assert.throws(() => b.connect(), /closed/);
});

test('explicit channel is exclusive; implicit fallback cannot reach it', () => {
  const service = new ChatService();
  const explicit = service.openChannel();
  const messages = [];
  explicit.chunks.subscribe(chunk => messages.push(chunk));
  try {
    const release = explicit.connect(true);
    assert.throws(() => explicit.connect(true), /one list/);
    service.addChunk('unscoped');
    assert.equal(chunks('unscoped'),false);
    chunks('scoped', explicit);
    assert.deepEqual(messages,['scoped']);
    release();
    explicit.connect(true);
    explicit.addChunk('reconnected');
    assert.deepEqual(messages,['scoped','reconnected']);
  } finally { service.close(); }
});

test('injected root sends only to its own app, never to another app', () => {
  const a = new ChatService(), b = new ChatService();
  const first = a.openChannel(), second = b.openChannel();
  const messages = [];
  first.chunks.subscribe(v => messages.push(['a',v]));
  second.chunks.subscribe(v => messages.push(['b',v]));
  try {
    first.connect(); second.connect();
    a.addChunk('1'); b.addChunk('2');
    assert.equal(chunks('ambiguous'),false);
    assert.deepEqual(messages,[['a','1'],['b','2']]);
    a.close();
    a.addChunk('late');
    assert.deepEqual(messages,[['a','1'],['b','2']]);
  } finally { a.close(); b.close(); }
});

test('server-side helper cannot address another request through an implicit registry', () => {
  const parent = new ChatService();
  const child = parent.openChannel();
  const seen = [];
  try {
    child.connect();
    child.chunks.subscribe(v => seen.push(v));
    assert.equal(chunks('implicit'),false);
    chunks('scoped',child);
    parent.addChunk('injected');
    assert.deepEqual(seen,['scoped','injected']);
  } finally { parent.close(); }
});
