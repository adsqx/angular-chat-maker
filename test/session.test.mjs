import '@angular/compiler';
import { createEnvironmentInjector, runInInjectionContext } from '@angular/core';
import { injectChatSession } from '@adsq/chat-maker-angular/session';
import { injectTrace, openaiResponsesTrace } from '@adsq/chat-maker-angular/trace';
import { ChatEngine } from '@adsq/chat-maker-core/runtime';
import test from 'node:test';
import assert from 'node:assert/strict';

test('session and trace injectables expose signals and stop with their injector', async () => {
  const engine = new ChatEngine();
  const chat = {
    feed: chunk => { engine.feed(chunk); }, getMessages: () => engine.getMessages(),
    setMessages: rows => engine.setMessages(rows), reset: () => engine.reset(),
  };
  let signal, receive;
  const owner = createEnvironmentInjector([], null);
  const { value, trace } = runInInjectionContext(owner, () => ({
    value: injectChatSession({ chat, batchMs: 0, request: () => ({ url: '/chat' }),
      transport: (_, abort, send) => new Promise((resolve, reject) => {
        signal = abort; receive = send;
        abort.addEventListener('abort', () => reject(abort.reason), { once: true });
      }) }),
    trace: injectTrace(openaiResponsesTrace()),
  }));
  const run = value.session.send('hi');
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(value.status(), 'submitted');
  receive({ content: 'Hello' });
  assert.equal(value.status(), 'streaming');
  trace.trace.push({ type: 'response.output_item.added', item: { type: 'function_call', id: 'f', call_id: 'c', name: 'read' } });
  assert.deepEqual(trace.steps().map(step => [step.id, step.status]), [['c', 'running']]);
  owner.destroy();
  await run;
  assert.equal(signal.aborted, true);
  assert.equal(engine.getMessages().at(-1).status, 'aborted');
  assert.equal(value.error(), undefined);
});
