/** Compares the three projected-list Worker transports with the built worker assets.
 * npm run build && CHROMIUM_PATH=/path/to/chromium node bench/transports.mjs
 * Needs playwright-core (`npm install --no-save playwright-core@1.58.2`). */
import {createServer} from 'node:http';
import {readFile} from 'node:fs/promises';
import {build} from 'esbuild';
import {chromium} from 'playwright-core';

const ring = (await build({entryPoints: [new URL('../src/ring.ts', import.meta.url).pathname], bundle: true,
  write: false, format: 'esm', target: 'es2022'})).outputFiles[0].text;
const assets = new URL('../dist/fesm2022/', import.meta.url);
const server = createServer(async (request, response) => {
  const headers = {'cross-origin-opener-policy': 'same-origin', 'cross-origin-embedder-policy': 'require-corp'};
  const send = (type, body) => response.writeHead(200, {...headers, 'content-type': type}).end(body);
  if (request.url === '/') return send('text/html', '<!doctype html>');
  if (request.url === '/ring.js') return send('text/javascript', ring);
  try { send('text/javascript', await readFile(new URL('.' + request.url, assets))); }
  catch { response.writeHead(404).end(); }
});
await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
const browser = await chromium.launch({executablePath: process.env.CHROMIUM_PATH});
try {
  const page = await browser.newPage();
  await page.goto('http://127.0.0.1:' + server.address().port + '/');
  const cdp = await page.context().newCDPSession(page);
  await cdp.send('Performance.enable');
  const busy = async () => (await cdp.send('Performance.getMetrics')).metrics.find(m => m.name === 'TaskDuration').value * 1000;
  console.log(`Chromium ${browser.version()}; N streamed deltas for one message, median of 7 runs, ms`);
  console.log('| transport | N | until processed | main-thread task time |\n| --- | ---: | ---: | ---: |');
  for (const count of [200, 2000]) for (const [name, file] of [['ring', 'chat-maker.worker'], ['postmessage', 'chat-maker.pm.worker'], ['postmessage-guarded', 'chat-maker.guarded.worker']]) {
    const times = [], tasks = [];
    for (let run = 0; run < 7; run++) {
      const before = await busy();
      times.push(await page.evaluate(async ({name, file, count}) => {
        const worker = new Worker('/' + file + '.mjs', {type: 'module'});
        let done, send;
        const finished = new Promise(resolve => { done = resolve; });
        const event = message => {
          if (message.event === 'barrier') done();
          else if (message.event === 'batch') message.data.forEach(event);
        };
        if (name === 'ring') {
          const {SharedMessageRingBufferReader: Reader, SharedMessageRingBufferWriter: Writer} = await import('/ring.js');
          const commands = new SharedArrayBuffer(1 << 20), events = new SharedArrayBuffer(1 << 20);
          const writer = new Writer(commands), reader = new Reader(events), encoder = new TextEncoder(), decoder = new TextDecoder();
          worker.postMessage({commands, events});
          let chain = Promise.resolve();
          send = (type, payload) => { chain = chain.then(() => writer.writeAsync(encoder.encode(JSON.stringify({type, payload})))); };
          void (async () => {
            for (;;) {
              const message = JSON.parse(decoder.decode(await reader.readAsync()));
              event(message);
              if (message.event === 'barrier') return;
            }
          })();
        } else {
          worker.onmessage = e => event(e.data);
          send = (type, payload) => worker.postMessage({type, payload});
        }
        // Start the clock after the Worker has answered once.
        let ready;
        const started = new Promise(resolve => { ready = resolve; });
        const final = done;
        done = () => { done = final; ready(); };
        if (name === 'ring') {
          // The ring reader stops at its first barrier, so warm up with a fixed wait.
          done = final;
          await new Promise(resolve => setTimeout(resolve, 100));
        } else { send('barrier', {}); await started; }
        const start = performance.now();
        send('config', {idField: 'id'});
        for (let i = 0; i < count; i++) send('chunk', {id: 'm', role: 'assistant', content: 'word '});
        send('chunk', {id: 'm', role: 'assistant', content: '.', complete: true});
        send('barrier', {});
        await finished;
        const elapsed = performance.now() - start;
        worker.terminate();
        return elapsed;
      }, {name, file, count}));
      tasks.push(await busy() - before);
    }
    const median = list => list.sort((a, b) => a - b)[3].toFixed(1);
    console.log(`| ${name} | ${count} | ${median(times)} | ${median(tasks)} |`);
  }
} finally {
  await browser.close();
  server.close();
}
