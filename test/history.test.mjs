import assert from 'node:assert/strict';
import test from 'node:test';
import { build } from 'esbuild';

const js = await build({entryPoints:['src/history.ts'], bundle:true, write:false, format:'esm'});
const {mergeHistory} = await import('data:text/javascript;base64,'+
  Buffer.from(js.outputFiles[0].contents).toString('base64'));

test('restoring explicit history keeps same-id roles and consumes each previous slot once', () => {
  const thinking = {id:'m',role:'thinking',content:'draft',complete:true};
  const answer = {id:'m',role:'assistant',content:'answer',complete:true};
  const other = {id:'n',role:'assistant',content:'other'};
  const extra = {...answer,content:'more'};
  const batch = [thinking,answer,extra];
  const initial = mergeHistory([],batch);
  assert.deepEqual(initial,batch);
  const merged = mergeHistory([other],batch);
  assert.deepEqual(merged,[other,...batch]);
  assert.deepEqual(mergeHistory(merged,batch),merged);
  const replacement = {id:'m',role:'assistant',complete:true};
  const updated = mergeHistory(merged,[replacement]);
  assert.deepEqual(updated,[other,thinking,replacement,extra]);
  assert.equal(merged[2].content,'answer');
  assert.equal(updated[3],extra);
});
