import { build } from 'esbuild';
import { readdir, readFile, writeFile } from 'node:fs/promises';
const outdir = 'dist/fesm2022';
for (const name of await readdir(outdir)) {
  if (!name.endsWith('.mjs')) continue;
  const path = outdir+'/'+name;
  const source = await readFile(path, 'utf8');
  await writeFile(path,source.replace(/^\/\/# sourceMappingURL=.*$/gm,''));
}
await build({
  entryPoints: ['chat-maker.worker','chat-maker.pm.worker','chat-maker.guarded.worker']
    .map(name=>'src/worker/'+name+'.ts'),
  outdir, outExtension:{'.js':'.mjs'}, target:'es2022',
  bundle:true, platform:'browser',format:'esm'
});
