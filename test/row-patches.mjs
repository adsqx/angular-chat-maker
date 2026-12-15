import { build } from 'esbuild';
const compiled = await build({entryPoints:['src/row-patches.ts'], format:'esm', write:false});
export const { projectRow, applyRowPatch } = await import(
  'data:text/javascript;base64,'+Buffer.from(compiled.outputFiles[0].contents).toString('base64')
);
