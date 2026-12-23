import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync, writeFileSync, rmSync} from 'node:fs';
import {join, resolve} from 'node:path';
import {performCompilation, readConfiguration} from '@angular/compiler-cli';
import ts from 'typescript';

test('strict Angular templates infer custom fields, nested tools and the controller from readonly history', t => {
  const folder = mkdtempSync(resolve('test','.template-'));
  t.after(() => rmSync(folder,{recursive:true,force:true}));
  const file = join(folder,'host.ts');
  writeFileSync(file, `
    import { Component } from '@angular/core';
    import { ChatMaker, ChatMessageDirective, MessageFieldDirective, type ChatController } from '@adsq/chat-maker-angular';
    interface Row { id:string; tool?: { status:string; results: {title:string}[] }; }
    @Component({
      selector:'test-host',
      imports:[ChatMaker, ChatMessageDirective, MessageFieldDirective],
      template:\`
        <chat-maker #chat [allMessages]="history">
          <ng-template [chatMessage]="chat" let-row let-index="index">
            @if (row.tool; as tool) {
              {{ index.toFixed() }} {{ tool.status }} {{ tool.results[0].title.toUpperCase() }}
              {{ tool.results[0].invalidResult }}
            }
            <div [messageField]="row" path="tool.results[0].title"></div>
          </ng-template>
        </chat-maker>
        <chat-maker>
          <ng-template [chatMessage]="history" let-row>{{ row.invalidField }}</ng-template>
        </chat-maker>
        {{ check(chat) }}
      \`
    })
    export class Host {
      readonly history: readonly Row[] = [];
      check(chat: ChatController<Row>) { return chat.getMessages()[0]?.tool?.status; }
    }
  `);
  const {options} = readConfiguration(resolve('tsconfig.json'));
  const {diagnostics} = performCompilation({
    rootNames:[file], options:{...options, noEmit:true, skipLibCheck:true},
  });
  const errors = diagnostics.filter(d=>d.category===ts.DiagnosticCategory.Error)
    .map(d=>ts.flattenDiagnosticMessageText(d.messageText,'\n'));
  assert.equal(errors.length,2,errors.join('\n'));
  assert.ok(errors.some(e=>e.includes("Property 'invalidResult' does not exist")), errors.join('\n'));
  assert.ok(errors.some(e=>e.includes("Property 'invalidField' does not exist")), errors.join('\n'));
});
