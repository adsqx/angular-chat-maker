# Guide

## Published npm release

Use a project with Angular Core and Common 20.3.x (peer range `>=20.3.0 <21`) and RxJS 7.8.2 (peer range `^7.8.2`). Use a Node version supported by Angular; builds were tested on Node 24.

Install one copy of Core alongside [@adsq/chat-maker-angular](https://www.npmjs.com/package/@adsq/chat-maker-angular) at the application root:

```sh
npm install @adsq/chat-maker-core@0.0.0-stream.13 @adsq/chat-maker-angular@0.0.0-stream.13
```

The source examples below use the `stream.14` Git revision. It accepts Angular 20.3, 21 and 22 (peer range `>=20.3.0 <23`): the package is built with 20.3.26, and its tests also pass on 21.2.28 and 22.3.4. For the typed template directive and indexed updates, install the adapter and its matching Core from Git.

## Install this revision from Git

Replace `CORE_SHA` and `ADAPTER_SHA` with reviewed commits. Use the Core revision pinned in this adapter's `package.json` for the chosen adapter commit.

```sh
npm install 'git+https://github.com/adsqx/chat-maker-core.git#CORE_SHA' 'git+https://github.com/adsqx/angular-chat-maker.git#ADAPTER_SHA'
```

Git installs build via `prepare`; allow lifecycle scripts only for revisions you trust. For a source checkout, use an Angular-compatible Node version, then run `npm ci`, `npm test` and `npm pack`.

## Built-in message body

Import only `ChatMaker`. No projected template or directive import is required:

```html
<chat-maker [allMessages]="history" />
```

For example, set `history = [{id: 'm', role: 'assistant', content: '**Hello**', complete: true}]`.
The default body uses Core's shared answer selector and the same incremental
Markdown renderer as a template-owned field. Each row exposes `data-role`
and `data-message-id`. To override the selected path, set
`contentField="parts[0].body.text"`. Live service chunks and Worker fetch
use this same body. A projected template completely replaces the fallback;
Angular does not render both.

Each explicit history record gets its own slot, even when two roles share
an ID. A new history batch updates previous slots by ID, role and occurrence,
appends new records and leaves unrelated records in place. Pass an empty array
to clear history. The `splitOnRoleChange` input controls how incoming live
fragments are grouped, not how many explicit history records are shown.

## Typed custom fields and tools

Use `strictTemplates` and import `ChatMessageDirective`. Bind `[chatMessage]`
to the list reference or to a typed array. Angular infers the type of the
implicit row and checks nested fields, tool results and method arguments.
A plain `<ng-template let-message>` still works. The type describes application
data. Validate provider payloads before relying on required fields.

```ts
import { Component, viewChild } from '@angular/core';
import { ChatMaker, ChatMessageDirective, MessageFieldDirective, type FieldModes } from '@adsq/chat-maker-angular';

interface Answer {
  id: string;
  content?: string;
  tool?: { status?: string; results?: { title: string }[] };
}

@Component({
  selector: 'answer-tools',
  imports: [ChatMaker, ChatMessageDirective, MessageFieldDirective],
  template: `
    <chat-maker #chat [allMessages]="history" [fieldModes]="modes">
      <ng-template [chatMessage]="chat" let-message let-index="index">
        <small>{{ index + 1 }} {{ message.tool?.status }}</small>
        @for (result of message.tool?.results ?? []; track $index) {
          <span>{{ result.title }}</span>
        }
        <div [messageField]="message" path="content"></div>
      </ng-template>
    </chat-maker>
  `
})
export class AnswerTools {
  readonly history: readonly Answer[] = [];
  readonly modes: FieldModes = { 'tool.results': 'snapshot', content: 'delta' };
  readonly chat = viewChild.required<ChatMaker<Answer>>('chat');

  simulate() {
    this.chat().feed([
      {id:'m', content:'Searching', tool:{status:'running'}},
      {id:'m', content:'…', tool:{status:'done', results:[{title:'Found'}]}, complete:true}
    ]);
  }
}
```

The list implements `ChatMakerHandle<T>` (also exported as `ChatController<T>`).
Direct `feed(chunkOrBatch)` is synchronous on main. Service chunks are grouped
per animation frame. A Worker processes either form asynchronously.
`getMessages()` returns the latest committed snapshot. Treat it as immutable.
`setMessages(rows)` replaces the conversation and cancels pending stream work.
`reset()` clears it. The additive `[allMessages]` binding remains available.
Use `[maxMessages]` to configure the Core limit on distinct IDs (default 1,024).

## Native Angular templates

Use normal Angular interpolation, conditionals, pipes and component methods.
No field directive is required. The same template works with main-thread
chunks and with Worker fetch. For the latter, serve the selected Worker
asset as described below.

```ts
import { Component } from '@angular/core';
import { ChatMaker, type StreamConfig } from '@adsq/chat-maker-angular';

@Component({
  selector: 'answer-list',
  imports: [ChatMaker],
  template: `
    <chat-maker [useWorker]="true" transport="postmessage-guarded"
                idField="id" [streamConfig]="request">
      <ng-template let-message>
        <span>{{ message.key?.key2?.key3 }}</span>
        @if (message.flags?.hot) {
          <strong>{{ label(message.parts?.[0]?.body?.text) }}</strong>
        }
        @if (message.complete) { <small>Done</small> }
      </ng-template>
    </chat-maker>
  `
})
export class AnswerList {
  readonly request: StreamConfig = {url: '/api/chat', method: 'GET', protocol: 'ndjson'};
  label(text?: string) { return text?.toUpperCase() ?? ''; }
}
```

With a Worker the first record for each message is sent immediately. The Worker
coalesces later changes for about 16 ms, or flushes at completion. Growing
strings send suffixes; corrections replace the affected value. Nested arrays
and records reuse unchanged host branches. Angular renders through its normal
change detection cycle; several tokens can appear in one paint. The list
continues to own the row template and retains its DOM between updates.
Rows use OnPush change detection. A stream update publishes only changed row
references. Worker field decoding runs on the first update, on a coalesced
row change and at completion. Each mounted field receives its own patches.
For cumulative snapshots set `contentMode="snapshot"`; the default expects
deltas. Use `[splitOnRoleChange]="true"` when roles share an ID.

This API exposes the initial record and its subsequent changes to the host,
including fields no current binding reads. It cannot infer a safe projection
from arbitrary Angular expressions. Only serve records the client is permitted
to receive. For a strict selected-fields-only boundary, use
`injectTemplateStream` with dedicated slots. Do not mix fetch producers.

Send deltas with the same string ID to update a message. Use distinct IDs for different messages. A new `[allMessages]` array adds unseen messages and replaces records with matching ID, role and occurrence. Omitted fields on a replacement disappear. An empty array clears the list. Use developer-controlled field paths and one empty host per field. Do not assign provider HTML directly to the DOM.

Chats are isolated per mounted list. For two simultaneous lists, create two channels with `inject(ChatService).openChannel()`, pass one per list via `[channel]`, and call `channel.addChunk(value)` or `chunks(value,channel)`. Close caller-owned channels on teardown. An ambiguous untargeted write returns false instead of broadcasting. See [migration and isolation](ISOLATION.md). The default projected list subscribes to chunks on the main thread and does not create a Worker. The list's `streamConfig` input is for Worker fetch only: enable `[useWorker]="true"`, set a transport, and bind a stable config such as `{url: '/api/chat', method: 'GET', protocol: 'ndjson'}`. Without a config it forwards service chunks instead. If Worker startup is unsupported the list subscribes to service chunks; it does not replay a failed request on the main thread.

### Projected list transports

- `postmessage`: structured-clone messages.
- `postmessage-guarded`: ordered field delta batches; initial text, reset and completion are not delayed by the batch timer.
- `ring` (default when Workers are enabled): two single-producer/single-consumer SharedArrayBuffer queues, 1 MiB per direction including framing. Only JSON chat commands and events, not general RPC or binary codecs. Individual frames must fit the queue. Requires a secure, cross-origin isolated page. Serve the document with COOP `same-origin` and COEP `require-corp`, and the Worker script with a compatible COEP. Otherwise select a postMessage transport. Isolated browsers without `Atomics.waitAsync` fall back to the standard postMessage Worker. Serve that asset as well when supporting those browsers. Idle queues never poll with timers.

Keep the selected exported asset (`chat-maker.pm.worker.mjs`, `chat-maker.guarded.worker.mjs` or `chat-maker.worker.mjs`, respectively) next to the emitted module that creates it, or let your bundler rewrite its module-relative Worker URL. Serve it as JavaScript from a trusted same-origin location and allow it in your CSP.

Cost of the transports for one message of N streamed deltas (median of 7 runs, Chromium 159, shared Xeon VM; `npm run build && CHROMIUM_PATH=... node bench/transports.mjs`):

| transport | N | until processed, ms | main-thread task time, ms |
| --- | ---: | ---: | ---: |
| `ring` | 200 | 4.1 | 2.9 |
| `postmessage-guarded` | 200 | 3.4 | 1.8 |
| `ring` | 2000 | 14.1 | 8.0 |
| `postmessage-guarded` | 2000 | 15.6 | 4.0 |

`ring` is the default but did not save main-thread time here, and it needs cross-origin isolation. Prefer `transport="postmessage-guarded"` unless your own measurement says otherwise.

## Isolated streams

```ts
import { Component, ElementRef, viewChild } from '@angular/core';
import { injectChatStream } from '@adsq/chat-maker-angular/stream';

@Component({
  selector: 'chat-answer',
  template: '<button (click)="read()">Read</button><div #answer></div>'
})
export class ChatAnswer {
  private host = viewChild<ElementRef<HTMLElement>>('answer');
  private stream = injectChatStream(() => this.host()?.nativeElement ?? null, {
    mode: 'main', batchMs: 16
  });
  read() {
    return this.stream.start({
      url: '/api/chat', method: 'GET', protocol: 'ndjson', contentField: 'content'
    });
  }
}
```

An example response line is `{"id":"a","role":"assistant","content":"Hello"}`. Use `mode: 'worker'` and `workerUrl: '/assets/stream.worker.mjs'` to fetch, decode and parse in a Worker. Copy **Core's** exported `@adsq/chat-maker-core/stream.worker.mjs` to that URL. This is separate from the projected list transports. Main mode loads its engine lazily, without starting a Worker. Preserve the dynamic import in your build.

For multiple template slots use `injectTemplateStream(options)`, then `bind({ host, path: 'content || args' })` on its controller. Inject either controller in an Angular injection context. Both dispose automatically on destruction. See Core for field selection, protocol limits and history handling. Use only endpoints and headers your application controls.

## Development

Run `npm install` and `npm test` from the repository root. Tests build the Angular package and Workers, check declarations and injection lifetime, exercise NDJSON and SSE with a local HTTP server, and verify shared queue wraparound with Worker threads. They do not contact an external provider. Run `npm pack` to create the distributable archive.


## One default renderer

Both MessageField and /stream use Chat Maker Core's FieldCodec and SafeDomOps. The framework owns the surrounding template. Pass a path such as `key.key2.key3`, `{{key.key2.key3}}` or `{{items[0].label || title}}`; only data paths are accepted, not executable expressions. Changing the selected path resets that field. Use the same ID for successive fragments. Identical adjacent text deltas append twice; set contentMode to snapshot when each incoming value replaces the preceding field. A correction does not rebuild surrounding rows. Restored records should include complete: true if no more text is expected. Host render callbacks remain the application's responsibility.

Native interpolation displays escaped text, not Markdown. To opt into
incremental Markdown for a particular field, import `MessageFieldDirective`
alongside `ChatMaker` and use an empty element such as
`<div [messageField]="message" path="parts[0].body.text || content"></div>`.
For a dynamic path use `[path]="fieldPath"` so Angular does not consume any
braces in the selector. Do not interpolate into a directive-owned host.
Keep Worker assets and the Angular package on the same revision; their
internal row-patch protocol is version-specific.

## Field updates

Configure a stable `fieldModes` map when creating ChatMaker. Use exact provider paths,
for example `{ 'tool.matches': 'snapshot', 'meta.label': 'snapshot', 'content': 'delta' }`.
When using a stream controller, pass the map in its `start` request instead.
Unspecified text appends, including repeated tokens; status and results replace by
default. Absent fields are preserved, explicit null clears the branch, and an
explicit snapshot of a list replaces it (including an empty list).

For a template stream, `bind({ host, path: 'status', when: value => value !== 'idle' })`
gates the selected value before any trusted select/render callbacks. The predicate
executes only in the host, not in the Worker. Only select data the host may receive:
even a hidden value is available to the predicate. Keep the Worker assets and
the core package at the same revision.

Use the Angular input `[fieldModes]="fieldModes"` for projected rows, including Worker transports.
