# Angular Chat Maker

Standalone Angular 20.3 components and stream controllers. Your application owns the template, endpoint and conversation history. The shared [Chat Maker Core](https://github.com/adsqx/chat-maker-core) supplies the parsers, frame handling and incremental DOM renderer. The adapter does not include an application, a model provider or server credentials.

## Install from Git

Use a project with Angular Core and Common 20.3.x and RxJS 7.8.2. Install both packages at the application root; replace ANGULAR_COMMIT with a reviewed revision of this repository. Git installs build from source via the prepare script. This does not assume either package is on the npm registry.

```sh
npm install 'git+https://github.com/adsqx/chat-maker-core.git#ba6c49b1204f32d519309cb23210a271b78188a8' \
            'git+https://github.com/adsqx/angular-chat-maker.git#ANGULAR_COMMIT'
```

Core 0.0.0-stream.10, Angular and RxJS are peers. The application supplies one compatible copy of each. Use an Angular-compatible Node version (tested on Node 24), npm and Git. Allow the builds of the packages you trust.

## Project a message template

```ts
import { Component, inject } from '@angular/core';
import { ChatMaker, ChatService, MessageFieldDirective } from '@adsq/chat-maker-angular';

@Component({
  selector: 'answer-list',
  imports: [ChatMaker, MessageFieldDirective],
  template: `
    <button (click)="show()">Add message</button>
    <chat-maker idField="id" contentField="content">
      <ng-template let-message>
        <div [messageField]="message" path="content || args"
             [complete]="message.complete"></div>
      </ng-template>
    </chat-maker>
  `
})
export class AnswerList {
  private chat = inject(ChatService);
  show() {
    this.chat.addChunk({
      id: crypto.randomUUID(), role: 'assistant',
      content: '**Hello**', complete: true
    });
  }
}
```

Send deltas with the same string ID to update a message. Use distinct IDs for different messages. Bind a new array to `[allMessages]` to merge history, or an empty array to clear the list. Use developer-controlled field paths and one empty host per field. Do not assign provider HTML directly to the DOM.

The compatibility API (`ChatService.addChunk` or `chunks(value)`) broadcasts to **all** subscribed lists in the same JavaScript realm. For isolated conversations use the controllers below. The default projected list subscribes to chunks on the main thread and does not create a Worker. The list's `streamConfig` input is for Worker fetch only: enable `[useWorker]="true"`, set a transport, and bind a stable config such as `{url: '/api/chat', method: 'GET', protocol: 'ndjson'}`. Without a config it forwards service chunks instead. If Worker startup is unsupported the list subscribes to service chunks; it does not replay a failed request on the main thread.

### Projected list transports

- `postmessage`: structured-clone messages.
- `postmessage-guarded`: ordered field delta batches; initial text, reset and completion are not delayed by the batch timer.
- `ring` (default when Workers are enabled): two single-producer/single-consumer SharedArrayBuffer queues, 1 MiB per direction including framing. Only JSON chat commands and events, not general RPC or binary codecs. Individual frames must fit the queue. Requires a secure, cross-origin isolated page. Serve the document with COOP `same-origin` and COEP `require-corp`, and the Worker script with a compatible COEP. Otherwise select a postMessage transport.

Keep the selected exported asset (`chat-maker.pm.worker.mjs`, `chat-maker.guarded.worker.mjs` or `chat-maker.worker.mjs`, respectively) next to the emitted module that creates it, or let your bundler rewrite its module-relative Worker URL. Serve it as JavaScript from a trusted same-origin location and allow it in your CSP.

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
