# Angular Chat Maker

Standalone Angular components (20.3 to 22) and injectables that show a streaming AI chat: a message list with safe, incrementally rendered Markdown, on [Chat Maker Core](https://github.com/adsqx/chat-maker-core). Bring your own endpoint, input and CSS. Optional Web Worker for fetching and parsing.

Requires Angular 20.3, 21 or 22 and RxJS 7.8.2 or newer 7. The npm release `stream.13` accepts only 20.3.

## Install

Git preview `0.0.0-stream.14`. Replace the SHAs with reviewed commits and use the Core revision pinned in this package's `package.json`. `prepare` builds on install. The npm release `stream.13` is older and has none of the optional entries.

```sh
npm install 'git+https://github.com/adsqx/chat-maker-core.git#CORE_SHA' 'git+https://github.com/adsqx/angular-chat-maker.git#ADAPTER_SHA'
```

## Example

```ts
import {Component, viewChild} from '@angular/core';
import {ChatMaker} from '@adsq/chat-maker-angular';
import {injectChatSession} from '@adsq/chat-maker-angular/session';
import {openaiChat} from '@adsq/chat-maker-core/presets';

@Component({
  selector: 'app-chat',
  imports: [ChatMaker],
  template: `
    <chat-maker />
    <form (submit)="send($event, text)"><input #text /> <button>Send</button></form>
    @if (chat.status() === 'submitted' || chat.status() === 'streaming') {
      <button (click)="chat.session.stop()">Stop</button>
    }
  `,
})
export class Chat {
  private list = viewChild(ChatMaker);
  readonly chat = injectChatSession({
    chat: () => this.list(),
    map: openaiChat,
    request: history => ({url: '/api/chat', body: JSON.stringify({messages: history})}),
  });
  send(event: Event, input: HTMLInputElement) {
    event.preventDefault();
    void this.chat.session.send(input.value);
    input.value = '';
  }
}
```

## Size

gzip -9, minified, Angular and RxJS external, Core included, bundled with esbuild without the Angular CLI optimizer. [Method and versions](https://github.com/adsqx/chat-maker-core/blob/main/bench/compare/RESULTS.md).

| render one streamed Markdown answer | kB |
| --- | ---: |
| `ngx-markdown` 20 + `marked` | 26.1 |
| **`MessageFieldDirective`** | **39.0** |

| message list, streaming answer, stop and regenerate | kB |
| --- | ---: |
| **`ChatMaker` + `injectChatSession` + `openaiChat`** | **42.4** |
| AI SDK `Chat` + `ngx-markdown` (no list component) | 51.4 |

For Markdown alone `ngx-markdown` is smaller: the field directive still pulls in the list's Worker client, and `ngx-markdown` has no incremental renderer.

## Performance

Milliseconds to stream an answer with code, tables and lists, Chromium 159 on a shared Xeon VM; "over" means stopped after 2.5 s. These time the renderers without Angular change detection.

| renderer | 20k chars, 4 per update | 20k, 100 per update | 100k, 100 per update | selection |
| --- | ---: | ---: | ---: | --- |
| **Core renderer used by this package** | 282 | 120 | 1253 | kept |
| `marked` + Angular sanitizer (`ngx-markdown`'s pipeline) | over | over | over | lost |

## Optional entries

None of them is part of the default import.

| entry | gives | details |
| --- | --- | --- |
| `./stream` | one answer or selected fields, main thread or Worker | [guide](docs/guide.md) |
| `./session` | `injectChatSession`: send, stop, resume, regenerate, edit with branches, approval, persistence | [session](https://github.com/adsqx/chat-maker-core/blob/main/docs/session.md) |
| `./trace` | `injectTrace`: reasoning, tool calls and sources as plain steps | [trace](https://github.com/adsqx/chat-maker-core/blob/main/docs/trace.md) |
| `./dom` | `injectStickToBottom`, `injectCodeBlocks`: follow the end of the answer, copy buttons, highlighting | [DOM helpers](https://github.com/adsqx/chat-maker-core/blob/main/docs/dom.md) |

The session runs on the main thread; do not combine it with `[useWorker]`.

More: [guide](docs/guide.md) (templates, typed fields, Worker transports), [isolation and migration](docs/ISOLATION.md).

## Development

Node 22.13 or newer. `npm install`, `npm test`, `npm pack`. Tests build the package and Workers, check declarations, exercise NDJSON and SSE with a local server and the shared queue with Worker threads.
