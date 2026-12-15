# Routing chunks to Angular Chat Maker

Each mounted list has its own inbox, Worker and field registrations. A message
ID is local to that list, not a way to select it. Use a separate channel for
each conversation, especially when two lists are visible at once.

## Explicit channels

```ts
import { Component, inject, OnDestroy } from '@angular/core';
import { ChatMaker, ChatService, MessageFieldDirective, chunks } from '@adsq/chat-maker-angular';

@Component({
  selector: 'answer-comparison',
  imports: [ChatMaker, MessageFieldDirective],
  template: `
    <chat-maker [channel]="left" idField="id" contentField="content">
      <ng-template let-message>
        <div [messageField]="message" path="content"></div>
      </ng-template>
    </chat-maker>
    <chat-maker [channel]="right" idField="id" contentField="content">
      <ng-template let-message>
        <div [messageField]="message" path="content"></div>
      </ng-template>
    </chat-maker>
    <button (click)="feed()">Compare</button>
  `
})
export class AnswerComparison implements OnDestroy {
  private chat = inject(ChatService);
  readonly left = this.chat.openChannel();
  readonly right = this.chat.openChannel();

  feed() {
    this.left.addChunk({id: 'same', role: 'assistant', content: 'Left'});
    chunks({id: 'same', role: 'assistant', content: 'Right'}, this.right);
  }

  ngOnDestroy() {
    this.left.close();
    this.right.close();
  }
}
```

The list connects on mount and disconnects on cleanup. The caller owns an
explicit channel and closes it after use. A second simultaneous attachment
of the same channel throws. Do not call `connect()` manually in a component.
Send only after mount: inboxes are not replay buffers. Cancel application-owned
network producers when switching conversations. Prefer opening a fresh channel
for a new conversation so late callbacks still address the old, closed channel.

## Migration from the shared inbox

- For one implicit list, injected `ChatService.addChunk(value)` forwards to
  the sole implicit list under that service. It returns false for ambiguous
  routing instead of broadcasting. Different Angular roots do not share
  the injected service. When using a template reference, send directly to
  `maker.chatService.addChunk(value)` for that implicit list.
- The standalone browser helper `chunks(value)` sends only when exactly one
  implicit list is mounted. It returns false for zero or multiple candidates.
  It cannot identify which application or request called it. Use explicit
  channels for concurrent producers, multiple apps, or SSR. No module-level
  implicit routing is enabled on the server.
- Lists with `[channel]` are **not** implicit destinations. Address the supplied
  channel directly. The `chunks` Subject is local to its service; writing to
  an injected root Subject is not a substitute for `addChunk` or targeted sends.
  If a broadcast is intentional, loop over the desired channels explicitly.
- Worker fetch via `streamConfig` and application-fed chunks are different
  sources. A list configured to fetch does not subscribe to incoming chunks.

## Cancellation and field identity

Worker field registrations distinguish message ID, role, path and slot.
Two slots may display the same field independently. Rebinding or detaching a
slot removes its registration. An obsolete Worker's callbacks cannot publish
into its replacement.

For a sole active request, cancelling or replacing a run fences pending events
before new data is accepted. The next request after cancellation resets Worker
accumulation. Stopping one of several parallel requests on one port does not
discard other streams' pending packets. Streams on a **single** list share
its message store; use distinct message IDs there, or separate lists for
independently restartable conversations with overlapping IDs.
