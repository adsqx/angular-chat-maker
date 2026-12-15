import { DestroyRef, inject } from '@angular/core';
import {
  createStreamBinding, createTemplateStream,
  type StreamOptions, type StreamController, type TemplateController,
} from '@adsq/chat-maker-core/stream';

export { connectChatHistory } from '@adsq/chat-maker-core/stream';
export type {
  StreamMode, StreamBatchOptions, StreamField, StreamOptions, ChatStreamOptions,
  StreamRequest, StreamController, CompletedMessage, StreamHistoryPort,
  TemplateField, TemplateController,
} from '@adsq/chat-maker-core/stream';

export function injectChatStream(host: () => HTMLElement | null, options: StreamOptions): StreamController {
  const owner = inject(DestroyRef);
  const stream = createStreamBinding(host, options);
  owner.onDestroy(() => stream.dispose());
  return stream;
}

export function injectTemplateStream(options: StreamOptions): TemplateController {
  const owner = inject(DestroyRef);
  const stream = createTemplateStream(options);
  owner.onDestroy(() => stream.dispose());
  return stream;
}
