import { effect, signal, type ElementRef } from '@angular/core';
import { codeBlocks, stickToBottom, type CodeBlockOptions, type StickToBottom } from '@adsq/chat-maker-core/dom';

export { codeBlocks, stickToBottom, createAnnouncer } from '@adsq/chat-maker-core/dom';
export type { StickToBottom, CodeBlockOptions, CodeToken } from '@adsq/chat-maker-core/dom';

type Host = () => HTMLElement | ElementRef<HTMLElement> | null | undefined;
const element = (host: Host) => {
  const value = host();
  return value && 'nativeElement' in value ? value.nativeElement : value;
};

/** Follow new content in the scroll container while the reader is at its end. Pass a
 * `viewChild` signal or any getter. */
export function injectStickToBottom(host: Host, options?: { threshold?: number }) {
  const atBottom = signal(true);
  let stick: StickToBottom | undefined;
  effect(onCleanup => {
    const node = element(host);
    // Effects also run while rendering on a server, which has no layout to follow.
    if (!node || typeof window === 'undefined') return;
    const value = stick = stickToBottom(node, options);
    value.subscribe(() => atBottom.set(value.atBottom));
    onCleanup(() => { value.dispose(); stick = undefined; });
  });
  return { atBottom: atBottom.asReadonly(), scrollToBottom: () => stick?.scrollToBottom() };
}

/** Copy buttons and highlighting for the code inside the element. */
export function injectCodeBlocks(host: Host, options?: CodeBlockOptions) {
  effect(onCleanup => {
    const node = element(host);
    if (!node || typeof window === 'undefined') return;
    onCleanup(codeBlocks(node, options).dispose);
  });
}
