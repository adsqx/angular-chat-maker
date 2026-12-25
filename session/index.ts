import { DestroyRef, inject, signal } from '@angular/core';
import { createChatSession, type SessionOptions, type SessionStatus } from '@adsq/chat-maker-core/session';

export { createChatSession } from '@adsq/chat-maker-core/session';
export type {
  ChatSession, SessionOptions, SessionMessage, SessionDelta, SessionStatus, SessionContext, SessionSnapshot,
} from '@adsq/chat-maker-core/session';

/** A conversation controller with signals for its state, disposed with the component. */
export function injectChatSession(options: SessionOptions) {
  const owner = inject(DestroyRef);
  const session = createChatSession(options);
  const status = signal<SessionStatus>(session.status);
  const error = signal<string | undefined>(session.error);
  session.subscribe(() => { status.set(session.status); error.set(session.error); });
  owner.onDestroy(() => session.dispose());
  return { session, status: status.asReadonly(), error: error.asReadonly() };
}
