import { DestroyRef, inject, signal } from '@angular/core';
import { createTrace, type TraceItem, type TraceMapper } from '@adsq/chat-maker-core/trace';

export { createTrace, readTrace, anthropicTrace, openaiResponsesTrace, aiSdkTrace } from '@adsq/chat-maker-core/trace';
export type {
  Trace, TraceItem, TraceStep, TraceKind, TraceStatus, TraceEvent, TraceSignal, TraceMapper,
} from '@adsq/chat-maker-core/trace';

/** A trace whose steps are a signal. Unchanged steps keep their identity for `@for`. */
export function injectTrace<Frame = any>(map?: TraceMapper<Frame>) {
  const owner = inject(DestroyRef);
  const trace = createTrace<Frame>(map);
  const steps = signal<readonly TraceItem[]>(trace.steps);
  owner.onDestroy(trace.subscribe(() => steps.set(trace.steps)));
  return { trace, steps: steps.asReadonly() };
}
