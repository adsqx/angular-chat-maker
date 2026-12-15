import type { ChatRow } from '@adsq/chat-maker-core/runtime';

// Paths are arrays of literal own keys, not dotted selectors. A field named
// "a.b" therefore cannot collide with {a:{b:...}}. All values are plain data
// already validated by ChatEngine, not executable provider expressions.
type Change =
  | ['set', unknown]
  | ['append', string]
  | ['object', [string, Change][], string[]]
  | ['array', number, [number, Change][]];

export type RowPatch = {key: string; change: Change};

function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function safe(key: string) {
  return key !== '__proto__' && key !== 'constructor' && key !== 'prototype';
}

/** Diff only once per flush, against the last row transmitted to the host. */
function diff(before: unknown, after: unknown, depth: number): Change | undefined {
  if (Object.is(before, after)) return;
  if (typeof before === 'string' && typeof after === 'string' && after.startsWith(before))
    return ['append', after.slice(before.length)];
  // Bound recursive work even for deeply nested data. Replace just this branch.
  if (depth >= 64) return ['set', after];
  if (Array.isArray(before) && Array.isArray(after)) {
    const edits: [number, Change][] = [];
    for (let i=0; i<after.length; i++) {
      const item = diff(before[i], after[i], depth+1);
      if (item) edits.push([i,item]);
    }
    if (edits.length || before.length !== after.length) return ['array',after.length,edits];
    return;
  }
  if (record(before) && record(after)) {
    const edits: [string, Change][] = [];
    const removed = Object.keys(before).filter(key => safe(key) && !Object.hasOwn(after,key));
    for (const key of Object.keys(after)) {
      if (!safe(key)) continue;
      const item = diff(Object.hasOwn(before,key) ? before[key] : undefined, after[key], depth+1);
      if (item) edits.push([key,item]);
    }
    if (edits.length || removed.length) return ['object',edits,removed];
    return;
  }
  return ['set',after];
}

export function projectRow(key: string, before: ChatRow, after: ChatRow): RowPatch | undefined {
  const change = diff(before,after,0);
  return change ? {key,change} : undefined;
}

/** Copy changed ancestors once. Never modify previous template contexts. */
function apply(before: unknown, change: Change): unknown {
  switch (change[0]) {
    case 'set': return change[1];
    case 'append': {
      if (typeof before !== 'string') throw new TypeError('Missing text base');
      return before + change[1];
    }
    case 'array': {
      if (!Array.isArray(before)) throw new TypeError('Missing array base');
      const next = before.slice(0,change[1]);
      next.length = change[1];
      for (const [i,item] of change[2]) {
        if (!Number.isInteger(i) || i < 0 || i >= next.length) throw new RangeError('Bad row index');
        next[i] = apply(before[i],item);
      }
      return next;
    }
    case 'object': {
      if (!record(before)) throw new TypeError('Missing record base');
      const next = {...before};
      for (const key of change[2]) if (safe(key)) delete next[key];
      for (const [key,item] of change[1]) {
        if (safe(key)) next[key] = apply(Object.hasOwn(before,key) ? before[key] : undefined,item);
      }
      return next;
    }
  }
}

export function applyRowPatch(before: ChatRow, patch: RowPatch): ChatRow {
  return apply(before,patch.change) as ChatRow;
}
