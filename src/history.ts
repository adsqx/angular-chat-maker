import { rowKey } from '@adsq/chat-maker-core/runtime';

type RecordWithIdentity = { id?: string | number; role?: string };

/** A host batch contains records, not streamed fragments. Its occurrences
 * remain distinct even if a future stream would group them by id alone. */
export function mergeHistory<T extends RecordWithIdentity>(current: readonly T[], incoming: readonly T[]): T[] {
  if (!current.length) return incoming.slice();
  const previous = new Map<string, number[]>();
  const merged = current.slice();
  // Reverse indexing lets each occurrence consume one old slot in O(1).
  for (let i = current.length - 1; i >= 0; i--) {
    const row = current[i];
    if (row?.id == null) continue;
    const key = rowKey(String(row.id), row.role, true);
    const indices = previous.get(key);
    if (indices) indices.push(i);
    else previous.set(key, [i]);
  }
  for (const row of incoming) {
    const index = row?.id == null ? undefined : previous.get(rowKey(String(row.id), row.role, true))?.pop();
    if (index === undefined) merged.push(row);
    else merged[index] = row;
  }
  return merged;
}
