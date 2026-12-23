import { rowKey, type ChatRow } from '@adsq/chat-maker-core/runtime';
import { projectRow, type RowPatch } from '../row-patches';

/** The first row creates the Angular template immediately. Subsequent changes
 * share a message per update interval, including interleaved rows. A final
 * change is flushed before the stream's completion event. */
export class RowBatcher {
  private sent = new Map<string,ChatRow>();
  private pending = new Map<string,ChatRow>();
  private timer?: ReturnType<typeof setTimeout>;
  constructor(
    private initial: (row: ChatRow) => void,
    private send: (patches: RowPatch[]) => void,
    private render: (row: ChatRow) => void,
  ) {}

  publish(row: ChatRow, split: boolean, complete: boolean) {
    const key = rowKey(row.id,row.role,split);
    if (!this.sent.has(key)) {
      this.sent.set(key,row);
      this.initial(row);
      this.render(row);
      return;
    }
    this.pending.set(key,row);
    if (complete || this.pending.size >= 64) this.flush();
    else this.timer ??= setTimeout(() => this.flush(),16);
  }

  flush() {
    clearTimeout(this.timer);
    this.timer = undefined;
    const patches: RowPatch[] = [];
    for (const [key,row] of this.pending) {
      const patch = projectRow(key,this.sent.get(key)!,row);
      if (patch) {
        patches.push(patch);
        this.render(row);
      }
      this.sent.set(key,row);
    }
    this.pending.clear();
    if (patches.length) this.send(patches);
  }

  reset() {
    clearTimeout(this.timer);
    this.timer = undefined;
    this.sent.clear();
    this.pending.clear();
  }
}
