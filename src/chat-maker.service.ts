import { Injectable, type OnDestroy } from '@angular/core';
import { Subject } from 'rxjs';

// The unscoped helper has no injector. Only implicit, mounted browser
// channels are candidates; an explicit channel is never a fallback destination.
const implicit = new Set<ChatService>();

@Injectable({providedIn: 'root'})
export class ChatService implements OnDestroy {
  readonly chunks = new Subject<any>();
  private parent?: ChatService;
  private children = new Set<ChatService>();
  private destinations = new Set<ChatService>();
  private release?: () => void;
  private closed = false;

  /** A separate inbox. Creating it does not subscribe or enable implicit routing. */
  openChannel(): ChatService {
    if (this.closed) throw new Error('Chat channel is closed');
    const child = new ChatService();
    child.parent = this;
    this.children.add(child);
    return child;
  }

  /** Attach one list and release the lease from its effect cleanup. */
  connect(explicit = false): () => void {
    if (this.closed) throw new Error('Chat channel is closed');
    if (this.release) throw new Error('A chat channel can only be attached to one list');
    if (!explicit) {
      if (typeof window !== 'undefined') implicit.add(this);
      this.parent?.destinations.add(this);
    }
    const disconnect = () => {
      if (this.release !== disconnect) return;
      this.release = undefined;
      implicit.delete(this);
      this.parent?.destinations.delete(this);
    };
    this.release = disconnect;
    return disconnect;
  }

  /** Return false rather than broadcast to several conversations or a closed channel. */
  addChunk(value: unknown): boolean {
    if (this.closed) return false;
    if (!this.release && this.destinations.size > 1) return false;
    // Capture before publishing: a synchronous observer might switch lists.
    const child = !this.release ? this.destinations.values().next().value : undefined;
    this.chunks.next(value);
    if (child && this.destinations.has(child)) child.chunks.next(value);
    return true;
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.release?.();
    this.parent?.children.delete(this);
    this.parent = undefined;
    for (const child of this.children) child.close();
    this.chunks.complete();
  }

  ngOnDestroy(): void { this.close(); }
}

export function chunks(value: unknown, channel?: ChatService): boolean {
  if (channel) return channel.addChunk(value);
  if (typeof window === 'undefined' || implicit.size !== 1) return false;
  const [sole] = implicit;
  return sole.addChunk(value);
}
