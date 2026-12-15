import { Injectable } from '@angular/core';
import { Subject } from 'rxjs';

const sharedChunks = new Subject<any>();

@Injectable({
  providedIn: 'root'
})
export class ChatService {
  // Shared subject so `chunks()` helper and injected service point to the same stream
  public chunks = sharedChunks;

  public addChunk(chunk: any) {
    this.chunks.next(chunk);
  }
}

// Pojedynczy współdzielony Subject do wysyłania chunków z zewnątrz
export function chunks(val: any) {
  sharedChunks.next(val);
}
