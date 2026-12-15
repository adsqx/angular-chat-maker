/**
 * Message-oriented single-producer/single-consumer ring buffer.
 * Layout:
 * - Int32[0] = write index (byte offset into data region)
 * - Int32[1] = read index  (byte offset into data region)
 * - data region starts at byte offset 8
 *
 * Each message is stored as:
 * [uint32 length][payload bytes]
 */

const HEADER_BYTES = 8;
const LEN_BYTES = 4;

function hasWaitAsync(): boolean {
  return typeof (Atomics as any).waitAsync === 'function';
}

function readU32(data: Uint8Array, offset: number): number {
  const dv = new DataView(data.buffer, data.byteOffset, data.byteLength);
  return dv.getUint32(offset, true);
}

function writeU32(data: Uint8Array, offset: number, value: number) {
  const dv = new DataView(data.buffer, data.byteOffset, data.byteLength);
  dv.setUint32(offset, value, true);
}

export class SharedMessageRingBufferWriter {
  private counters: Int32Array;
  private data: Uint8Array;
  private capacity: number;
  private WRITE_INDEX = 0;
  private READ_INDEX = 1;

  constructor(sab: SharedArrayBuffer) {
    this.counters = new Int32Array(sab, 0, 2);
    this.data = new Uint8Array(sab, HEADER_BYTES);
    this.capacity = this.data.length;
  }

  private freeSpace(writePos: number, readPos: number) {
    if (writePos >= readPos) {
      return this.capacity - (writePos - readPos) - 1;
    }
    return (readPos - writePos) - 1;
  }

  async writeAsync(payload: Uint8Array, signal?: AbortSignal): Promise<void> {
    const total = LEN_BYTES + payload.length;
    if (total >= this.capacity) {
      throw new Error(`Ring buffer message too large (${payload.length} bytes) for capacity ${this.capacity}`);
    }

    while (true) {
      signal?.throwIfAborted();
      const writePos = Atomics.load(this.counters, this.WRITE_INDEX);
      const readPos = Atomics.load(this.counters, this.READ_INDEX);
      if (this.freeSpace(writePos, readPos) >= total) {
        this.writeAt(writePos, payload);
        const newWrite = (writePos + total) % this.capacity;
        Atomics.store(this.counters, this.WRITE_INDEX, newWrite);
        Atomics.notify(this.counters, this.WRITE_INDEX, 1);
        return;
      }

      if (hasWaitAsync()) {
        const wr = (Atomics as any).waitAsync(this.counters, this.READ_INDEX, readPos);
        if (wr.async) await wr.value;
      } else {
        await new Promise(r => setTimeout(r, 0));
      }
    }
  }

  private writeAt(writePos: number, payload: Uint8Array) {
    const total = LEN_BYTES + payload.length;
    if (writePos + total <= this.capacity) {
      writeU32(this.data, writePos, payload.length);
      this.data.set(payload, writePos + LEN_BYTES);
      return;
    }

    // Wrap-around case: write length and payload in two parts
    const firstPart = this.capacity - writePos;
    const tmp = new Uint8Array(total);
    writeU32(tmp, 0, payload.length);
    tmp.set(payload, LEN_BYTES);

    this.data.set(tmp.subarray(0, firstPart), writePos);
    this.data.set(tmp.subarray(firstPart), 0);
  }

  reset() {
    Atomics.store(this.counters, this.WRITE_INDEX, 0);
    Atomics.store(this.counters, this.READ_INDEX, 0);
  }
}

export class SharedMessageRingBufferReader {
  private counters: Int32Array;
  private data: Uint8Array;
  private capacity: number;
  private WRITE_INDEX = 0;
  private READ_INDEX = 1;

  constructor(sab: SharedArrayBuffer) {
    this.counters = new Int32Array(sab, 0, 2);
    this.data = new Uint8Array(sab, HEADER_BYTES);
    this.capacity = this.data.length;
  }

  async readAsync(signal?: AbortSignal): Promise<Uint8Array> {
    while (true) {
      signal?.throwIfAborted();
      const writePos = Atomics.load(this.counters, this.WRITE_INDEX);
      const readPos = Atomics.load(this.counters, this.READ_INDEX);

      if (writePos === readPos) {
        if (hasWaitAsync()) {
          const wr = (Atomics as any).waitAsync(this.counters, this.WRITE_INDEX, writePos);
          if (wr.async) await wr.value;
        } else {
          await new Promise(r => setTimeout(r, 0));
        }
        continue;
      }

      const len = this.readLengthAt(readPos);
      const total = LEN_BYTES + len;
      const payload = this.readPayloadAt(readPos, len);
      const newRead = (readPos + total) % this.capacity;

      Atomics.store(this.counters, this.READ_INDEX, newRead);
      Atomics.notify(this.counters, this.READ_INDEX, 1);
      return payload;
    }
  }

  private readLengthAt(readPos: number): number {
    if (readPos + LEN_BYTES <= this.capacity) {
      return readU32(this.data, readPos);
    }
    // length wraps
    const firstPart = this.capacity - readPos;
    const tmp = new Uint8Array(LEN_BYTES);
    tmp.set(this.data.subarray(readPos));
    tmp.set(this.data.subarray(0, LEN_BYTES - firstPart), firstPart);
    return readU32(tmp, 0);
  }

  private readPayloadAt(readPos: number, len: number): Uint8Array {
    const start = (readPos + LEN_BYTES) % this.capacity;
    if (start + len <= this.capacity) {
      // The producer may reuse this range immediately after the read index advances.
      return this.data.slice(start, start + len);
    }
    const firstPart = this.capacity - start;
    const out = new Uint8Array(len);
    out.set(this.data.subarray(start));
    out.set(this.data.subarray(0, len - firstPart), firstPart);
    return out;
  }

  reset() {
    Atomics.store(this.counters, this.WRITE_INDEX, 0);
    Atomics.store(this.counters, this.READ_INDEX, 0);
  }
}
