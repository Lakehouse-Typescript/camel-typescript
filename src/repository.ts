import type { Awaitable } from './exchange.js';
import { checkNumber } from './uri.js';

export interface IdempotentRepository {
  /** Atomically reserve a new key. Return false when already reserved or committed. */
  add(key: string): Awaitable<boolean>;
  confirm(key: string): Awaitable<void>;
  remove(key: string): Awaitable<void>;
}

/** Only confirmed keys take part in capacity eviction. */
export class MemoryIdempotentRepository implements IdempotentRepository {
  private readonly pending = new Set<string>();
  private readonly committed = new Set<string>();
  constructor(readonly capacity = 1000) {
    checkNumber('capacity', capacity, 1);
  }
  get size(): number {
    return this.pending.size + this.committed.size;
  }
  has(key: string): boolean {
    return this.pending.has(key) || this.committed.has(key);
  }
  add(key: string): boolean {
    if (this.has(key)) return false;
    this.pending.add(key);
    return true;
  }
  confirm(key: string): void {
    if (!this.pending.delete(key)) return;
    this.committed.add(key);
    if (this.committed.size > this.capacity) this.committed.delete(this.committed.values().next().value!);
  }
  remove(key: string): void {
    this.pending.delete(key);
    this.committed.delete(key);
  }
  clear(): void {
    this.committed.clear();
    this.pending.clear();
  }
}
