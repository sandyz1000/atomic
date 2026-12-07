import { randomUUID } from "node:crypto";

export interface HandleStoreOptions {
  /** A handle that goes unused this long is dropped. Reading a handle renews it. */
  ttlMs: number;
  /** Budget over all stored rows, measured as serialized JSON bytes. */
  maxBytes: number;
  /** Injected clock, for tests. */
  now?: () => number;
}

interface Entry {
  rows: unknown[];
  bytes: number;
  expiresAt: number;
}

/**
 * Row handles held server-side so results never cross the model's context twice.
 * Entries expire after an idle TTL, and the least recently used are evicted once the
 * byte budget is exceeded; a result larger than the whole budget is not stored.
 */
export class HandleStore {
  private readonly entries = new Map<string, Entry>();
  private totalBytes = 0;
  private readonly now: () => number;

  constructor(private readonly options: HandleStoreOptions) {
    this.now = options.now ?? Date.now;
  }

  /** Store rows and return their handle, or `undefined` when they exceed the whole budget. */
  store(rows: unknown[]): string | undefined {
    this.expire();
    const bytes = Buffer.byteLength(JSON.stringify(rows));
    if (bytes > this.options.maxBytes) return undefined;

    const handle = randomUUID();
    this.entries.set(handle, { rows, bytes, expiresAt: this.now() + this.options.ttlMs });
    this.totalBytes += bytes;
    for (const [oldest, entry] of this.entries) {
      if (this.totalBytes <= this.options.maxBytes) break;
      if (oldest === handle) continue;
      this.remove(oldest, entry);
    }
    return handle;
  }

  get(handle: string): unknown[] | undefined {
    this.expire();
    const entry = this.entries.get(handle);
    if (entry === undefined) return undefined;
    // Re-insert so Map iteration order stays least-recently-used first.
    this.entries.delete(handle);
    entry.expiresAt = this.now() + this.options.ttlMs;
    this.entries.set(handle, entry);
    return entry.rows;
  }

  get size(): number {
    this.expire();
    return this.entries.size;
  }

  get bytes(): number {
    this.expire();
    return this.totalBytes;
  }

  private expire(): void {
    const now = this.now();
    for (const [handle, entry] of this.entries) {
      if (entry.expiresAt <= now) this.remove(handle, entry);
    }
  }

  private remove(handle: string, entry: Entry): void {
    this.entries.delete(handle);
    this.totalBytes -= entry.bytes;
  }
}
