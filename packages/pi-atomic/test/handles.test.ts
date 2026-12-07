import { describe, expect, it } from "vitest";
import { HandleStore } from "../src/handles";

function rowsOfSize(bytes: number): unknown[] {
  return [{ pad: "x".repeat(bytes) }];
}

function clock() {
  let now = 0;
  return { now: () => now, advance: (ms: number) => (now += ms) };
}

describe("HandleStore", () => {
  it("returns stored rows", () => {
    const store = new HandleStore({ ttlMs: 1000, maxBytes: 10_000 });
    const handle = store.store([{ a: 1 }]);
    expect(handle).toBeDefined();
    expect(store.get(handle!)).toEqual([{ a: 1 }]);
  });

  it("expires idle handles after the ttl", () => {
    const time = clock();
    const store = new HandleStore({ ttlMs: 1000, maxBytes: 10_000, now: time.now });
    const handle = store.store([{ a: 1 }])!;
    time.advance(1001);
    expect(store.get(handle)).toBeUndefined();
    expect(store.size).toBe(0);
    expect(store.bytes).toBe(0);
  });

  it("renews the ttl on read", () => {
    const time = clock();
    const store = new HandleStore({ ttlMs: 1000, maxBytes: 10_000, now: time.now });
    const handle = store.store([{ a: 1 }])!;
    time.advance(800);
    expect(store.get(handle)).toBeDefined();
    time.advance(800);
    expect(store.get(handle)).toBeDefined();
  });

  it("evicts least recently used past the byte budget", () => {
    const store = new HandleStore({ ttlMs: 60_000, maxBytes: 1000 });
    const first = store.store(rowsOfSize(400))!;
    const second = store.store(rowsOfSize(400))!;
    store.get(first);
    const third = store.store(rowsOfSize(400))!;
    expect(store.get(second)).toBeUndefined();
    expect(store.get(first)).toBeDefined();
    expect(store.get(third)).toBeDefined();
    expect(store.bytes).toBeLessThanOrEqual(1000);
  });

  it("refuses a result larger than the whole budget", () => {
    const store = new HandleStore({ ttlMs: 60_000, maxBytes: 100 });
    expect(store.store(rowsOfSize(500))).toBeUndefined();
    expect(store.size).toBe(0);
  });

  it("never evicts the entry just stored", () => {
    const store = new HandleStore({ ttlMs: 60_000, maxBytes: 500 });
    store.store(rowsOfSize(300));
    const newest = store.store(rowsOfSize(300))!;
    expect(store.get(newest)).toBeDefined();
    expect(store.size).toBe(1);
  });
});
