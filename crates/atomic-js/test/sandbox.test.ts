/**
 * Sandboxed execution of agent-written code, and shuffle key types (C11).
 *
 * Prerequisites: build the native module first - see transforms.test.ts.
 */
import { describe, it, expect, beforeAll } from "vitest";

// eslint-disable-next-line @typescript-eslint/no-explicit-any
let native: any;

beforeAll(() => {
  try {
    native = require("..");
  } catch {
    console.warn("atomic-js native module not built - skipping sandbox tests.");
  }
});

async function run(language: string, op: string, source: string, rows: unknown[], limits?: object) {
  const text = await native.sandboxTransform(
    language,
    op,
    source,
    JSON.stringify(rows),
    limits ? JSON.stringify(limits) : undefined
  );
  return JSON.parse(text);
}

describe("sandboxTransform", () => {
  it("maps JavaScript rows", async () => {
    if (!native) return;
    const out = await run("js", "map", "x => x * 2", [1, 2, 3]);
    expect(out).toMatchObject({ ok: true, rows: [2, 4, 6], rowsIn: 3, rowsOut: 3 });
  });

  it("maps Python rows", async () => {
    if (!native) return;
    const out = await run("python", "map", "lambda x: x * 2", [1, 2, 3]);
    expect(out).toMatchObject({ ok: true, rows: [2, 4, 6] });
  });

  it("does not block the event loop", async () => {
    if (!native) return;
    let ticks = 0;
    const timer = setInterval(() => ticks++, 10);
    await run("js", "map", "x => { while (true) {} }", [1], { timeoutMs: 400 });
    clearInterval(timer);
    expect(ticks).toBeGreaterThan(5);
  });

  it("kills runaway code and serves the next job", async () => {
    if (!native) return;
    const out = await run("js", "map", "x => { while (true) {} }", [1], { timeoutMs: 300 });
    expect(out.ok).toBe(false);
    expect(out.error.kind).toBe("timeout");
    const next = await run("js", "map", "x => x + 1", [1]);
    expect(next.rows).toEqual([2]);
  });

  it("reports a located runtime error with the failing row", async () => {
    if (!native) return;
    const src = "x => {\n  if (x === 2) throw new Error('boom');\n  return x;\n}";
    const out = await run("js", "map", src, [1, 2, 3]);
    expect(out.error).toMatchObject({ kind: "runtime", line: 2, rowIndex: 1 });
    expect(out.error.column).toBeGreaterThan(0);
  });

  it("rejects a filter that returns a string", async () => {
    if (!native) return;
    const out = await run("js", "filter", "x => 'yes'", [1]);
    expect(out.error.kind).toBe("wrong_return_type");
  });

  it("has no host access from JavaScript", async () => {
    if (!native) return;
    const out = await run(
      "js",
      "map",
      "x => [typeof require, typeof process, typeof Deno, typeof fetch]",
      [0]
    );
    expect(out.rows).toEqual([["undefined", "undefined", "undefined", "undefined"]]);
  });

  it("does not keep globals between jobs", async () => {
    if (!native) return;
    await run("js", "map", "x => { globalThis.leak = 1; return x; }", [0]);
    const out = await run("js", "map", "x => typeof globalThis.leak", [0]);
    expect(out.rows).toEqual(["undefined"]);
  });

  it("rejects Python imports outside the allowlist", async () => {
    if (!native) return;
    const out = await run("python", "map", "import os\nfn = lambda x: 1", [1]);
    expect(out.error.kind).toBe("rejected");
  });

  it("dry-runs a sample and validates source", async () => {
    if (!native) return;
    const rows = JSON.stringify(Array.from({ length: 300 }, (_, i) => i));
    const dry = JSON.parse(await native.sandboxDryRun("js", "map", "x => x", rows, 10));
    expect(dry.rowsIn).toBe(10);
    const bad = JSON.parse(await native.sandboxValidate("js", "x => ("));
    expect(bad.error.kind).toBe("syntax");
    expect(JSON.parse(await native.sandboxValidate("js", "x => x")).ok).toBe(true);
  });
});

describe("C11: shuffle key types", () => {
  it("keeps 1 and '1' as different keys", () => {
    if (!native) return;
    const ctx = new native.Context(2);
    const grouped = ctx
      .parallelize([[1, "a"], ["1", "b"], [1, "c"]])
      .groupByKey()
      .collect();
    const byKey = new Map(grouped.map(([k, v]: [unknown, unknown[]]) => [JSON.stringify(k), v]));
    expect(byKey.get("1")).toEqual(["a", "c"]);
    expect(byKey.get('"1"')).toEqual(["b"]);
  });

  it("reduces 1 and '1' separately", () => {
    if (!native) return;
    const ctx = new native.Context(2);
    const reduced = ctx
      .parallelize([[1, 1], ["1", 10], [1, 2]])
      .reduceByKey((a: number, b: number) => a + b)
      .collect();
    expect(reduced.length).toBe(2);
  });

  it("rejects array keys with a clear error", () => {
    if (!native) return;
    const ctx = new native.Context(2);
    expect(() => ctx.parallelize([[[1, 2], 1]]).reduceByKey((a: number, b: number) => a + b).collect())
      .toThrow(/unsupported key type array/i);
  });

  it("refuses to merge 1 and '1' in countByKey", () => {
    if (!native) return;
    const ctx = new native.Context(2);
    expect(() => ctx.parallelize([[1, 1], ["1", 1]]).countByKey()).toThrow(/different types/i);
  });

  it("binds groupByKeyN and sortByKeyRange", () => {
    if (!native) return;
    const ctx = new native.Context(2);
    expect(ctx.parallelize([[1, "a"], [2, "b"]]).groupByKeyN(5).numPartitions).toBe(5);
    const sorted = ctx.parallelize([[3, "c"], [1, "a"], [2, "b"]]).sortByKeyRange(2);
    expect(sorted.collect()).toEqual([[1, "a"], [2, "b"], [3, "c"]]);
    expect(sorted.numPartitions).toBe(2);
  });
});
