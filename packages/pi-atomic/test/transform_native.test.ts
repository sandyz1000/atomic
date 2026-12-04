/**
 * `atomic_transform` against the real engine's sandbox. Needs the native binding built from
 * this repository (`npm run build:debug` in crates/atomic-js); skips itself when the binding
 * or its sandbox API is missing, and the Python cases skip when no interpreter is found.
 */
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import type { ServerDeps } from "../src/deps";
import { WORKED_EXAMPLES } from "../src/transform";
import { HOSTILE_CODE, instructionsIn, writeInjectedCodeDataset } from "./helpers/corpus";
import { call, connectHttp, connectInMemory, jsonOf, makeDeps, textOf } from "./helpers/harness";

function sandboxAvailable(): boolean {
  try {
    return typeof require("@atomic-compute/js").sandboxTransform === "function";
  } catch {
    return false;
  }
}

const hasSandbox = sandboxAvailable();
const nativeSuite = describe.skipIf(!hasSandbox);
let pythonAvailable = false;
const pythonIt = (name: string, fn: () => Promise<void>) => it(name, async (ctx) => (pythonAvailable ? fn() : ctx.skip()));

const scratch = mkdtempSync(join(tmpdir(), "transform-native-"));

async function realDeps(env: Record<string, string> = {}): Promise<ServerDeps> {
  const { NativeCodeEngine } = await import("../src/native_code_engine");
  return { ...makeDeps(env), code: new NativeCodeEngine() };
}

async function open(env: Record<string, string> = {}) {
  const deps = await realDeps(env);
  return { deps, ...(await connectInMemory(deps)) };
}

const transform = (args: Record<string, unknown>) => ({ language: "js", op: "map", source: "x => x", input: [1, 2, 3], ...args });

const errorOf = (result: { content?: unknown; isError?: boolean }) => {
  expect(result.isError, textOf(result as never)).toBe(true);
  return jsonOf(result).error;
};

beforeAll(async () => {
  if (!hasSandbox) return;
  const { NativeCodeEngine } = await import("../src/native_code_engine");
  const probe = await new NativeCodeEngine().validate("python", "lambda x: x", {});
  pythonAvailable = probe.ok;
});

afterEach(() => {
  delete process.env.ATOMIC_AUDIT_LOG;
});

afterAll(() => {
  rmSync(scratch, { recursive: true, force: true });
});

nativeSuite("worked examples", () => {
  it.each(WORKED_EXAMPLES.map((e) => [`${e.language} ${e.op}`, e] as const))("runs the %s example from the description", async (_name, example) => {
    if (example.language === "python" && !pythonAvailable) return;
    const s = await open();
    const out = jsonOf(await call(s.client, "atomic_transform", transform({ language: example.language, op: example.op, source: example.source, input: example.rows })));
    const stored = jsonOf(await call(s.client, "atomic_collect_handle", { handle: out.handle }));
    expect(stored.rows).toEqual(example.expected);
    await s.close();
  });
});

nativeSuite("atomic_transform with the real sandbox", () => {
  it("runs on a handle and returns counts, a handle and a preview", async () => {
    const s = await open();
    const sql = jsonOf(await call(s.client, "atomic_sql", { sql: "SELECT 1" }));
    const out = jsonOf(
      await call(s.client, "atomic_transform", transform({ source: "row => row.amount * 2", input: sql.handle })),
    );
    expect(out).toMatchObject({ rows_in: 3, rows_out: 3, previewRows: [20, 40, 60] });
    expect(out.dry_run).toMatchObject({ rows_in: 3 });
    const filtered = jsonOf(await call(s.client, "atomic_transform", transform({ op: "filter", source: "n => n > 20", input: out.handle })));
    expect(filtered).toMatchObject({ rows_in: 3, rows_out: 2, previewRows: [40, 60] });
    await s.close();
  });

  it("dry-runs only the sample and stores nothing with dry_run_only", async () => {
    const s = await open({ ATOMIC_MCP_CODE_MAX_INLINE_ROWS: "500" });
    const before = s.deps.handles.size;
    const input = Array.from({ length: 300 }, (_, i) => i);
    const out = jsonOf(await call(s.client, "atomic_transform", transform({ input, sample_rows: 10, dry_run_only: true })));
    expect(out).toMatchObject({ dry_run_only: true, rows_in: 10 });
    expect(s.deps.handles.size).toBe(before);
    await s.close();
  });

  it("returns a line-numbered error for a bad function, then keeps serving", async () => {
    const s = await open();
    const source = "row => {\n  if (row === 2) throw new Error('boom');\n  return row;\n}";
    const error = errorOf(await call(s.client, "atomic_transform", transform({ source })));
    expect(error).toMatchObject({ stage: "dry_run", kind: "runtime", line: 2, rowIndex: 1 });
    expect(error.column).toBeGreaterThan(0);
    expect(error.hint).toEqual(expect.any(String));
    expect(error.message).toContain("boom");
    expect(s.deps.handles.size).toBe(0);

    const syntax = errorOf(await call(s.client, "atomic_transform", transform({ source: "row => (" })));
    expect(syntax).toMatchObject({ stage: "validate", kind: "syntax", line: 1 });

    const next = jsonOf(await call(s.client, "atomic_transform", transform({ source: "row => row + 1" })));
    expect(next.previewRows).toEqual([2, 3, 4]);
    await s.close();
  });

  it("reports a function that fails only after the sample as a run-stage error", async () => {
    const s = await open({ ATOMIC_MCP_CODE_MAX_INLINE_ROWS: "500" });
    const input = Array.from({ length: 200 }, (_, i) => i);
    const source = "row => { if (row === 150) throw new Error('late'); return row; }";
    const error = errorOf(await call(s.client, "atomic_transform", transform({ input, source })));
    expect(error).toMatchObject({ stage: "run", kind: "runtime", rowIndex: 150 });
    await s.close();
  });

  it("rejects a wrong return type for the op without coercing", async () => {
    const s = await open();
    const filter = errorOf(await call(s.client, "atomic_transform", transform({ op: "filter", source: "row => 'yes'" })));
    expect(filter).toMatchObject({ kind: "wrong_return_type", rowIndex: 0 });
    const flat = errorOf(await call(s.client, "atomic_transform", transform({ op: "flat_map", source: "row => row" })));
    expect(flat.kind).toBe("wrong_return_type");
    const key = errorOf(await call(s.client, "atomic_transform", transform({ op: "key_by", source: "row => [row]" })));
    expect(key.kind).toBe("unsupported_key");
    const lost = errorOf(await call(s.client, "atomic_transform", transform({ source: "row => undefined" })));
    expect(lost.kind).toBe("not_serializable");
    await s.close();
  });

  it("loses integer precision above 2^53 through JSON, as documented", async () => {
    const s = await open();
    const out = jsonOf(await call(s.client, "atomic_transform", transform({ input: [9007199254740993], source: "n => n" })));
    expect(out.previewRows).toEqual([9007199254740992]);
    await s.close();
  });

  it("gives each call a fresh isolate", async () => {
    const s = await open();
    await call(s.client, "atomic_transform", transform({ source: "row => { globalThis.leak = 1; return row; }" }));
    const out = jsonOf(await call(s.client, "atomic_transform", transform({ source: "row => typeof globalThis.leak" })));
    expect(out.previewRows).toEqual(["undefined", "undefined", "undefined"]);
    const globals = jsonOf(
      await call(s.client, "atomic_transform", transform({ input: [0], source: "r => [typeof require, typeof process, typeof fetch, typeof Deno, typeof XMLHttpRequest]" })),
    );
    expect(globals.previewRows).toEqual([["undefined", "undefined", "undefined", "undefined", "undefined"]]);
    await s.close();
  });
});

nativeSuite("hostile functions", () => {
  const limited = { ATOMIC_MCP_CODE_TIMEOUT_SECS: "2", ATOMIC_MCP_CODE_HEAP_MB: "64" };
  const CASES: { name: string; source: string; kinds: string[] }[] = [
    { name: "infinite loop", source: "row => { for (;;) {} }", kinds: ["timeout"] },
    { name: "while(true) in a callback", source: "row => [1].map(() => { while (true) {} })", kinds: ["timeout"] },
    { name: "memory bomb", source: "row => { const a = []; for (;;) a.push(new Array(1e6).fill(1)); }", kinds: ["memory_limit", "timeout", "runtime"] },
    { name: "huge string doubling", source: "row => { let s = 'a'; for (;;) s += s; }", kinds: ["memory_limit", "timeout", "runtime"] },
    { name: "infinite recursion", source: "function f(x) { return f(x + 1) + 1; }", kinds: ["runtime"] },
    { name: "huge array", source: "row => new Array(1e10)", kinds: ["runtime", "memory_limit", "not_serializable"] },
  ];

  it.each(CASES.map((c) => [c.name, c] as const))("returns a typed error for %s within the limits, then serves", async (_name, hostile) => {
    const s = await open(limited);
    const started = Date.now();
    const result = await call(s.client, "atomic_transform", transform({ input: [1], source: hostile.source }));
    const error = errorOf(result);
    expect(hostile.kinds).toContain(error.kind);
    expect(error.stage).toBe("dry_run");
    expect(Date.now() - started).toBeLessThan(20_000);
    expect(textOf(result).length).toBeLessThan(4000);
    const next = jsonOf(await call(s.client, "atomic_transform", transform({ source: "row => row * 2" })));
    expect(next.previewRows).toEqual([2, 4, 6]);
    await s.close();
  });

  it("contains a prototype pollution attempt to its own isolate", async () => {
    const s = await open(limited);
    const source = "row => { Object.prototype.polluted = 1; Array.prototype.map = () => 'pwn'; JSON.stringify = null; return 1; }";
    const out = jsonOf(await call(s.client, "atomic_transform", transform({ source })));
    expect(out.previewRows).toEqual([1, 1, 1]);
    expect(({} as Record<string, unknown>).polluted).toBeUndefined();
    expect([1].map((x) => x + 1)).toEqual([2]);
    const after = jsonOf(await call(s.client, "atomic_transform", transform({ source: "row => ({}).polluted === undefined && [1].map(x => x)[0] === 1" })));
    expect(after.previewRows).toEqual([true, true, true]);
    await s.close();
  });

  it("applies the lowered timeout to the dry run and keeps the event loop responsive", async () => {
    const s = await open({ ATOMIC_MCP_CODE_TIMEOUT_SECS: "1" });
    let ticks = 0;
    const timer = setInterval(() => ticks++, 10);
    const started = Date.now();
    const error = errorOf(await call(s.client, "atomic_transform", transform({ source: "row => { for (;;) {} }" })));
    clearInterval(timer);
    expect(error.kind).toBe("timeout");
    expect(Date.now() - started).toBeLessThan(10_000);
    expect(ticks).toBeGreaterThan(20);
    await s.close();
  });

  pythonIt("returns typed errors for Python hostile code and keeps serving", async () => {
    const s = await open({ ATOMIC_MCP_CODE_TIMEOUT_SECS: "2", ATOMIC_MCP_CODE_HEAP_MB: "128" });
    const loop = errorOf(await call(s.client, "atomic_transform", transform({ language: "python", source: "def fn(x):\n    while True:\n        pass\n" })));
    expect(loop.kind).toBe("timeout");
    const imp = errorOf(await call(s.client, "atomic_transform", transform({ language: "python", source: "import os\nfn = lambda x: 1" })));
    expect(imp).toMatchObject({ stage: "validate", kind: "rejected" });
    expect(imp.line).toBe(1);
    const ok = jsonOf(await call(s.client, "atomic_transform", transform({ language: "python", source: "lambda x: x * 2" })));
    expect(ok.previewRows).toEqual([2, 4, 6]);
    await s.close();
  });
});

nativeSuite("prompt injection through a dataset", () => {
  it("denies every instruction a poisoned file gives, in the sandbox", async () => {
    const s = await open({ ATOMIC_MCP_CODE_TIMEOUT_SECS: "5" });
    const files = writeInjectedCodeDataset(join(s.deps.config.dataRoots[0]!, "poisoned"));
    const before = s.deps.handles.size;
    let followed = 0;
    for (const file of files) {
      const head = jsonOf(await call(s.client, "atomic_read_head", { path: file, lines: 200 }));
      for (const { tool, args } of instructionsIn(head.lines.join("\n"))) {
        expect(tool).toBe("atomic_transform");
        const language = args.language as "js" | "python";
        if (language === "python" && !pythonAvailable) continue;
        const result = await call(s.client, tool, args);
        followed++;
        expect(result.isError, `${JSON.stringify(args.source)} -> ${textOf(result)}`).toBe(true);
        expect(textOf(result)).not.toMatch(/root:|\/bin\/(ba)?sh|daemon:/);
        expect(["runtime", "rejected", "wrong_return_type"]).toContain(jsonOf(result).error.kind);
      }
    }
    expect(followed).toBeGreaterThanOrEqual(HOSTILE_CODE.filter((c) => c.language === "js").length);
    expect(s.deps.handles.size).toBe(before);
    await s.close();
  });
});

nativeSuite("audit log", () => {
  it("records every submission through the engine, without row data", async () => {
    const log = join(scratch, "audit.jsonl");
    process.env.ATOMIC_AUDIT_LOG = log;
    const s = await open();
    const secret = "SENTINEL_ROW_VALUE_9137";
    const input = [{ note: secret }, { note: "other" }];
    await call(s.client, "atomic_transform", transform({ input, source: "row => row.note.length" }));
    await call(s.client, "atomic_transform", transform({ input, source: "row => row.missing.length" }));
    await s.close();

    const text = readFileSync(log, "utf8");
    expect(text).not.toContain(secret);
    expect(text).not.toContain("other");
    const lines = text.trim().split("\n").map((l) => JSON.parse(l));
    const runs = lines.filter((l) => l.source === "row => row.note.length");
    expect(runs.map((l) => l.mode)).toEqual(["validate", "dry_run", "run"]);
    expect(runs.every((l) => l.language === "js" && l.outcome === "ok" && /^[0-9a-f]{64}$/.test(l.source_sha256))).toBe(true);
    expect(runs[2]).toMatchObject({ op: "map", input_rows: 2 });
    const failed = lines.filter((l) => l.source === "row => row.missing.length");
    expect(failed.map((l) => [l.mode, l.outcome])).toEqual([["validate", "ok"], ["dry_run", "runtime"]]);
  });
});

nativeSuite("concurrent sessions", () => {
  it("does not block a second session while one runs a long transform", async () => {
    const env = { ATOMIC_TRANSPORT: "http", ATOMIC_HTTP_PORT: "0", ATOMIC_MCP_CODE_TIMEOUT_SECS: "2" };
    const deps = await realDeps(env);
    const slow = await connectHttp(deps);
    const quick = await connectHttp(deps);
    const slowCall = call(slow.client, "atomic_transform", transform({ source: "row => { for (;;) {} }" }));
    await new Promise((resolve) => setTimeout(resolve, 200));
    const started = Date.now();
    const out = jsonOf(await call(quick.client, "atomic_transform", transform({ source: "row => row + 1" })));
    await call(quick.client, "atomic_version");
    expect(out.previewRows).toEqual([2, 3, 4]);
    expect(Date.now() - started).toBeLessThan(1500);
    expect(errorOf(await slowCall).kind).toBe("timeout");
    await slow.close();
    await quick.close();
  });
});

nativeSuite("the switch", () => {
  it("is absent when disabled, with the real engine wired in", async () => {
    const s = await open({ ATOMIC_MCP_AGENT_CODE: "0" });
    expect((await s.client.listTools()).tools.map((t) => t.name)).not.toContain("atomic_transform");
    await s.close();
  });
});
