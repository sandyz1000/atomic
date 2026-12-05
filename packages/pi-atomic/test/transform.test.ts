/**
 * `atomic_transform` against the mock engine: the schema contract, the validate / dry-run /
 * run flow, the error shape, and the switch that removes the tool. The real sandbox is
 * exercised in `transform_native.test.ts`.
 */
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { ConfigError, loadConfig } from "../src/config";
import { transformDescription, WORKED_EXAMPLES } from "../src/transform";
import { call, connectHttp, connectInMemory, jsonOf, makeDeps, textOf } from "./helpers/harness";

const ROWS = [
  { id: 1, region: "east", amount: 10 },
  { id: 2, region: "west", amount: 20 },
  { id: 3, region: "east", amount: 30 },
];

const NON_LOOPBACK = {
  ATOMIC_TRANSPORT: "http",
  ATOMIC_HTTP_HOST: "0.0.0.0",
  ATOMIC_MCP_AUTH_TOKEN: "t".repeat(24),
  ATOMIC_MCP_ALLOWED_HOSTS: "mcp.example.com",
};

async function session(env: Record<string, string> = {}) {
  const deps = makeDeps(env);
  const connected = await connectInMemory(deps);
  return { deps, ...connected };
}

const transform = (args: Record<string, unknown>): Record<string, unknown> => ({
  language: "js",
  op: "map",
  source: "row => row",
  input: ROWS,
  ...args,
});

describe("atomic_transform input schema", () => {
  it("accepts inline rows and a handle", async () => {
    const s = await session();
    const inline = await call(s.client, "atomic_transform", transform({}));
    expect(inline.isError, textOf(inline)).toBeFalsy();
    const sql = jsonOf(await call(s.client, "atomic_sql", { sql: "SELECT 1" }));
    const byHandle = await call(s.client, "atomic_transform", transform({ input: sql.handle }));
    expect(byHandle.isError, textOf(byHandle)).toBeFalsy();
    expect(jsonOf(byHandle).rows_in).toBe(3);
    await s.close();
  });

  const bad: [string, Record<string, unknown>][] = [
    ["unknown language", { language: "ruby" }],
    ["unknown op", { op: "sum" }],
    ["empty source", { source: "" }],
    ["source over 64 KiB", { source: "x".repeat(64 * 1024 + 1) }],
    ["multi-byte source over 64 KiB bytes", { source: "é".repeat(40_000) }],
    ["non-string source", { source: 42 }],
    ["input of the wrong type", { input: 42 }],
    ["empty handle", { input: "" }],
    ["sample_rows zero", { sample_rows: 0 }],
    ["sample_rows over 1000", { sample_rows: 1001 }],
    ["fractional sample_rows", { sample_rows: 1.5 }],
    ["non-boolean dry_run_only", { dry_run_only: "yes" }],
    ["unknown key", { allow_network: true }],
  ];

  it.each(bad)("rejects %s", async (_name, patch) => {
    const s = await session();
    const outcome = await call(s.client, "atomic_transform", transform(patch)).then(
      (r) => ({ rejected: r.isError === true }),
      () => ({ rejected: true }),
    );
    expect(outcome.rejected).toBe(true);
    expect(s.deps.code.calls).toEqual([]);
    await s.close();
  });

  it("rejects a missing field", async () => {
    const s = await session();
    for (const field of ["language", "op", "source", "input"]) {
      const { [field]: _omitted, ...rest } = transform({});
      const result = await call(s.client, "atomic_transform", rest).then((r) => r.isError === true, () => true);
      expect(result, field).toBe(true);
    }
    await s.close();
  });

  it("accepts a source at exactly 64 KiB", async () => {
    const s = await session();
    const source = "row => row" + " ".repeat(64 * 1024 - "row => row".length);
    expect(Buffer.byteLength(source)).toBe(64 * 1024);
    expect((await call(s.client, "atomic_transform", transform({ source }))).isError).toBeFalsy();
    await s.close();
  });

  it("caps inline rows at the configured maximum", async () => {
    const s = await session({ ATOMIC_MCP_CODE_MAX_INLINE_ROWS: "2" });
    const outcome = await call(s.client, "atomic_transform", transform({ input: ROWS })).then(
      (r) => r.isError === true,
      () => true,
    );
    expect(outcome).toBe(true);
    expect((await call(s.client, "atomic_transform", transform({ input: ROWS.slice(0, 2) }))).isError).toBeFalsy();
    await s.close();
  });

  it("answers an unknown handle with a tool error and runs nothing", async () => {
    const s = await session();
    const result = await call(s.client, "atomic_transform", transform({ input: "no-such-handle" }));
    expect(result.isError).toBe(true);
    expect(textOf(result)).toMatch(/Unknown or expired handle/);
    expect(s.deps.code.calls).toEqual([]);
    await s.close();
  });
});

describe("atomic_transform flow", () => {
  it("validates, dry-runs a sample, then runs on every row", async () => {
    const s = await session();
    s.deps.code.functions.set("row => row.amount", (row) => row.amount);
    const out = jsonOf(await call(s.client, "atomic_transform", transform({ source: "row => row.amount" })));
    expect(s.deps.code.calls.map((c) => [c.stage, c.rows])).toEqual([
      ["validate", 0],
      ["dry_run", 3],
      ["run", 3],
    ]);
    expect(out).toMatchObject({ rows_in: 3, rows_out: 3, rowCount: 3, previewRows: [10, 20, 30] });
    expect(out.duration_ms).toEqual(expect.any(Number));
    expect(out.dry_run).toMatchObject({ sample_rows: 3, rows_in: 3 });
    const stored = jsonOf(await call(s.client, "atomic_collect_handle", { handle: out.handle }));
    expect(stored.rows).toEqual([10, 20, 30]);
    await s.close();
  });

  it("dry-runs only the first sample_rows rows, 100 by default", async () => {
    const s = await session({ ATOMIC_MCP_CODE_MAX_INLINE_ROWS: "500" });
    const rows = Array.from({ length: 250 }, (_, i) => ({ i }));
    await call(s.client, "atomic_transform", transform({ input: rows }));
    expect(s.deps.code.calls.find((c) => c.stage === "dry_run")?.rows).toBe(100);
    s.deps.code.calls.length = 0;
    await call(s.client, "atomic_transform", transform({ input: rows, sample_rows: 7 }));
    expect(s.deps.code.calls.map((c) => [c.stage, c.rows])).toEqual([["validate", 0], ["dry_run", 7], ["run", 250]]);
    await s.close();
  });

  it("stops after the dry run with dry_run_only and stores nothing", async () => {
    const s = await session();
    const before = s.deps.handles.size;
    const out = jsonOf(await call(s.client, "atomic_transform", transform({ dry_run_only: true })));
    expect(s.deps.code.calls.map((c) => c.stage)).toEqual(["validate", "dry_run"]);
    expect(out).toMatchObject({ dry_run_only: true, rows_in: 3, rows_out: 3 });
    expect(out.handle).toBeUndefined();
    expect(s.deps.handles.size).toBe(before);
    await s.close();
  });

  it("returns a bounded preview and a handle for large outputs", async () => {
    const s = await session({ ATOMIC_MCP_CODE_MAX_INLINE_ROWS: "500" });
    const rows = Array.from({ length: 200 }, (_, i) => ({ i }));
    const out = jsonOf(await call(s.client, "atomic_transform", transform({ input: rows })));
    expect(out.previewRows).toHaveLength(20);
    expect(out.rowCount).toBe(200);
    const page = jsonOf(await call(s.client, "atomic_collect_handle", { handle: out.handle, offset: 150, limit: 5 }));
    expect(page.rows).toEqual(rows.slice(150, 155));
    await s.close();
  });

  it("respects the handle byte budget", async () => {
    const s = await session({ ATOMIC_MCP_HANDLE_MAX_BYTES: "20" });
    const out = jsonOf(await call(s.client, "atomic_transform", transform({})));
    expect(out.handle).toBeNull();
    expect(out.previewRows).toHaveLength(3);
    expect(out.note).toMatch(/budget/);
    await s.close();
  });

  it("chains: an output handle feeds another transform and a task", async () => {
    const s = await session();
    s.deps.code.functions.set("row => row.amount > 15", (row) => row.amount > 15);
    const filtered = jsonOf(await call(s.client, "atomic_transform", transform({ op: "filter", source: "row => row.amount > 15" })));
    expect(filtered.rows_out).toBe(2);
    const again = jsonOf(await call(s.client, "atomic_transform", transform({ input: filtered.handle })));
    expect(again.rows_in).toBe(2);
    const counts = jsonOf(await call(s.client, "count_by", { rows: filtered.handle, column: "region" }));
    expect(counts).toEqual({ west: 1, east: 1 });
    await s.close();
  });

  it("passes the operator's lowered limits, and none otherwise", async () => {
    const plain = await session();
    await call(plain.client, "atomic_transform", transform({}));
    expect(plain.deps.code.calls.every((c) => Object.keys(c.limits).length === 0)).toBe(true);
    await plain.close();

    const lowered = await session({ ATOMIC_MCP_CODE_TIMEOUT_SECS: "5", ATOMIC_MCP_CODE_HEAP_MB: "64" });
    await call(lowered.client, "atomic_transform", transform({}));
    expect(lowered.deps.code.calls.every((c) => c.limits.timeoutMs === 5000 && c.limits.heapMb === 64)).toBe(true);
    await lowered.close();
  });

  it("never hands the source to this process for evaluation", async () => {
    const s = await session();
    const source = "row => { globalThis.__atomic_transform_pwned = true; return row; }";
    await call(s.client, "atomic_transform", transform({ source }));
    expect((globalThis as Record<string, unknown>).__atomic_transform_pwned).toBeUndefined();
    expect(s.deps.code.calls.every((c) => c.source === source)).toBe(true);
    for (const file of ["transform.ts", "native_code_engine.ts"]) {
      const text = readFileSync(join(__dirname, "..", "src", file), "utf8");
      expect(text, file).not.toMatch(/\beval\s*\(|new Function|node:vm|require\(["']vm["']\)|child_process/);
    }
    await s.close();
  });
});

describe("atomic_transform errors", () => {
  const failure = (result: { content?: unknown; isError?: boolean }) => {
    expect(result.isError).toBe(true);
    return jsonOf(result).error;
  };

  it("reports a syntax error from validation with line and column", async () => {
    const s = await session();
    s.deps.code.failures.set("row => (", { stage: "validate", error: { kind: "syntax", message: "Unexpected end of input", line: 1, column: 9 } });
    const error = failure(await call(s.client, "atomic_transform", transform({ source: "row => (" })));
    expect(error).toMatchObject({ stage: "validate", kind: "syntax", line: 1, column: 9, rowIndex: null });
    expect(error.hint).toEqual(expect.any(String));
    expect(s.deps.code.calls.map((c) => c.stage)).toEqual(["validate"]);
    await s.close();
  });

  it("reports a dry-run failure with the failing row index and stores nothing", async () => {
    const s = await session();
    s.deps.code.failures.set("bad", { stage: "dry_run", error: { kind: "runtime", message: "TypeError: x is undefined", line: 2, column: 5, rowIndex: 1 } });
    const before = s.deps.handles.size;
    const error = failure(await call(s.client, "atomic_transform", transform({ source: "bad" })));
    expect(error).toMatchObject({ stage: "dry_run", kind: "runtime", line: 2, column: 5, rowIndex: 1 });
    expect(error.hint).toMatch(/row/);
    expect(s.deps.code.calls.map((c) => c.stage)).toEqual(["validate", "dry_run"]);
    expect(s.deps.handles.size).toBe(before);
    await s.close();
  });

  it("reports a wrong return type for the op", async () => {
    const s = await session();
    s.deps.code.failures.set("row => 'yes'", {
      stage: "dry_run",
      error: { kind: "wrong_return_type", message: "`filter` function returned string, expected boolean", rowIndex: 0 },
    });
    const error = failure(await call(s.client, "atomic_transform", transform({ op: "filter", source: "row => 'yes'" })));
    expect(error).toMatchObject({ kind: "wrong_return_type", rowIndex: 0 });
    expect(error.hint).toMatch(/filter a boolean/);
    await s.close();
  });

  it("reports a failure that only shows on the full run", async () => {
    const s = await session();
    s.deps.code.failures.set("late", { stage: "run", error: { kind: "runtime", message: "boom", rowIndex: 2 } });
    const error = failure(await call(s.client, "atomic_transform", transform({ source: "late" })));
    expect(error).toMatchObject({ stage: "run", rowIndex: 2 });
    await s.close();
  });

  it("truncates a long engine message and adds no row data", async () => {
    const s = await session();
    s.deps.code.failures.set("noisy", { error: { kind: "runtime", message: "a".repeat(5000), rowIndex: 0 } });
    const result = await call(s.client, "atomic_transform", transform({ source: "noisy" }));
    expect(failure(result).message.length).toBeLessThan(1100);
    expect(textOf(result)).not.toContain('"region"');
    await s.close();
  });

  it("keeps serving after a failure and after the engine itself throws", async () => {
    const s = await session();
    s.deps.code.failures.set("bad", { error: { kind: "timeout", message: "timed out after 1000 ms" } });
    expect((await call(s.client, "atomic_transform", transform({ source: "bad" }))).isError).toBe(true);
    s.deps.code.validate = async () => {
      throw new Error("addon exploded");
    };
    const thrown = await call(s.client, "atomic_transform", transform({}));
    expect(thrown.isError).toBe(true);
    expect(textOf(thrown)).toMatch(/addon exploded/);
    expect((await call(s.client, "atomic_version")).isError).toBeFalsy();
    await s.close();
  });
});

describe("the agent-code switch", () => {
  const listed = async (env: Record<string, string>) => {
    const s = await session(env);
    const names = (await s.client.listTools()).tools.map((t) => t.name);
    await s.close();
    return names;
  };

  it("registers the tool by default for stdio and for loopback HTTP", async () => {
    expect(await listed({})).toContain("atomic_transform");
    expect(await listed({ ATOMIC_TRANSPORT: "http" })).toContain("atomic_transform");
  });

  it("omits the tool when ATOMIC_MCP_AGENT_CODE=0 and refuses a call", async () => {
    const s = await session({ ATOMIC_MCP_AGENT_CODE: "0" });
    expect((await s.client.listTools()).tools.map((t) => t.name)).not.toContain("atomic_transform");
    const outcome = await call(s.client, "atomic_transform", transform({})).then(
      (r) => r.isError === true,
      () => true,
    );
    expect(outcome).toBe(true);
    expect(s.deps.code.calls).toEqual([]);
    await s.close();
  });

  it("omits the tool on a non-loopback HTTP bind unless opted in", async () => {
    expect(await listed(NON_LOOPBACK)).not.toContain("atomic_transform");
    expect(await listed({ ...NON_LOOPBACK, ATOMIC_MCP_AGENT_CODE: "1" })).toContain("atomic_transform");
  });

  it("does not mention the tool in other descriptions when it is off", async () => {
    const s = await session({ ATOMIC_MCP_AGENT_CODE: "0" });
    const text = (await s.client.listTools()).tools.map((t) => t.description).join("\n");
    expect(text).not.toContain("atomic_transform");
    await s.close();
  });

  it("rejects a malformed switch value", () => {
    expect(() => loadConfig({ ATOMIC_MCP_AGENT_CODE: "maybe" })).toThrow(ConfigError);
  });
});

describe("code limits configuration", () => {
  it("defaults to the engine's limits", () => {
    expect(loadConfig({}).agentCode).toEqual({ enabled: true, timeoutSecs: undefined, heapMb: undefined, maxInlineRows: 1000, maxUdfs: 32 });
  });

  it("can lower the time and memory limits", () => {
    const { agentCode } = loadConfig({ ATOMIC_MCP_CODE_TIMEOUT_SECS: "5", ATOMIC_MCP_CODE_HEAP_MB: "64" });
    expect(agentCode).toMatchObject({ timeoutSecs: 5, heapMb: 64 });
  });

  it("refuses to raise them above the engine's caps", () => {
    expect(() => loadConfig({ ATOMIC_MCP_CODE_TIMEOUT_SECS: "61" })).toThrow(ConfigError);
    expect(() => loadConfig({ ATOMIC_MCP_CODE_HEAP_MB: "257" })).toThrow(ConfigError);
    expect(() => loadConfig({ ATOMIC_MCP_CODE_TIMEOUT_SECS: "0" })).toThrow(ConfigError);
    expect(() => loadConfig({ ATOMIC_MCP_CODE_HEAP_MB: "lots" })).toThrow(ConfigError);
  });

  it("treats an engine-side lower limit as the cap", () => {
    expect(() => loadConfig({ ATOMIC_CODE_TIMEOUT_SECS: "10", ATOMIC_MCP_CODE_TIMEOUT_SECS: "30" })).toThrow(ConfigError);
    expect(loadConfig({ ATOMIC_CODE_TIMEOUT_SECS: "10", ATOMIC_MCP_CODE_TIMEOUT_SECS: "10" }).agentCode.timeoutSecs).toBe(10);
    // An engine-side value above the default never lifts the cap.
    expect(() => loadConfig({ ATOMIC_CODE_HEAP_MB: "4096", ATOMIC_MCP_CODE_HEAP_MB: "512" })).toThrow(ConfigError);
  });
});

describe("tool description", () => {
  it("states the contract the agent needs", () => {
    const text = transformDescription(1000);
    for (const phrase of [
      "no globals",
      "pure and deterministic",
      "2^53",
      "64 KiB",
      "60 s",
      "256 MiB",
      "not a hard security boundary",
      "rowIndex",
      "math, json, re",
    ]) {
      expect(text, phrase).toContain(phrase);
    }
  });

  it("has a worked example for every op", () => {
    const text = transformDescription(1000);
    expect([...new Set(WORKED_EXAMPLES.map((e) => e.op))].sort()).toEqual(["filter", "flat_map", "key_by", "map", "reduce"]);
    for (const example of WORKED_EXAMPLES) expect(text).toContain(example.source);
  });
});

describe("concurrent sessions", () => {
  it("does not let a long transform in one session delay another", async () => {
    const deps = makeDeps({ ATOMIC_TRANSPORT: "http", ATOMIC_HTTP_PORT: "0" });
    deps.code.delayMs = 600;
    const slow = await connectHttp(deps);
    const quick = await connectHttp(deps);
    const slowCall = call(slow.client, "atomic_transform", transform({}));
    await new Promise((resolve) => setTimeout(resolve, 50));
    const started = Date.now();
    await call(quick.client, "atomic_version");
    await call(quick.client, "atomic_list_tables");
    expect(Date.now() - started).toBeLessThan(300);
    expect((await slowCall).isError).toBeFalsy();
    await slow.close();
    await quick.close();
  });
});
