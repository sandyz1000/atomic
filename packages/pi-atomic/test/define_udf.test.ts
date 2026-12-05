/**
 * `atomic_define_udf` against the mock engine: the schema contract, the validate / dry-run /
 * register flow, the per-server limit, and the switch that removes the tool. The real engine is
 * exercised in `define_udf_native.test.ts`.
 */
import { describe, expect, it } from "vitest";
import { ConfigError, loadConfig } from "../src/config";
import { defineUdfDescription, MAX_SAMPLE_CALLS } from "../src/define_udf";
import { call, connectInMemory, jsonOf, makeDeps, textOf } from "./helpers/harness";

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

const define = (args: Record<string, unknown> = {}): Record<string, unknown> => ({
  name: "net_price",
  language: "js",
  source: "(price, qty) => price * qty",
  arg_types: ["float64", "int64"],
  return_type: "float64",
  ...args,
});

const rejected = (r: { isError?: boolean }) => r.isError === true;

describe("atomic_define_udf input schema", () => {
  const bad: [string, Record<string, unknown>][] = [
    ["uppercase name", { name: "NetPrice" }],
    ["name with a space", { name: "net price" }],
    ["name starting with a digit", { name: "1st" }],
    ["name over 64 characters", { name: "a".repeat(65) }],
    ["unknown language", { language: "ruby" }],
    ["empty source", { source: "" }],
    ["source over 64 KiB", { source: "x".repeat(64 * 1024 + 1) }],
    ["multi-byte source over 64 KiB bytes", { source: "é".repeat(40_000) }],
    ["no argument types", { arg_types: [] }],
    ["more than 16 argument types", { arg_types: Array(17).fill("int64") }],
    ["non-string argument type", { arg_types: [1] }],
    ["empty return type", { return_type: "" }],
    ["sample_args that is not an array of arrays", { sample_args: [1, 2] }],
    ["more sample calls than allowed", { sample_args: Array.from({ length: MAX_SAMPLE_CALLS + 1 }, () => [1, 2]) }],
    ["unknown key", { allow_network: true }],
  ];

  it.each(bad)("rejects %s", async (_name, patch) => {
    const s = await session();
    const outcome = await call(s.client, "atomic_define_udf", define(patch)).then(rejected, () => true);
    expect(outcome).toBe(true);
    expect(s.deps.code.calls).toEqual([]);
    expect(s.deps.sql.udfs.size).toBe(0);
    await s.close();
  });

  it("rejects a missing field", async () => {
    const s = await session();
    for (const field of ["name", "language", "source", "arg_types", "return_type"]) {
      const { [field]: _omitted, ...rest } = define();
      expect(await call(s.client, "atomic_define_udf", rest).then(rejected, () => true), field).toBe(true);
    }
    await s.close();
  });

  it("accepts a source at exactly 64 KiB", async () => {
    const s = await session();
    const source = "(a) => a" + " ".repeat(64 * 1024 - "(a) => a".length);
    expect(Buffer.byteLength(source)).toBe(64 * 1024);
    expect((await call(s.client, "atomic_define_udf", define({ source, arg_types: ["int64"] }))).isError).toBeFalsy();
    await s.close();
  });
});

describe("atomic_define_udf flow", () => {
  it("validates, registers and describes the function", async () => {
    const s = await session();
    const out = jsonOf(await call(s.client, "atomic_define_udf", define()));
    expect(s.deps.code.calls.map((c) => c.stage)).toEqual(["validate"]);
    expect(s.deps.sql.udfs.get("net_price")).toMatchObject({ language: "js", argTypes: ["float64", "int64"], returnType: "float64" });
    expect(out).toMatchObject({
      registered: true,
      name: "net_price",
      language: "js",
      arg_types: ["float64", "int64"],
      return_type: "float64",
      call: "net_price(arg1, arg2)",
      udfs_defined: 1,
    });
    expect(out.dry_run).toBeUndefined();
    await s.close();
  });

  it("dry-runs the sample calls before it registers", async () => {
    const s = await session();
    s.deps.sql.udfFunctions.set("(price, qty) => price * qty", (price: number, qty: number) => price * qty);
    const out = jsonOf(await call(s.client, "atomic_define_udf", define({ sample_args: [[2.5, 4], [1, 3]] })));
    expect(s.deps.sql.dryRuns).toHaveLength(1);
    expect(s.deps.sql.dryRuns[0]?.rows).toEqual([[2.5, 4], [1, 3]]);
    expect(out.dry_run).toEqual({ sample_calls: 2, results: [10, 3], truncated: false });
    await s.close();
  });

  it("registers nothing when the validation fails", async () => {
    const s = await session();
    s.deps.code.failures.set("(a) => (", { stage: "validate", error: { kind: "syntax", message: "SyntaxError: Unexpected end of input", line: 1, column: 9 } });
    const result = await call(s.client, "atomic_define_udf", define({ source: "(a) => (", arg_types: ["int64"] }));
    expect(result.isError).toBe(true);
    expect(jsonOf(result).error).toMatchObject({ stage: "validate", kind: "syntax", line: 1, column: 9 });
    expect(s.deps.sql.udfs.size).toBe(0);
    expect(s.deps.udfs.size).toBe(0);
    await s.close();
  });

  it("registers nothing when a sample call fails, and names the call", async () => {
    const s = await session();
    s.deps.sql.udfFailures.set("boom", { stage: "dry_run", error: { kind: "runtime", message: "ReferenceError: x is not defined", rowIndex: 1 } });
    const result = await call(s.client, "atomic_define_udf", define({ source: "boom", sample_args: [[1, 1], [2, 2]] }));
    expect(result.isError).toBe(true);
    expect(jsonOf(result).error).toMatchObject({ stage: "dry_run", kind: "runtime", rowIndex: 1 });
    expect(jsonOf(result).error.hint).toEqual(expect.any(String));
    expect(s.deps.sql.udfs.size).toBe(0);
    await s.close();
  });

  it("reports a rejected registration with its kind and a hint", async () => {
    const s = await session();
    s.deps.sql.udfFailures.set("list", { stage: "register", error: { kind: "unsupported_type", message: "type 'list<int64>' is not supported" } });
    const result = await call(s.client, "atomic_define_udf", define({ source: "list", arg_types: ["list<int64>"] }));
    const error = jsonOf(result).error;
    expect(error).toMatchObject({ stage: "register", kind: "unsupported_type" });
    expect(error.hint).toMatch(/nested types/);
    await s.close();
  });

  it("answers an engine exception with a tool error", async () => {
    const s = await session();
    s.deps.sql.registerScriptUdf = async () => {
      throw new Error("binding exploded");
    };
    const result = await call(s.client, "atomic_define_udf", define());
    expect(result.isError).toBe(true);
    expect(textOf(result)).toMatch(/binding exploded/);
    await s.close();
  });
});

describe("atomic_define_udf limits", () => {
  it("allows 32 functions by default and then refuses a 33rd", async () => {
    const s = await session();
    for (let i = 0; i < 32; i++) {
      const r = await call(s.client, "atomic_define_udf", define({ name: `f${i}` }));
      expect(r.isError, textOf(r)).toBeFalsy();
    }
    const refused = await call(s.client, "atomic_define_udf", define({ name: "one_too_many" }));
    expect(refused.isError).toBe(true);
    expect(textOf(refused)).toMatch(/UDF limit reached: 32/);
    expect(s.deps.sql.udfs.has("one_too_many")).toBe(false);
    await s.close();
  });

  it("lets a defined name be redefined at the limit", async () => {
    const s = await session({ ATOMIC_MCP_MAX_UDFS: "2" });
    await call(s.client, "atomic_define_udf", define({ name: "a" }));
    await call(s.client, "atomic_define_udf", define({ name: "b" }));
    const again = await call(s.client, "atomic_define_udf", define({ name: "a", source: "(p, q) => p" }));
    expect(again.isError, textOf(again)).toBeFalsy();
    expect(s.deps.sql.udfs.get("a")?.source).toBe("(p, q) => p");
    expect(jsonOf(again).udfs_defined).toBe(2);
    await s.close();
  });

  it("reads the limit from ATOMIC_MCP_MAX_UDFS and rejects nonsense", () => {
    expect(loadConfig({ ATOMIC_MCP_MAX_UDFS: "5" }).agentCode.maxUdfs).toBe(5);
    expect(loadConfig({}).agentCode.maxUdfs).toBe(32);
    expect(() => loadConfig({ ATOMIC_MCP_MAX_UDFS: "0" })).toThrow(ConfigError);
    expect(() => loadConfig({ ATOMIC_MCP_MAX_UDFS: "many" })).toThrow(ConfigError);
  });

  it("passes the operator's lowered limits to validation, the dry run and the registration", async () => {
    const s = await session({ ATOMIC_MCP_CODE_TIMEOUT_SECS: "5", ATOMIC_MCP_CODE_HEAP_MB: "64" });
    await call(s.client, "atomic_define_udf", define({ sample_args: [[1, 2]] }));
    const lowered = { timeoutMs: 5000, heapMb: 64 };
    expect(s.deps.code.calls[0]?.limits).toEqual(lowered);
    expect(s.deps.sql.dryRuns[0]?.limits).toEqual(lowered);
    expect(s.deps.sql.udfLimits.get("net_price")).toEqual(lowered);
    await s.close();
  });
});

describe("atomic_define_udf switch", () => {
  const listed = async (env: Record<string, string>) => {
    const s = await session(env);
    const names = (await s.client.listTools()).tools.map((t) => t.name);
    await s.close();
    return names;
  };

  it("is registered for stdio and loopback HTTP", async () => {
    expect(await listed({})).toContain("atomic_define_udf");
    expect(await listed({ ATOMIC_TRANSPORT: "http" })).toContain("atomic_define_udf");
  });

  it("is absent for a non-loopback HTTP bind unless ATOMIC_MCP_AGENT_CODE=1", async () => {
    expect(await listed(NON_LOOPBACK)).not.toContain("atomic_define_udf");
    expect(await listed({ ...NON_LOOPBACK, ATOMIC_MCP_AGENT_CODE: "1" })).toContain("atomic_define_udf");
  });

  it("is absent when ATOMIC_MCP_AGENT_CODE=0, and atomic_sql no longer mentions it", async () => {
    const s = await session({ ATOMIC_MCP_AGENT_CODE: "0" });
    const tools = (await s.client.listTools()).tools;
    expect(tools.map((t) => t.name)).not.toContain("atomic_define_udf");
    expect(tools.find((t) => t.name === "atomic_sql")?.description).not.toMatch(/atomic_define_udf/);
    await s.close();
  });

  it("teaches the contract in its description", () => {
    const text = defineUdfDescription(32);
    for (const needle of ["in order", "base64", "null", "2^53", "code_shipping_disabled", "sample_args", "at most 32"]) {
      expect(text.toLowerCase()).toContain(needle);
    }
  });
});

describe("atomic_sql with defined functions", () => {
  it("tells the agent to fix the function when a query calls one that failed", async () => {
    const s = await session();
    s.deps.sql.failWith = "External error: script_udf[runtime] 'net_price' row 4: ReferenceError";
    const result = await call(s.client, "atomic_sql", { sql: "SELECT net_price(amount, id) FROM orders" });
    expect(result.isError).toBe(true);
    expect(textOf(result)).toMatch(/atomic_define_udf again with the same name/);
    await s.close();
  });

  it("explains a refused code-shipping gate", async () => {
    const s = await session({
      ATOMIC_MCP_CLUSTER: JSON.stringify({ driver: "10.0.0.5", workers: ["atomic@10.0.0.6:10001"], token: "t".repeat(24) }),
      ATOMIC_MCP_SQL_DISTRIBUTED: "1",
    });
    s.deps.sql.failDistributedWith = { message: "code_shipping_disabled: this worker does not run Python or JavaScript steps", kind: "code_shipping_disabled" };
    const result = await call(s.client, "atomic_sql", { sql: "SELECT net_price(amount, id) FROM orders" });
    expect(result.isError).toBe(true);
    expect(textOf(result)).toMatch(/operator must enable code shipping/);
    await s.close();
  });
});
