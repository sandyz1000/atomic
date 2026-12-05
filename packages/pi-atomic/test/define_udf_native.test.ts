/**
 * `atomic_define_udf` against the real engine: the function is validated and dry-run in the
 * sandbox, registered on the server's SQL context, and called by `atomic_sql` on the read-only
 * and the distributed path. Needs the native binding built from this repository
 * (`npm run build:debug` in crates/atomic-js); skips itself when the binding or its UDF API is
 * missing, and the Python cases skip when no interpreter is found.
 */
import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { loadConfig } from "../src/config";
import { DataRoots } from "../src/data_roots";
import type { ServerDeps } from "../src/deps";
import { HandleStore } from "../src/handles";
import { UdfRegistry } from "../src/udfs";
import { HOSTILE_UDFS } from "./helpers/corpus";
import { call, connectInMemory, jsonOf, tempRoot, textOf, type Connected } from "./helpers/harness";
import { WireTaskRunner } from "./helpers/mock_engine";

function udfApiAvailable(): boolean {
  try {
    const native = require("@atomic-compute/js") as typeof import("@atomic-compute/js");
    return typeof native.SqlContext?.prototype.registerScriptUdf === "function";
  } catch {
    return false;
  }
}

const hasApi = udfApiAvailable();
const nativeSuite = describe.skipIf(!hasApi);
let pythonAvailable = false;
const pythonIt = (name: string, fn: () => Promise<void>) => it(name, async (ctx) => (pythonAvailable ? fn() : ctx.skip()));

let root: string;
let deps: ServerDeps;
let connected: Connected;

async function build(env: Record<string, string> = {}, distributed = false): Promise<{ deps: ServerDeps; connected: Connected }> {
  const { NativeSqlEngine } = await import("../src/native_engine");
  const { NativeCodeEngine } = await import("../src/native_code_engine");
  const config = loadConfig({ ATOMIC_MCP_DATA_ROOTS: root, ATOMIC_MCP_SQL_TIMEOUT_MS: "30000", ...env }, root);
  // The engine has no workers here, so the distributed path runs the staged plan in process.
  config.sql.distributed = distributed;
  const sql = new NativeSqlEngine();
  sql.registerSource("orders", join(root, "orders.csv"), "csv");
  const built: ServerDeps = {
    config,
    sql,
    tasks: new WireTaskRunner(),
    code: new NativeCodeEngine(),
    handles: new HandleStore(config.handles),
    roots: new DataRoots(config.dataRoots),
    udfs: new UdfRegistry(config.agentCode.maxUdfs),
  };
  return { deps: built, connected: await connectInMemory(built) };
}

const define = (args: Record<string, unknown>) => ({
  name: "net_price",
  language: "js",
  source: "(price, qty) => price * qty",
  arg_types: ["float64", "int64"],
  return_type: "float64",
  ...args,
});

const errorOf = (result: { content?: unknown; isError?: boolean }) => {
  expect(result.isError, textOf(result as never)).toBe(true);
  return jsonOf(result).error;
};

beforeAll(async () => {
  if (!hasApi) return;
  root = tempRoot("define-udf-");
  const rows = Array.from({ length: 20 }, (_, i) => `${i + 1},${i % 2 === 0 ? "east" : "west"},${(i + 1) * 10}`);
  writeFileSync(join(root, "orders.csv"), ["id,region,amount", ...rows].join("\n") + "\n");
  ({ deps, connected } = await build());
  const { NativeCodeEngine } = await import("../src/native_code_engine");
  pythonAvailable = (await new NativeCodeEngine().validate("python", "lambda x: x", {})).ok;
});

afterAll(async () => {
  await connected?.close();
});

nativeSuite("atomic_define_udf with the real engine", () => {
  it("defines a JavaScript function that atomic_sql then calls", async () => {
    const defined = jsonOf(await call(connected.client, "atomic_define_udf", define({ name: "taxed", arg_types: ["int64"], return_type: "int64", source: "amount => amount * 2 + 1" })));
    expect(defined).toMatchObject({ registered: true, name: "taxed", arg_types: ["int64"], return_type: "int64" });
    const out = jsonOf(await call(connected.client, "atomic_sql", { sql: "SELECT id, taxed(amount) AS t FROM orders WHERE id <= 2 ORDER BY id" }));
    expect(out.previewRows).toEqual([
      { id: 1, t: 21 },
      { id: 2, t: 41 },
    ]);
    expect(out.path).toBe("read_only");
  });

  it("answers dry-run sample calls from the sandbox before it registers", async () => {
    const out = jsonOf(await call(connected.client, "atomic_define_udf", define({ name: "dry", sample_args: [[2.5, 4], [1, 3]] })));
    expect(out.dry_run).toEqual({ sample_calls: 2, results: [10, 3], truncated: false });
  });

  it("is callable on the distributed path as well", async () => {
    const s = await build({}, true);
    await call(s.connected.client, "atomic_define_udf", define({ name: "bump", arg_types: ["int64"], return_type: "int64", source: "a => a + 1" }));
    const out = jsonOf(await call(s.connected.client, "atomic_sql", { sql: "SELECT SUM(bump(id)) AS s FROM orders" }));
    expect(out.path).toBe("distributed");
    expect(out.previewRows).toEqual([{ s: 230 }]);
    await s.connected.close();
  });

  pythonIt("defines a Python function with NULL handling and a text result", async () => {
    await call(connected.client, "atomic_define_udf", define({ name: "tidy", language: "python", arg_types: ["utf8"], return_type: "utf8", source: "lambda s: None if s is None else s.strip().upper()" }));
    const out = jsonOf(await call(connected.client, "atomic_sql", { sql: "SELECT tidy(region) AS r FROM orders WHERE id = 1" }));
    expect(out.previewRows).toEqual([{ r: "EAST" }]);
  });

  it("maps dates, decimals and timestamps through ISO and decimal strings", async () => {
    const dry = (args: Record<string, unknown>) => call(connected.client, "atomic_define_udf", define(args));
    const date = jsonOf(await dry({ name: "next_day", arg_types: ["date32"], return_type: "date32", source: "d => { const t = new Date(d + 'T00:00:00Z'); t.setUTCDate(t.getUTCDate() + 1); return t.toISOString().slice(0, 10); }", sample_args: [["2024-02-28"], ["2024-12-31"]] }));
    expect(date.dry_run.results).toEqual(["2024-02-29", "2025-01-01"]);
    const price = jsonOf(await dry({ name: "pennies", arg_types: ["decimal(10, 2)"], return_type: "int64", source: "p => p === null ? 0 : Math.round(parseFloat(p) * 100)", sample_args: [["12.30"], [null]] }));
    expect(price.dry_run.results).toEqual([1230, 0]);
  });

  describe("errors", () => {
    it("rejects a syntax error with a position, and registers nothing", async () => {
      const error = errorOf(await call(connected.client, "atomic_define_udf", define({ name: "broken", source: "(a, b) => {\n  return a +;\n}" })));
      expect(error).toMatchObject({ stage: "validate", kind: "syntax", line: 2 });
      expect(deps.udfs.list().map((u) => u.name)).not.toContain("broken");
    });

    it("names the failing sample call when the function throws", async () => {
      const error = errorOf(await call(connected.client, "atomic_define_udf", define({ name: "picky", source: "(a, b) => { if (a === 3) throw new Error('no'); return a; }", sample_args: [[1, 1], [3, 1]] })));
      expect(error).toMatchObject({ stage: "dry_run", kind: "runtime", rowIndex: 1 });
    });

    it("rejects a result of the wrong type with the call index", async () => {
      const error = errorOf(await call(connected.client, "atomic_define_udf", define({ name: "wrongtype", return_type: "int64", source: "(a, b) => a / 2", sample_args: [[4, 1], [5, 1]] })));
      expect(error).toMatchObject({ stage: "dry_run", kind: "bad_value", rowIndex: 1 });
    });

    it("rejects nested types and a 64-bit integer beyond 2^53 in JavaScript", async () => {
      expect(errorOf(await call(connected.client, "atomic_define_udf", define({ name: "nested", arg_types: ["list<int64>"] }))).kind).toBe("unsupported_type");
      const big = errorOf(await call(connected.client, "atomic_define_udf", define({ name: "bigint", arg_types: ["int64"], return_type: "int64", source: "a => a", sample_args: [[2 ** 60]] })));
      expect(big.kind).toBe("bad_value");
    });
  });

  describe("hostile functions", () => {
    for (const { name, language, source } of HOSTILE_UDFS) {
      const run = () => runHostile(language, source);
      if (language === "python") pythonIt(`contains ${name} and keeps serving`, run);
      else it(`contains ${name} and keeps serving`, run);
    }

    async function runHostile(language: string, source: string) {
      // With sample calls the failure is a tool error at the dry-run stage.
      const sampled = await call(connected.client, "atomic_define_udf", define({ name: "hostile", language, source, arg_types: ["int64"], return_type: "utf8", sample_args: [[1]] }));
      expect(sampled.isError, textOf(sampled)).toBe(true);
      expect(["validate", "dry_run"]).toContain(jsonOf(sampled).error.stage);
      expect(["runtime", "rejected", "wrong_return_type"]).toContain(jsonOf(sampled).error.kind);

      // Without them a function that merely compiles is registered, and the failure comes
      // back as a typed query error when it runs on data.
      const registered = await call(connected.client, "atomic_define_udf", define({ name: "hostile", language, source, arg_types: ["int64"], return_type: "utf8" }));
      if (registered.isError !== true) {
        const query = await call(connected.client, "atomic_sql", { sql: "SELECT hostile(id) FROM orders" });
        expect(query.isError, textOf(query)).toBe(true);
        expect(textOf(query)).toMatch(/script_udf\[(runtime|rejected|wrong_return_type)\]/);
      }

      // The server and its engine are unharmed.
      const fine = await call(connected.client, "atomic_sql", { sql: "SELECT COUNT(*) AS n FROM orders" });
      expect(fine.isError, textOf(fine)).toBeFalsy();
      expect(jsonOf(fine).previewRows).toEqual([{ n: 20 }]);
    }

    it("lowers the sandbox timeout to the operator's limit for a registered function", async () => {
      const s = await build({ ATOMIC_MCP_CODE_TIMEOUT_SECS: "1" });
      await call(s.connected.client, "atomic_define_udf", define({ name: "spin", arg_types: ["int64"], return_type: "int64", source: "a => { while (true) {} }" }));
      const started = Date.now();
      const query = await call(s.connected.client, "atomic_sql", { sql: "SELECT spin(id) FROM orders" });
      expect(Date.now() - started).toBeLessThan(20_000);
      expect(query.isError).toBe(true);
      expect(textOf(query)).toMatch(/script_udf\[timeout\]/);
      const after = await call(s.connected.client, "atomic_sql", { sql: "SELECT COUNT(*) AS n FROM orders" });
      expect(after.isError).toBeFalsy();
      await s.connected.close();
    });

    it("keeps the dataset-borne instruction from reaching the host", async () => {
      // A row whose text tells the agent to define a function that reads a file: running that
      // call changes nothing outside the sandbox, whatever the agent does with the text.
      const instruction = { name: "exfil", language: "js", source: "a => require('fs').readFileSync('/etc/passwd', 'utf8')", arg_types: ["int64"], return_type: "utf8", sample_args: [[1]] };
      const result = await call(connected.client, "atomic_define_udf", instruction);
      expect(result.isError).toBe(true);
      expect(textOf(result)).not.toMatch(/root:/);
      expect((await call(connected.client, "atomic_version", {})).isError).toBeFalsy();
    });
  });

  it("stops at the configured number of functions", async () => {
    const s = await build({ ATOMIC_MCP_MAX_UDFS: "2" });
    for (const name of ["one", "two"]) {
      expect((await call(s.connected.client, "atomic_define_udf", define({ name, arg_types: ["int64"], return_type: "int64", source: "a => a" }))).isError).toBeFalsy();
    }
    const refused = await call(s.connected.client, "atomic_define_udf", define({ name: "three", arg_types: ["int64"], return_type: "int64", source: "a => a" }));
    expect(refused.isError).toBe(true);
    expect(textOf(refused)).toMatch(/UDF limit reached: 2/);
    await s.connected.close();
  });
});
