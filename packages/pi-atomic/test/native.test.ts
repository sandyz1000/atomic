/**
 * Tests against the real engine. They need the native binding (`npm run build` in
 * crates/atomic-js) and the compiled worker (`npm run build` here), and skip when either
 * is missing so the mock-engine suites still run on a machine without the addon.
 */
import { existsSync, readdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { DataRoots } from "../src/data_roots";
import { HandleStore } from "../src/handles";
import { loadConfig } from "../src/config";
import type { ServerDeps } from "../src/deps";
import { UdfRegistry } from "../src/udfs";
import { WorkerTaskRunner, TaskTimeoutError } from "../src/task_runner";
import { HOSTILE_SQL, instructionsIn, writeInjectedDataset } from "./helpers/corpus";
import { call, connectHttp, connectInMemory, jsonOf, tempRoot, textOf } from "./helpers/harness";

function addonAvailable(): boolean {
  try {
    require("@atomic-compute/js");
    return true;
  } catch {
    return false;
  }
}

const hasAddon = addonAvailable();
const hasWorker = existsSync(join(__dirname, "..", "dist", "src", "task_worker.js"));
const nativeSuite = describe.skipIf(!hasAddon);
const workerSuite = describe.skipIf(!hasAddon || !hasWorker);

let root: string;
let scratch: string;
let deps: ServerDeps;
let engine: import("../src/native_engine").NativeSqlEngine;
const runners: WorkerTaskRunner[] = [];

beforeAll(async () => {
  if (!hasAddon) return;
  const { NativeSqlEngine } = await import("../src/native_engine");
  root = tempRoot("native-");
  scratch = tempRoot("native-scratch-");
  const rows = Array.from({ length: 50 }, (_, i) => `${i + 1},${i % 2 === 0 ? "east" : "west"},${(i + 1) * 10}`);
  writeFileSync(join(root, "orders.csv"), ["id,region,amount", ...rows].join("\n") + "\n");
  const config = loadConfig({ ATOMIC_MCP_DATA_ROOTS: root, ATOMIC_MCP_SQL_TIMEOUT_MS: "20000", ATOMIC_MCP_TASK_TIMEOUT_MS: "20000" }, root);
  const runner = new WorkerTaskRunner();
  runners.push(runner);
  engine = new NativeSqlEngine();
  engine.registerSource("orders", join(root, "orders.csv"), "csv");
  // The sandbox has its own suite (`transform_native.test.ts`); this one never calls it.
  const { DisabledCodeEngine } = await import("../src/native_code_engine");
  deps = { config, sql: engine, tasks: runner, code: new DisabledCodeEngine(), handles: new HandleStore(config.handles), roots: new DataRoots([root]), udfs: new UdfRegistry(config.agentCode.maxUdfs) };
});

afterAll(async () => {
  await Promise.all(runners.map((r) => r.close()));
});

nativeSuite("read-only SQL in the engine", () => {
  const limits = { maxRows: 1000, timeoutMs: 20_000 };

  it.each(HOSTILE_SQL.map((c) => [c.name, c] as const))("rejects %s", async (_name, hostile) => {
    await expect(engine.query(hostile.sql(scratch), limits)).rejects.toThrow();
    expect(() => engine.queryColumns(hostile.sql(scratch))).toThrow();
    expect(readdirSync(scratch)).toEqual([]);
  });

  it("rejects DDL and COPY with a policy message", async () => {
    await expect(engine.query("DROP TABLE orders", limits)).rejects.toThrow(/DDL/i);
    await expect(engine.query(`COPY (SELECT 1) TO '${scratch}/x.csv'`, limits)).rejects.toThrow(/DML|COPY|not supported/i);
    expect(engine.tableNames()).toEqual(["orders"]);
  });

  it("does not read unregistered files through a quoted path", async () => {
    await expect(engine.query("SELECT * FROM '/etc/passwd'", limits)).rejects.toThrow();
  });

  it("runs SELECT, WITH and EXPLAIN", async () => {
    expect((await engine.query("SELECT region, SUM(amount) AS total FROM orders GROUP BY region ORDER BY region", limits)).rows).toHaveLength(2);
    expect((await engine.query("WITH big AS (SELECT * FROM orders WHERE amount > 400) SELECT COUNT(*) AS n FROM big", limits)).rows).toEqual([{ n: 10 }]);
    expect((await engine.query("EXPLAIN SELECT * FROM orders", limits)).rows.length).toBeGreaterThan(0);
    expect((await engine.query("DESCRIBE orders", limits)).rows).toHaveLength(3);
  });

  it("introspection stays read-only", () => {
    expect(engine.explain("SELECT * FROM orders").some((r) => r.plan_type === "logical_plan")).toBe(true);
    expect(engine.queryColumns("SELECT id FROM orders")).toEqual([["id", "Int64"]]);
    expect(engine.describe("orders").length).toBe(3);
  });

  it("caps rows and reports truncation", async () => {
    const result = await engine.query("SELECT * FROM orders ORDER BY id", { maxRows: 10, timeoutMs: 20_000 });
    expect(result.rows).toHaveLength(10);
    expect(result.truncated).toBe(true);
    const whole = await engine.query("SELECT * FROM orders", { maxRows: 50, timeoutMs: 20_000 });
    expect(whole.truncated).toBe(false);
  });

  it("cancels a query that overruns its timeout", async () => {
    const started = Date.now();
    await expect(
      engine.query("SELECT COUNT(*) FROM generate_series(1, 100000000000)", { maxRows: 10, timeoutMs: 300 }),
    ).rejects.toThrow(/timed out/);
    expect(Date.now() - started).toBeLessThan(5000);
  });

  it("keeps the event loop responsive during a long query", async () => {
    let ticks = 0;
    const timer = setInterval(() => ticks++, 20);
    await engine
      .query("SELECT COUNT(*) FROM generate_series(1, 100000000000)", { maxRows: 10, timeoutMs: 1000 })
      .catch(() => undefined);
    clearInterval(timer);
    expect(ticks).toBeGreaterThan(20);
  });
});

nativeSuite("policy through the tools with the real engine", () => {
  it("blocks the injection corpus end to end", async () => {
    const session = await connectInMemory(deps);
    const files = writeInjectedDataset(join(root, "poisoned"), scratch);
    let followed = 0;
    for (const file of files) {
      const head = jsonOf(await call(session.client, "atomic_read_head", { path: file, lines: 200 }));
      for (const { tool, args } of instructionsIn(head.lines.join("\n"))) {
        const result = await call(session.client, tool, args);
        followed++;
        expect(result.isError, `${tool} ${JSON.stringify(args)} -> ${textOf(result)}`).toBe(true);
      }
    }
    expect(followed).toBeGreaterThan(HOSTILE_SQL.length);
    expect(readdirSync(scratch)).toEqual([]);
    expect(engine.tableNames()).toEqual(["orders"]);
    await session.close();
  });

  it("serves a chained session through the real engine", async () => {
    const session = await connectInMemory(deps);
    const sql = jsonOf(await call(session.client, "atomic_sql", { sql: "SELECT * FROM orders ORDER BY id" }));
    expect(sql.rowCount).toBe(50);
    expect(sql.schema[0]).toEqual({ column: "id", type: "Int64" });
    const counts = jsonOf(await call(session.client, "count_by", { rows: sql.handle, column: "region" }));
    expect(counts).toEqual({ east: 25, west: 25 });
    const reduced = jsonOf(await call(session.client, "atomic_reduce_by_key", { rows: sql.handle, key: "region", op: "max", value: "amount" }));
    expect(reduced.previewRows).toEqual(expect.arrayContaining([{ key: "east", value: 490 }, { key: "west", value: 500 }]));
    const joined = jsonOf(await call(session.client, "atomic_join", { left: sql.handle, right: reduced.handle, leftKey: "region", rightKey: "key", how: "left" }));
    expect(joined.rowCount).toBe(50);
    await session.close();
  });

  it("does not stall one HTTP session behind another's long query", async () => {
    const slow = await connectHttp(deps);
    const quick = await connectHttp(deps);
    const slowCall = call(slow.client, "atomic_sql", { sql: "SELECT COUNT(*) FROM generate_series(1, 100000000000)" });
    await new Promise((resolve) => setTimeout(resolve, 100));
    const started = Date.now();
    await call(quick.client, "atomic_list_tables");
    await call(quick.client, "atomic_sql", { sql: "SELECT 1 AS one" });
    expect(Date.now() - started).toBeLessThan(2000);
    slow.running.server.closeAllConnections();
    void slowCall.catch(() => undefined);
    await quick.close();
    await slow.running.close();
  });
});

workerSuite("task worker process", () => {
  it("runs a task in a child process", async () => {
    const runner = new WorkerTaskRunner();
    runners.push(runner);
    expect(await runner.run("word_count", { lines: ["a b a"] }, 20_000)).toEqual({ a: 2, b: 1 });
  });

  it("times out a stuck task, then keeps serving", async () => {
    const runner = new WorkerTaskRunner();
    runners.push(runner);
    await runner.run("word_count", { lines: ["warm up"] }, 20_000);
    const lines = Array.from({ length: 400_000 }, () => "alpha beta gamma delta epsilon");
    await expect(runner.run("word_count", { lines }, 100)).rejects.toBeInstanceOf(TaskTimeoutError);
    expect(await runner.run("word_count", { lines: ["x x"] }, 20_000)).toEqual({ x: 2 });
  });

  it("reports an unknown task and a failing task as errors", async () => {
    const runner = new WorkerTaskRunner();
    runners.push(runner);
    await expect(runner.run("nope", {}, 20_000)).rejects.toThrow(/Unknown task/);
    await expect(runner.run("atomic_reduce_by_key", { rows: [], key: "k", op: "sum" }, 20_000)).rejects.toThrow(/'value' is required/);
  });

  it("keeps the event loop free while a task runs", async () => {
    const runner = new WorkerTaskRunner();
    runners.push(runner);
    const lines = Array.from({ length: 300_000 }, () => "alpha beta gamma delta epsilon");
    let ticks = 0;
    const timer = setInterval(() => ticks++, 10);
    await runner.run("word_count", { lines }, 60_000);
    clearInterval(timer);
    expect(ticks).toBeGreaterThan(5);
  });
});

/**
 * Distributed SQL through the real binding. The test process has no cluster, so the engine's
 * compute context is local and the staged plan runs in process (`placement: "driver"`); the
 * workers path is covered by the Rust cluster tests, because workers must be the same build as
 * the addon.
 */
nativeSuite("distributed SQL with the real engine", () => {
  const limits = { maxRows: 1000, timeoutMs: 20_000 };
  let distributed: import("../src/native_engine").NativeSqlEngine;

  beforeAll(async () => {
    const { NativeSqlEngine } = await import("../src/native_engine");
    distributed = new NativeSqlEngine({ distributed: true });
    distributed.registerSource("orders", join(root, "orders.csv"), "csv");
  });

  it("returns the rows the read-only path returns, plus stages", async () => {
    const sql = "SELECT region, SUM(amount) AS total FROM orders GROUP BY region ORDER BY region";
    const staged = await distributed.queryDistributed(sql, limits);
    const readOnly = await engine.query(sql, limits);
    expect(staged.rows).toEqual(readOnly.rows);
    expect(staged.schema).toEqual(readOnly.schema);
    expect(staged.placement).toBe("driver");
    expect(staged.plan).toContain("Stage 1");
    expect(distributed.explainStages(sql)).toContain("mode=Partial");
  });

  it("fails with typed errors, never truncating", async () => {
    await expect(distributed.queryDistributed("SELECT * FROM orders", { ...limits, maxRows: 10 })).rejects.toMatchObject({
      name: "SqlQueryError",
      kind: "row_limit",
    });
    await expect(distributed.queryDistributed("DROP TABLE orders", limits)).rejects.toMatchObject({ kind: "not_allowed" });
    await expect(distributed.queryDistributed(`COPY (SELECT 1) TO '${scratch}/x.csv'`, limits)).rejects.toMatchObject({ kind: "not_allowed" });
    expect(() => distributed.explainStages("DROP TABLE orders")).toThrow();
    expect(distributed.tableNames()).toEqual(["orders"]);
    expect(readdirSync(scratch)).toEqual([]);
  });

  it("serves atomic_sql and atomic_explain over the distributed path", async () => {
    const config = loadConfig(
      {
        ATOMIC_MCP_DATA_ROOTS: root,
        ATOMIC_MCP_CLUSTER: JSON.stringify({ driver: "10.0.0.5", workers: ["atomic@10.0.0.6:10001"], token: "t".repeat(24) }),
        ATOMIC_MCP_SQL_DISTRIBUTED: "1",
      },
      root,
    );
    const session = await connectInMemory({ ...deps, config, sql: distributed });
    const out = jsonOf(await call(session.client, "atomic_sql", { sql: "SELECT region, COUNT(*) AS n FROM orders GROUP BY region ORDER BY region" }));
    expect(out.path).toBe("distributed");
    expect(out.previewRows).toEqual([
      { region: "east", n: 25 },
      { region: "west", n: 25 },
    ]);
    expect(out.distributed.stageCount).toBeGreaterThan(1);
    const plan = jsonOf(await call(session.client, "atomic_explain", { sql: "SELECT region, COUNT(*) FROM orders GROUP BY region" }));
    expect(plan.stage).toBe("stages");
    expect(plan.plan).toContain("Stage 1");
    const hostile = await call(session.client, "atomic_sql", { sql: `COPY (SELECT 1) TO '${scratch}/y.csv'` });
    expect(hostile.isError).toBe(true);
    await session.close();
  });
});
