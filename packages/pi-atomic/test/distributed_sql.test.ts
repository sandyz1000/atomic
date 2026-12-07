import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { ConfigError, loadConfig } from "../src/config";
import { MAX_PLAN_BYTES, MAX_SUMMARY_STAGES, boundText, isStageable } from "../src/distributed_summary";
import { call, connectInMemory, jsonOf, makeDeps, textOf, type Connected, type TestDeps } from "./helpers/harness";

const CLUSTER = JSON.stringify({
  driver: "10.0.0.5:10000",
  workers: ["atomic@10.0.0.6:10001", "atomic@10.0.0.7:10001"],
  token: "t".repeat(24),
});
const DISTRIBUTED = { ATOMIC_MCP_CLUSTER: CLUSTER, ATOMIC_MCP_SQL_DISTRIBUTED: "1" };

const open: Connected[] = [];

async function session(env: Record<string, string> = {}): Promise<{ deps: TestDeps; client: Connected["client"] }> {
  const deps = makeDeps(env);
  writeFileSync(join(deps.root, "orders.csv"), "id,region,amount\n1,east,10\n2,west,20\n3,east,30\n");
  const connected = await connectInMemory(deps);
  open.push(connected);
  const registered = await call(connected.client, "atomic_register_source", {
    name: "orders",
    path: join(deps.root, "orders.csv"),
    format: "csv",
  });
  expect(registered.isError).toBeFalsy();
  return { deps, client: connected.client };
}

afterEach(async () => {
  await Promise.all(open.splice(0).map((c) => c.close()));
});

describe("ATOMIC_MCP_SQL_DISTRIBUTED", () => {
  it("is off by default, with or without a cluster", () => {
    expect(loadConfig({}).sql.distributed).toBe(false);
    expect(loadConfig({ ATOMIC_MCP_CLUSTER: CLUSTER }).sql.distributed).toBe(false);
  });

  it("turns on with a cluster", () => {
    expect(loadConfig(DISTRIBUTED).sql.distributed).toBe(true);
    expect(loadConfig({ ...DISTRIBUTED, ATOMIC_MCP_SQL_DISTRIBUTED: "0" }).sql.distributed).toBe(false);
  });

  it("requires a cluster", () => {
    expect(() => loadConfig({ ATOMIC_MCP_SQL_DISTRIBUTED: "1" })).toThrow(ConfigError);
    expect(() => loadConfig({ ATOMIC_MCP_SQL_DISTRIBUTED: "1" })).toThrow(/ATOMIC_MCP_CLUSTER/);
  });

  it("rejects a value that is not 0 or 1", () => {
    expect(() => loadConfig({ ...DISTRIBUTED, ATOMIC_MCP_SQL_DISTRIBUTED: "yes" })).toThrow(/0 or 1/);
  });

  it("reads the per-task memory limit", () => {
    expect(loadConfig({ ...DISTRIBUTED, ATOMIC_MCP_SQL_TASK_MEMORY_BYTES: "1048576" }).sql.taskMemoryBytes).toBe(1_048_576);
    expect(loadConfig(DISTRIBUTED).sql.taskMemoryBytes).toBeUndefined();
  });
});

describe("atomic_sql with distributed SQL off", () => {
  it("keeps the read-only path and says so", async () => {
    const { deps, client } = await session();
    const out = jsonOf(await call(client, "atomic_sql", { sql: "SELECT * FROM orders" }));
    expect(out.path).toBe("read_only");
    expect(out.distributed).toBeUndefined();
    expect(deps.sql.queries).toEqual(["SELECT * FROM orders"]);
    expect(deps.sql.distributedQueries).toEqual([]);
  });
});

describe("atomic_sql with distributed SQL on", () => {
  it("runs a query as stages and reports the path, stage headers and task counts", async () => {
    const { deps, client } = await session({ ...DISTRIBUTED, ATOMIC_MCP_SQL_TASK_MEMORY_BYTES: "1048576" });
    const out = jsonOf(await call(client, "atomic_sql", { sql: "SELECT region, SUM(amount) FROM orders GROUP BY region" }));

    expect(out.path).toBe("distributed");
    expect(out.rowCount).toBe(3);
    expect(out.truncated).toBe(false);
    expect(out.handle).toEqual(expect.any(String));
    expect(out.distributed.placement).toBe("workers");
    expect(out.distributed.stageCount).toBe(2);
    expect(out.distributed.stagePlan).toEqual([
      "Stage 1: tasks=4, inputs=[], output=Hash([id@0], 4)",
      "Stage 2: tasks=1, inputs=[1], output=Result",
    ]);
    expect(out.distributed.stages).toEqual([
      { stage: 1, tasks: 4, dispatched: 4, reruns: 0, workers: 2, bytesToDriver: 0 },
      { stage: 2, tasks: 1, dispatched: 1, reruns: 0, workers: 1, bytesToDriver: 120 },
    ]);
    expect(deps.sql.queries).toEqual([]);
    expect(deps.sql.distributedQueries).toEqual([
      {
        sql: "SELECT region, SUM(amount) FROM orders GROUP BY region",
        limits: { maxRows: 10_000, timeoutMs: 30_000, memoryBytes: 1_048_576 },
      },
    ]);
  });

  it("stores the rows behind a handle that collects like any other", async () => {
    const { client } = await session(DISTRIBUTED);
    const out = jsonOf(await call(client, "atomic_sql", { sql: "SELECT * FROM orders" }));
    const page = jsonOf(await call(client, "atomic_collect_handle", { handle: out.handle, offset: 1, limit: 1 }));
    expect(page.rows).toEqual([{ id: 2, region: "west", amount: 20 }]);
    expect(page.total).toBe(3);
  });

  it("keeps the summary small however deep the plan is", async () => {
    const { deps, client } = await session(DISTRIBUTED);
    deps.sql.stagePlan = Array.from({ length: 200 }, (_, i) => `Stage ${i + 1}: tasks=1, inputs=[], output=Single\n  Exec`).join("\n");
    const result = await call(client, "atomic_sql", { sql: "SELECT 1" });
    const out = jsonOf(result);
    expect(out.distributed.stagePlan).toHaveLength(MAX_SUMMARY_STAGES);
    expect(out.distributed.listTruncated).toBe(true);
    expect(out.distributed.stageCount).toBe(200);
    expect(textOf(result).length).toBeLessThan(10_000);
  });

  it("applies the handle budget like the read-only path", async () => {
    const { client } = await session({ ...DISTRIBUTED, ATOMIC_MCP_HANDLE_MAX_BYTES: "10" });
    const out = jsonOf(await call(client, "atomic_sql", { sql: "SELECT * FROM orders" }));
    expect(out.handle).toBeNull();
    expect(out.previewRows.length).toBeGreaterThan(0);
  });

  it("fails rather than truncates past the row cap, and says how to fix it", async () => {
    const { deps, client } = await session({ ...DISTRIBUTED, ATOMIC_MCP_SQL_MAX_ROWS: "2" });
    const result = await call(client, "atomic_sql", { sql: "SELECT * FROM orders" });
    expect(result.isError).toBe(true);
    expect(textOf(result)).toMatch(/row limit of 2/);
    expect(textOf(result)).toMatch(/LIMIT/);
    expect(deps.sql.distributedQueries).toHaveLength(1);
  });

  it("returns engine failures as tool errors", async () => {
    const { deps, client } = await session(DISTRIBUTED);
    deps.sql.failDistributedWith = { message: "query exceeded its timeout of 30s", kind: "timeout" };
    const result = await call(client, "atomic_sql", { sql: "SELECT * FROM orders" });
    expect(result.isError).toBe(true);
    expect(textOf(result)).toMatch(/timeout/);
  });

  it("sends EXPLAIN, DESCRIBE and SHOW down the read-only path", async () => {
    const { deps, client } = await session(DISTRIBUTED);
    for (const sql of ["EXPLAIN SELECT * FROM orders", "DESCRIBE orders", "SHOW TABLES"]) {
      const out = jsonOf(await call(client, "atomic_sql", { sql }));
      expect(out.path, sql).toBe("read_only");
    }
    expect(deps.sql.distributedQueries).toEqual([]);
  });

  it("rejects hostile statements before the engine sees them", async () => {
    const { deps, client } = await session(DISTRIBUTED);
    for (const sql of [
      "DROP TABLE orders",
      "COPY (SELECT 1) TO '/tmp/x.csv'",
      "INSERT INTO orders VALUES (1, 'a', 1)",
      "SET datafusion.execution.batch_size = 1",
      "SELECT 1; DROP TABLE orders",
      "CREATE EXTERNAL TABLE t STORED AS CSV LOCATION '/etc/passwd'",
    ]) {
      const result = await call(client, "atomic_sql", { sql });
      expect(result.isError, sql).toBe(true);
    }
    expect(deps.sql.distributedQueries).toEqual([]);
    expect(deps.sql.queries).toEqual([]);
  });

  it("still confines source registration to the data roots", async () => {
    const { deps, client } = await session(DISTRIBUTED);
    const result = await call(client, "atomic_register_source", { name: "passwd", path: "/etc/passwd", format: "csv" });
    expect(result.isError).toBe(true);
    expect(deps.sql.tableNames()).toEqual(["orders"]);
  });

  it("describes the distributed path in the tool description", async () => {
    const { client } = await session(DISTRIBUTED);
    const sql = (await client.listTools()).tools.find((t) => t.name === "atomic_sql");
    expect(sql?.description).toMatch(/stages on the cluster/);
  });
});

describe("atomic_explain stages", () => {
  it("returns the stage plan when distributed SQL is on", async () => {
    const { deps, client } = await session(DISTRIBUTED);
    const out = jsonOf(await call(client, "atomic_explain", { sql: "SELECT region FROM orders" }));
    expect(out).toEqual({ stage: "stages", plan: deps.sql.stagePlan });
    expect(deps.sql.stagesExplained).toEqual(["SELECT region FROM orders"]);
    expect(deps.sql.distributedQueries).toEqual([]);
  });

  it("falls back to the physical plan when it is off", async () => {
    const { deps, client } = await session();
    const out = jsonOf(await call(client, "atomic_explain", { sql: "SELECT id FROM orders", stage: "stages" }));
    expect(out.stage).toBe("physical");
    expect(out.plan).toContain("CsvExec");
    expect(out.note).toMatch(/physical plan/);
    expect(deps.sql.stagesExplained).toEqual([]);
  });

  it("keeps the old default when it is off", async () => {
    const { client } = await session();
    const out = jsonOf(await call(client, "atomic_explain", { sql: "SELECT id FROM orders" }));
    expect(out.stage).toBe("optimized");
  });

  it("still explains the other stages when it is on", async () => {
    const { client } = await session(DISTRIBUTED);
    const out = jsonOf(await call(client, "atomic_explain", { sql: "SELECT id FROM orders", stage: "analyzed" }));
    expect(out.stage).toBe("analyzed");
  });

  it("falls back for a statement that does not split into stages", async () => {
    const { deps, client } = await session(DISTRIBUTED);
    const out = jsonOf(await call(client, "atomic_explain", { sql: "EXPLAIN SELECT id FROM orders" }));
    expect(out.stage).toBe("physical");
    expect(out.note).toBeDefined();
    expect(deps.sql.stagesExplained).toEqual([]);
  });

  it("cuts a long plan and says so", async () => {
    const { deps, client } = await session(DISTRIBUTED);
    deps.sql.stagePlan = Array.from({ length: 5000 }, (_, i) => `  Exec${i}: file_groups={1 group}`).join("\n");
    const out = jsonOf(await call(client, "atomic_explain", { sql: "SELECT 1" }));
    expect(out.truncated).toBe(true);
    expect(Buffer.byteLength(out.plan, "utf8")).toBeLessThanOrEqual(MAX_PLAN_BYTES);
  });

  it("is read-only checked", async () => {
    const { deps, client } = await session(DISTRIBUTED);
    for (const sql of ["DROP TABLE orders", "COPY (SELECT 1) TO '/tmp/x'", "SELECT 1; SELECT 2"]) {
      expect((await call(client, "atomic_explain", { sql, stage: "stages" })).isError, sql).toBe(true);
    }
    expect(deps.sql.stagesExplained).toEqual([]);
    expect(deps.sql.explained).toEqual([]);
  });

  it("rejects an unknown stage name", async () => {
    const { client } = await session(DISTRIBUTED);
    const outcome = await call(client, "atomic_explain", { sql: "SELECT 1", stage: "bogus" }).then(
      (r) => r.isError === true,
      () => true,
    );
    expect(outcome).toBe(true);
  });
});

describe("helpers", () => {
  it("routes only queries to stages", () => {
    expect(["SELECT 1", " -- c\n WITH x AS (SELECT 1) SELECT * FROM x", "/* c */ values (1)", "TABLE t"].every(isStageable)).toBe(true);
    expect(["EXPLAIN SELECT 1", "DESCRIBE t", "SHOW TABLES", "", "123"].some(isStageable)).toBe(false);
  });

  it("cuts text on a line boundary within the byte budget", () => {
    expect(boundText("a\nb\nc", 100)).toEqual({ text: "a\nb\nc", truncated: false });
    expect(boundText("aaaa\nbbbb\ncccc", 12)).toEqual({ text: "aaaa\nbbbb", truncated: true });
    const emoji = boundText("😀".repeat(10), 9);
    expect(Buffer.byteLength(emoji.text, "utf8")).toBeLessThanOrEqual(9);
    expect(emoji.truncated).toBe(true);
  });
});
