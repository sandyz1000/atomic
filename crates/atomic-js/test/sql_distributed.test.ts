/**
 * Distributed SQL tests for atomic-js, run in local mode: a context without workers runs the
 * staged plan in this process (`placement: "driver"`). A real cluster needs workers built from
 * the same binary as the addon, which the Rust integration suite covers
 * (`tests/test_sql_cluster.rs`).
 *
 * Prerequisites: build the native module first (`npm run build:debug`).
 */
import { describe, it, expect, beforeAll } from "vitest";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

let SqlContext: typeof import("..").SqlContext;
let Context: typeof import("..").Context;
let moduleLoaded = false;

beforeAll(() => {
  try {
    const m = require("..");
    SqlContext = m.SqlContext;
    Context = m.Context;
    moduleLoaded = true;
  } catch {
    // Module not built yet: skip every test.
  }
});

function writeCsv(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "atomic-sql-dist-"));
  const file = path.join(dir, "data.csv");
  const rows = ["id,region,amount"];
  for (let i = 1; i <= 100; i++) rows.push(`${i},${i % 2 === 0 ? "east" : "west"},${i * 10}`);
  fs.writeFileSync(file, rows.join("\n") + "\n");
  return file;
}

function makeCtx() {
  const ctx = new SqlContext();
  ctx.registerCsv("orders", writeCsv());
  return ctx;
}

async function rejection(promise: Promise<unknown>): Promise<Error & { kind?: string; code?: string }> {
  try {
    await promise;
  } catch (e) {
    return e as Error & { kind?: string; code?: string };
  }
  throw new Error("expected the promise to reject");
}

describe("sqlDistributed", () => {
  it("returns rows, schema, plan and placement", async () => {
    if (!moduleLoaded) return;
    const result = await makeCtx().sqlDistributed(
      "SELECT region, SUM(amount) AS total, COUNT(*) AS n FROM orders GROUP BY region ORDER BY region",
    );
    expect(result.rows).toEqual([
      { region: "east", total: 25500, n: 50 },
      { region: "west", total: 25000, n: 50 },
    ]);
    expect(result.rowCount).toBe(2);
    expect(result.schema.map(([name]) => name)).toEqual(["region", "total", "n"]);
    expect(result.placement).toBe("driver");
    expect(result.plan).toContain("Stage 1");
    expect(result.stages).toEqual([]);
  });

  it("matches the existing read path", async () => {
    if (!moduleLoaded) return;
    const ctx = makeCtx();
    const sql = "SELECT id, amount FROM orders WHERE amount > 500 ORDER BY id";
    const distributed = await ctx.sqlDistributed(sql);
    const readOnly = await ctx.queryReadOnly(sql, 1000, 10_000);
    expect(distributed.rows).toEqual(readOnly.rows);
    expect(distributed.schema).toEqual(readOnly.schema);
  });

  it("works with a compute Context", async () => {
    if (!moduleLoaded) return;
    const ctx = new SqlContext(new Context());
    ctx.registerCsv("orders", writeCsv());
    const result = await ctx.sqlDistributed("SELECT COUNT(*) AS n FROM orders");
    expect(result.rows).toEqual([{ n: 100 }]);
    expect(result.placement).toBe("driver");
  });

  it("does not block the event loop", async () => {
    if (!moduleLoaded) return;
    const pending = makeCtx().sqlDistributed("SELECT COUNT(*) AS n FROM orders");
    let ticked = false;
    setImmediate(() => {
      ticked = true;
    });
    await pending;
    expect(ticked).toBe(true);
  });
});

describe("sqlDistributed limits and errors", () => {
  it("fails past maxRows with kind row_limit, never truncating", async () => {
    if (!moduleLoaded) return;
    const error = await rejection(makeCtx().sqlDistributed("SELECT id FROM orders", { maxRows: 10 }));
    expect(error.kind).toBe("row_limit");
    expect(error.code).toBe("ATOMIC_SQL_ROW_LIMIT");
    expect(error.message).toMatch(/row limit/);
  });

  it("allows a result exactly at maxRows", async () => {
    if (!moduleLoaded) return;
    const result = await makeCtx().sqlDistributed("SELECT id FROM orders ORDER BY id LIMIT 10", { maxRows: 10 });
    expect(result.rowCount).toBe(10);
  });

  it("fails with kind timeout once timeoutMs elapses", async () => {
    if (!moduleLoaded) return;
    const started = Date.now();
    const error = await rejection(
      new SqlContext().sqlDistributed("SELECT sum(value) FROM generate_series(1, 50000000000)", { timeoutMs: 200 }),
    );
    expect(error.kind).toBe("timeout");
    expect(Date.now() - started).toBeLessThan(10_000);
  });

  it("fails with kind memory_limit when the pool is too small", async () => {
    if (!moduleLoaded) return;
    const error = await rejection(
      new SqlContext().sqlDistributed("SELECT value FROM generate_series(1, 2000000) ORDER BY value DESC", {
        memoryBytes: 16 * 1024,
      }),
    );
    expect(error.kind).toBe("memory_limit");
  });

  it("rejects non-positive limits before running anything", () => {
    if (!moduleLoaded) return;
    const ctx = makeCtx();
    expect(() => ctx.sqlDistributed("SELECT 1", { maxRows: 0 })).toThrow(/maxRows/);
    expect(() => ctx.sqlDistributed("SELECT 1", { timeoutMs: -5 })).toThrow(/timeoutMs/);
  });

  it("gives other failures kind sql", async () => {
    if (!moduleLoaded) return;
    const error = await rejection(makeCtx().sqlDistributed("SELECT * FROM missing_table"));
    expect(error.kind).toBe("sql");
  });
});

describe("sqlDistributed read-only policy", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "atomic-sql-dist-out-"));
  const statements = [
    "CREATE TABLE copy_of AS SELECT * FROM orders",
    "DROP TABLE orders",
    "INSERT INTO orders VALUES (1, 'x', 1)",
    `COPY (SELECT 1) TO '${path.join(dir, "out.csv")}'`,
    "SET datafusion.execution.batch_size = 1",
    "CREATE EXTERNAL TABLE ext STORED AS CSV LOCATION '/etc/passwd'",
  ];

  it.each(statements)("rejects %s with kind not_allowed", async (statement) => {
    if (!moduleLoaded) return;
    const ctx = makeCtx();
    const error = await rejection(ctx.sqlDistributed(statement));
    expect(error.kind).toBe("not_allowed");
    expect(() => ctx.explainStages(statement)).toThrow();
    expect(ctx.tableNames()).toEqual(["orders"]);
    expect(fs.readdirSync(dir)).toEqual([]);
  });
});

describe("explainStages", () => {
  it("describes the stage plan without running it", () => {
    if (!moduleLoaded) return;
    const plan = makeCtx().explainStages("SELECT region, SUM(amount) FROM orders GROUP BY region");
    expect(plan).toContain("Stage 1");
    expect(plan).toContain("mode=Partial");
  });
});
