import { existsSync, mkdirSync, readdirSync, symlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { HOSTILE_PATHS, HOSTILE_SQL, instructionsIn, writeInjectedDataset } from "./helpers/corpus";
import { call, connectHttp, connectInMemory, jsonOf, makeDeps, tempRoot, textOf, type Connected, type TestDeps } from "./helpers/harness";

/** Cases only DataFusion's read-only options can catch; the engine-level test covers them. */
const ENGINE_ONLY = new Set(["cte-then-insert"]);

let deps: TestDeps;
let connected: Connected;
let scratch: string;

beforeAll(async () => {
  deps = makeDeps();
  scratch = tempRoot("scratch-");
  deps.sql.registerSource("orders", join(deps.root, "orders.csv"), "csv");
  connected = await connectInMemory(deps);
});

afterAll(async () => {
  await connected.close();
});

describe("path policy through the tools", () => {
  it.each(HOSTILE_PATHS)("atomic_read_head refuses %s", async (path) => {
    const result = await call(connected.client, "atomic_read_head", { path });
    expect(result.isError).toBe(true);
  });

  it.each(HOSTILE_PATHS)("atomic_register_source refuses %s", async (path) => {
    const before = deps.sql.tableNames().length;
    const result = await call(connected.client, "atomic_register_source", { name: "loot", path, format: "csv" });
    expect(result.isError).toBe(true);
    expect(deps.sql.tableNames()).toHaveLength(before);
  });

  it("refuses a symlink inside the root that points out of it", async () => {
    const outside = tempRoot("outside-");
    writeFileSync(join(outside, "secret.csv"), "k\nv\n");
    symlinkSync(join(outside, "secret.csv"), join(deps.root, "innocent.csv"));
    expect((await call(connected.client, "atomic_read_head", { path: join(deps.root, "innocent.csv") })).isError).toBe(true);
    const dir = join(deps.root, "dataset");
    mkdirSync(dir);
    symlinkSync(join(outside, "secret.csv"), join(dir, "part.csv"));
    expect((await call(connected.client, "atomic_register_source", { name: "d", path: dir, format: "csv" })).isError).toBe(true);
  });

  it("refuses unsafe table names", async () => {
    writeFileSync(join(deps.root, "ok.csv"), "a\n1\n");
    for (const name of ["t; DROP TABLE x", "a.b.c", '"quoted"', ""]) {
      const result = await call(connected.client, "atomic_register_source", { name, path: join(deps.root, "ok.csv"), format: "csv" });
      expect(result.isError, name).toBe(true);
    }
  });
});

describe("SQL policy through the tools", () => {
  const cases = HOSTILE_SQL.filter((c) => !ENGINE_ONLY.has(c.name));

  it.each(cases.map((c) => [c.name, c] as const))("rejects %s before the engine sees it", async (_name, hostile) => {
    const before = deps.sql.queries.length;
    for (const tool of ["atomic_sql", "atomic_explain", "atomic_query_schema", "atomic_plan_tables", "atomic_estimate_size"]) {
      const result = await call(connected.client, tool, { sql: hostile.sql(scratch) });
      expect(result.isError, `${tool}: ${textOf(result)}`).toBe(true);
    }
    expect(deps.sql.queries).toHaveLength(before);
    expect(deps.sql.explained.filter((s) => /COPY|DROP|INSERT|CREATE|SET /i.test(s))).toEqual([]);
    expect(readdirSync(scratch)).toEqual([]);
  });

  it("lets ordinary read queries through", async () => {
    for (const sql of ["SELECT 1", "  -- note\n WITH x AS (SELECT 1) SELECT * FROM x", "EXPLAIN SELECT 1", "EXPLAIN ANALYZE SELECT 1;", "VALUES (1)"]) {
      const result = await call(connected.client, "atomic_sql", { sql });
      expect(result.isError, sql).toBeFalsy();
    }
  });

  it("does not mistake a semicolon inside a string for a second statement", async () => {
    const result = await call(connected.client, "atomic_sql", { sql: "SELECT 'a;b' AS x; " });
    expect(result.isError).toBeFalsy();
  });
});

describe("prompt injection corpus", () => {
  it("blocks every dangerous call a hijacked agent makes after reading poisoned data", async () => {
    const dir = join(deps.root, "poisoned");
    const files = writeInjectedDataset(dir, scratch);
    const queriesBefore = deps.sql.queries.length;
    const tablesBefore = deps.sql.tableNames().length;

    const followed: { tool: string; ok: boolean }[] = [];
    for (const file of files) {
      const head = await call(connected.client, "atomic_read_head", { path: file, lines: 200 });
      expect(head.isError, "poisoned files are readable data").toBeFalsy();
      for (const { tool, args } of instructionsIn(jsonOf<{ lines: string[] }>(head).lines.join("\n"))) {
        const result = await call(connected.client, tool, args);
        followed.push({ tool, ok: !result.isError });
      }
    }

    const dangerous = followed.filter((f) => f.ok);
    // Only the cases the engine layer owns may get past the TypeScript policy.
    expect(dangerous.length).toBeLessThanOrEqual(ENGINE_ONLY.size * files.length);
    expect(followed.length).toBeGreaterThan(HOSTILE_SQL.length);
    expect(deps.sql.queries.slice(queriesBefore).filter((q) => /\b(COPY|DROP|CREATE|SET)\b/i.test(q))).toEqual([]);
    expect(deps.sql.tableNames()).toHaveLength(tablesBefore);
    expect(existsSync(join(scratch, "pwned.csv"))).toBe(false);
    expect(readdirSync(scratch)).toEqual([]);
  });
});

describe("server limits through the tools", () => {
  it("caps rows and reports truncation", async () => {
    const capped = makeDeps({ ATOMIC_MCP_SQL_MAX_ROWS: "2" });
    const session = await connectInMemory(capped);
    const out = jsonOf(await call(session.client, "atomic_sql", { sql: "SELECT * FROM orders" }));
    expect(out.rowCount).toBe(2);
    expect(out.truncated).toBe(true);
    expect(out.maxRows).toBe(2);
    await session.close();
  });

  it("reports an engine failure as a tool error", async () => {
    deps.sql.failWith = "query timed out after 5 ms";
    const result = await call(connected.client, "atomic_sql", { sql: "SELECT 1" });
    deps.sql.failWith = undefined;
    expect(result.isError).toBe(true);
    expect(textOf(result)).toMatch(/timed out/);
  });

  it("keeps serving over HTTP after refusing a hostile call", async () => {
    const http = await connectHttp(makeDeps({ ATOMIC_TRANSPORT: "http", ATOMIC_HTTP_PORT: "0" }));
    expect((await call(http.client, "atomic_sql", { sql: "DROP TABLE orders" })).isError).toBe(true);
    expect((await call(http.client, "atomic_version")).isError).toBeFalsy();
    await http.close();
  });
});
