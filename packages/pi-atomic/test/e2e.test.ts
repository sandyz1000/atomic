import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { call, connectHttp, connectInMemory, jsonOf, makeDeps, type Connected, type TestDeps } from "./helpers/harness";

/** One scripted agent session: discover a file, register it, query, chain tasks, page results. */
async function scriptedSession(client: Connected["client"], deps: TestDeps) {
  const csv = join(deps.root, "orders.csv");
  writeFileSync(csv, "id,region,amount\n1,east,10\n2,west,20\n3,east,30\n");

  const head = jsonOf(await call(client, "atomic_read_head", { path: csv, lines: 2 }));
  expect(head.lines).toEqual(["id,region,amount", "1,east,10"]);

  const registered = await call(client, "atomic_register_source", { name: "orders", path: csv, format: "csv" });
  expect(registered.isError).toBeFalsy();
  expect(jsonOf(await call(client, "atomic_list_tables")).tables).toEqual(["orders"]);

  const sql = jsonOf(await call(client, "atomic_sql", { sql: "SELECT * FROM orders" }));
  expect(sql.rowCount).toBe(3);
  expect(sql.columns).toEqual(["id", "region", "amount"]);

  const counts = jsonOf(await call(client, "count_by", { rows: sql.handle, column: "region" }));
  expect(counts).toEqual({ east: 2, west: 1 });

  const reduced = jsonOf(await call(client, "atomic_reduce_by_key", { rows: sql.handle, key: "region", op: "sum", value: "amount" }));
  expect(reduced.rowCount).toBe(2);
  const reducedRows = jsonOf(await call(client, "atomic_collect_handle", { handle: reduced.handle }));
  expect(Object.fromEntries(reducedRows.rows.map((r: any) => [r.key, r.value]))).toEqual({ east: 40, west: 20 });

  const joined = jsonOf(await call(client, "atomic_join", { left: sql.handle, right: reduced.handle, leftKey: "region", rightKey: "key" }));
  expect(joined.rowCount).toBe(3);
  expect(joined.previewRows[0]).toMatchObject({ id: 1, region: "east", key: "east", value: 40 });

  const page = jsonOf(await call(client, "atomic_collect_handle", { handle: sql.handle, offset: 1, limit: 1 }));
  expect(page.rows).toHaveLength(1);
  expect(page.total).toBe(3);

  const missing = await call(client, "count_by", { rows: "no-such-handle", column: "region" });
  expect(missing.isError).toBe(true);
}

describe("end to end", () => {
  it("runs a scripted session over the in-memory transport", async () => {
    const deps = makeDeps();
    const session = await connectInMemory(deps);
    await scriptedSession(session.client, deps);
    await session.close();
  });

  it("runs the same session over HTTP", async () => {
    const deps = makeDeps({ ATOMIC_TRANSPORT: "http", ATOMIC_HTTP_PORT: "0" });
    const session = await connectHttp(deps);
    await scriptedSession(session.client, deps);
    await session.close();
  });

  it("reports an evicted handle as expired", async () => {
    const deps = makeDeps({ ATOMIC_MCP_HANDLE_MAX_BYTES: "300" });
    const session = await connectInMemory(deps);
    deps.sql.rows = Array.from({ length: 4 }, (_, i) => ({ id: i, pad: "x".repeat(40) }));
    const first = jsonOf(await call(session.client, "atomic_sql", { sql: "SELECT 1" }));
    const second = jsonOf(await call(session.client, "atomic_sql", { sql: "SELECT 2" }));
    expect((await call(session.client, "atomic_collect_handle", { handle: first.handle })).isError).toBe(true);
    expect((await call(session.client, "atomic_collect_handle", { handle: second.handle })).isError).toBeFalsy();
    await session.close();
  });

  it("gives no handle when a result exceeds the whole budget", async () => {
    const deps = makeDeps({ ATOMIC_MCP_HANDLE_MAX_BYTES: "10" });
    const session = await connectInMemory(deps);
    const out = jsonOf(await call(session.client, "atomic_sql", { sql: "SELECT 1" }));
    expect(out.handle).toBeNull();
    expect(out.previewRows.length).toBeGreaterThan(0);
    await session.close();
  });
});

describe("concurrent sessions", () => {
  it("does not let a slow query in one session delay another", async () => {
    const deps = makeDeps({ ATOMIC_TRANSPORT: "http", ATOMIC_HTTP_PORT: "0" });
    deps.sql.queryDelayMs = 600;
    const slow = await connectHttp(deps);
    const quick = await connectHttp(deps);

    const slowCall = call(slow.client, "atomic_sql", { sql: "SELECT 1" });
    const started = Date.now();
    await call(quick.client, "atomic_version");
    await call(quick.client, "atomic_list_tables");
    expect(Date.now() - started).toBeLessThan(300);
    expect((await slowCall).isError).toBeFalsy();

    await slow.close();
    await quick.close();
  });

  it("runs two slow tasks in parallel sessions without serializing the server", async () => {
    const deps = makeDeps({ ATOMIC_TRANSPORT: "http", ATOMIC_HTTP_PORT: "0" });
    deps.tasks.delayMs = 400;
    const a = await connectHttp(deps);
    const b = await connectHttp(deps);
    const started = Date.now();
    const results = await Promise.all([
      call(a.client, "word_count", { lines: ["x y"] }),
      call(b.client, "word_count", { lines: ["x y"] }),
    ]);
    expect(Date.now() - started).toBeLessThan(750);
    expect(results.every((r) => !r.isError)).toBe(true);
    await a.close();
    await b.close();
  });
});
