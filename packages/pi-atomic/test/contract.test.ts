import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { z } from "zod";
import { call, connectInMemory, jsonOf, makeDeps, textOf, type Connected, type TestDeps } from "./helpers/harness";

interface Fixture {
  /** Arguments a well-behaved agent would send. */
  input: (ctx: FixtureContext) => Record<string, unknown>;
  /** Shape of the parsed JSON the tool answers with. */
  output: z.ZodType;
  /** Arguments the input schema must refuse. */
  invalid: Record<string, unknown>[];
}

interface FixtureContext {
  handle: string;
  csv: string;
}

const preview = { previewRows: z.array(z.unknown()), rowCount: z.number().int().nonnegative() };
const columnTypes = z.array(z.object({ column: z.string(), type: z.string() }));

const FIXTURES: Record<string, Fixture> = {
  atomic_register_source: {
    input: ({ csv }) => ({ name: "orders", path: csv, format: "csv" }),
    output: z.object({ success: z.literal(true), table: z.string() }),
    invalid: [{}, { name: "t", path: "/x", format: "xml" }],
  },
  atomic_sql: {
    input: () => ({ sql: "SELECT * FROM orders" }),
    output: z.object({
      handle: z.string(),
      ...preview,
      schema: columnTypes,
      columns: z.array(z.string()),
      truncated: z.boolean(),
      path: z.enum(["read_only", "distributed"]),
    }),
    invalid: [{}, { sql: 42 }],
  },
  atomic_collect_handle: {
    input: ({ handle }) => ({ handle, offset: 0, limit: 2 }),
    output: z.object({ rows: z.array(z.unknown()), offset: z.number(), total: z.number() }),
    invalid: [{}, { handle: "h", limit: 0 }, { handle: "h", limit: 100_000 }, { handle: "h", offset: -1 }],
  },
  atomic_version: {
    input: () => ({}),
    output: z.object({ engine: z.string(), version: z.string(), node: z.string() }),
    invalid: [],
  },
  atomic_explain: {
    input: () => ({ sql: "SELECT id FROM orders", stage: "optimized" }),
    output: z.object({ stage: z.enum(["analyzed", "optimized", "physical", "stages"]), plan: z.string() }),
    invalid: [{}, { sql: "SELECT 1", stage: "bogus" }],
  },
  atomic_plan_tables: {
    input: () => ({ sql: "SELECT id FROM orders" }),
    output: z.object({ tables: z.array(z.string()) }),
    invalid: [{}],
  },
  atomic_estimate_size: {
    input: () => ({ sql: "SELECT id FROM orders" }),
    output: z.object({ rows: z.number().nullable(), bytes: z.number().nullable(), rootOperator: z.string() }),
    invalid: [{}],
  },
  atomic_list_tables: {
    input: () => ({}),
    output: z.object({ tables: z.array(z.string()) }),
    invalid: [],
  },
  atomic_table_schema: {
    input: () => ({ table: "orders" }),
    output: z.object({ table: z.string(), columns: z.array(z.unknown()) }),
    invalid: [{}],
  },
  atomic_query_schema: {
    input: () => ({ sql: "SELECT id FROM orders" }),
    output: z.object({ columns: columnTypes }),
    invalid: [{}],
  },
  atomic_read_head: {
    input: ({ csv }) => ({ path: csv, lines: 2 }),
    output: z.object({ path: z.string(), lines: z.array(z.string()), truncated: z.boolean() }),
    invalid: [{}, { path: "/x", lines: 0 }, { path: "/x", lines: 5000 }],
  },
  word_count: {
    input: () => ({ lines: ["a b a"] }),
    output: z.record(z.string(), z.number()),
    invalid: [{}, { lines: "a b" }],
  },
  count_by: {
    input: ({ handle }) => ({ rows: handle, column: "region" }),
    output: z.record(z.string(), z.number()),
    invalid: [{}, { rows: "h" }],
  },
  atomic_transform: {
    input: ({ handle }) => ({ language: "js", op: "map", source: "row => row", input: handle }),
    output: z.object({
      handle: z.string(),
      ...preview,
      rows_in: z.number().int().nonnegative(),
      rows_out: z.number().int().nonnegative(),
      duration_ms: z.number().nonnegative(),
      dry_run: z.object({ sample_rows: z.number(), rows_in: z.number(), rows_out: z.number(), duration_ms: z.number() }),
    }),
    invalid: [
      {},
      { language: "ruby", op: "map", source: "x", input: "h" },
      { language: "js", op: "sum", source: "x", input: "h" },
      { language: "js", op: "map", source: "x".repeat(70_000), input: "h" },
      { language: "js", op: "map", source: "x", input: 7 },
      { language: "js", op: "map", source: "x", input: "h", extra: true },
    ],
  },
  atomic_define_udf: {
    input: () => ({ name: "double_it", language: "js", source: "a => a * 2", arg_types: ["int64"], return_type: "int64", sample_args: [[2], [3]] }),
    output: z.object({
      registered: z.literal(true),
      name: z.string(),
      language: z.enum(["js", "python"]),
      arg_types: z.array(z.string()),
      return_type: z.string(),
      call: z.string(),
      dry_run: z.object({ sample_calls: z.number().int(), results: z.array(z.unknown()), truncated: z.boolean() }).optional(),
      udfs_defined: z.number().int().positive(),
      udfs_max: z.number().int().positive(),
    }),
    invalid: [
      {},
      { name: "Bad Name", language: "js", source: "a => a", arg_types: ["int64"], return_type: "int64" },
      { name: "f", language: "ruby", source: "a => a", arg_types: ["int64"], return_type: "int64" },
      { name: "f", language: "js", source: "a => a", arg_types: [], return_type: "int64" },
      { name: "f", language: "js", source: "x".repeat(70_000), arg_types: ["int64"], return_type: "int64" },
      { name: "f", language: "js", source: "a => a", arg_types: ["int64"], return_type: "int64", extra: true },
    ],
  },
  atomic_reduce_by_key: {
    input: ({ handle }) => ({ rows: handle, key: "region", op: "sum", value: "amount" }),
    output: z.object({ handle: z.string(), ...preview }),
    invalid: [{}, { rows: "h", key: "k", op: "median" }],
  },
  atomic_join: {
    input: ({ handle }) => ({ left: handle, right: handle, leftKey: "id", rightKey: "id", how: "inner" }),
    output: z.object({ handle: z.string(), ...preview }),
    invalid: [{}, { left: "h", right: "h", leftKey: "a", rightKey: "b", how: "cross" }],
  },
};

let deps: TestDeps;
let connected: Connected;
let context: FixtureContext;

beforeAll(async () => {
  deps = makeDeps();
  const csv = join(deps.root, "orders.csv");
  writeFileSync(csv, "id,region,amount\n1,east,10\n2,west,20\n3,east,30\n");
  connected = await connectInMemory(deps);
  const registered = await call(connected.client, "atomic_register_source", { name: "orders", path: csv, format: "csv" });
  expect(registered.isError).toBeFalsy();
  const sql = jsonOf(await call(connected.client, "atomic_sql", { sql: "SELECT * FROM orders" }));
  context = { handle: sql.handle, csv };
});

afterAll(async () => {
  await connected.close();
});

describe("tool contracts with distributed SQL on", () => {
  it("snapshots the descriptions and schemas that change", async () => {
    const distributed = makeDeps({
      ATOMIC_MCP_CLUSTER: JSON.stringify({ driver: "10.0.0.5", workers: ["atomic@10.0.0.6:10001"], token: "t".repeat(24) }),
      ATOMIC_MCP_SQL_DISTRIBUTED: "1",
    });
    const session = await connectInMemory(distributed);
    const tools = (await session.client.listTools()).tools
      .filter((t) => t.name === "atomic_sql" || t.name === "atomic_explain")
      .map((t) => ({ name: t.name, description: t.description, inputSchema: t.inputSchema }))
      .sort((a, b) => a.name.localeCompare(b.name));
    await session.close();
    expect(tools).toMatchSnapshot();
  });
});

describe("tool contracts", () => {
  it("has a fixture for every registered tool and no stale ones", async () => {
    const names = (await connected.client.listTools()).tools.map((t) => t.name).sort();
    expect(names).toEqual(Object.keys(FIXTURES).sort());
  });

  it("snapshots tool names, descriptions and input schemas", async () => {
    const tools = (await connected.client.listTools()).tools
      .map((t) => ({ name: t.name, description: t.description, inputSchema: t.inputSchema }))
      .sort((a, b) => a.name.localeCompare(b.name));
    expect(tools).toMatchSnapshot();
  });

  describe.each(Object.entries(FIXTURES))("%s", (name, fixture) => {
    it("answers valid input with the documented shape", async () => {
      const result = await call(connected.client, name, fixture.input(context));
      expect(result.isError, textOf(result)).toBeFalsy();
      const parsed = fixture.output.safeParse(jsonOf(result));
      expect(parsed.success, JSON.stringify(parsed.error?.issues)).toBe(true);
    });

    it.each(fixture.invalid.map((args, i) => [i, args] as const))("rejects invalid input #%i", async (_i, args) => {
      const outcome = await call(connected.client, name, args).then(
        (r) => ({ rejected: r.isError === true }),
        () => ({ rejected: true }),
      );
      expect(outcome.rejected).toBe(true);
    });
  });
});
