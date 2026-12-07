import { z } from "zod";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import type { ServerDeps } from "./deps";
import { boundText, isStageable, MAX_PLAN_BYTES } from "./distributed_summary";
import type { PlanRow } from "./engine";
import { errorMessage, fail, json } from "./result";
import { assertReadOnlySql } from "./sql_policy";

const MAX_HEAD_LINES = 200;
const MAX_HEAD_BYTES = 64 * 1024;

/**
 * DataFusion collapses a stage whose plan matches the previous one to this sentinel,
 * so the text has to be carried forward before a stage can be read.
 */
const SAME_AS_ABOVE = "SAME TEXT AS ABOVE";

/** DataFusion reports "Absent" or "Exact(n)"/"Inexact(n)"; only the number is useful to a caller. */
function parseStatValue(raw: string): number | null {
  const match = /\((\d+)\)/.exec(raw);
  return match ? Number(match[1]) : null;
}

export function registerIntrospectTools(server: McpServer, deps: ServerDeps) {
  const { sql, roots, config } = deps;

  function verbosePlan(query: string): PlanRow[] {
    assertReadOnlySql(query);
    let last = "";
    return sql.explain(query).map((row) => {
      if (row.plan.trim() === SAME_AS_ABOVE) return { plan_type: row.plan_type, plan: last };
      last = row.plan;
      return row;
    });
  }

  /** Table names reach SQL as text, so they are checked against the registry rather than interpolated blind. */
  function registeredTable(name: string): string | undefined {
    return sql.tableNames().includes(name) ? name : undefined;
  }

  server.registerTool(
    "atomic_version",
    {
      description: "Version of the Atomic engine binding loaded by this server.",
      inputSchema: {},
    },
    async () => json({ engine: "@atomic-compute/js", version: sql.version(), node: process.version }),
  );

  server.registerTool(
    "atomic_explain",
    {
      description:
        "Return a query's plan without executing it. `analyzed` is the resolved logical plan, `optimized` the plan after the optimizer, `physical` the execution plan, " +
        "`stages` the distributed stage plan (each stage's task count, inputs, output partitioning and operators). " +
        (config.sql.distributed
          ? "The default is `stages`, the plan atomic_sql runs on the cluster. "
          : "Distributed SQL is off on this server, so `stages` falls back to the physical plan. ") +
        `Plan text is cut at ${MAX_PLAN_BYTES / 1024} KiB.`,
      inputSchema: {
        sql: z.string().describe("SQL query to explain"),
        stage: z.enum(["analyzed", "optimized", "physical", "stages"]).optional(),
      },
    },
    async ({ sql: query, stage }) => {
      try {
        assertReadOnlySql(query);
        const distributed = config.sql.distributed;
        const asked = stage ?? (distributed ? "stages" : "optimized");
        if (asked === "stages" && distributed && isStageable(query)) {
          const bounded = boundText(sql.explainStages(query), MAX_PLAN_BYTES);
          return json({ stage: "stages", plan: bounded.text, ...(bounded.truncated ? { truncated: true } : {}) });
        }
        // Not distributed, or a statement that does not split into stages (EXPLAIN, DESCRIBE).
        const effective = asked === "stages" ? "physical" : asked;
        const rows = verbosePlan(query);
        const wanted =
          effective === "analyzed" ? "analyzed_logical_plan" : effective === "optimized" ? "logical_plan" : "physical_plan";
        const found = rows.find((r) => r.plan_type === wanted);
        if (!found) return fail(`Plan stage '${wanted}' not produced. Stages seen: ${rows.map((r) => r.plan_type).join(", ")}`);
        const bounded = boundText(found.plan, MAX_PLAN_BYTES);
        return json({
          stage: effective,
          plan: bounded.text,
          ...(bounded.truncated ? { truncated: true } : {}),
          ...(asked === "stages" ? { note: "Showing the physical plan: this query does not run as distributed stages." } : {}),
        });
      } catch (e) {
        return fail(errorMessage(e));
      }
    },
  );

  server.registerTool(
    "atomic_plan_tables",
    {
      description: "List the tables a query reads, extracted from its logical plan.",
      inputSchema: {
        sql: z.string().describe("SQL query to inspect"),
      },
    },
    async ({ sql: query }) => {
      try {
        const plan = verbosePlan(query).find((r) => r.plan_type === "logical_plan")?.plan ?? "";
        const tables = [...new Set([...plan.matchAll(/TableScan:\s*(\S+)/g)].map((m) => m[1]))];
        return json({ tables });
      } catch (e) {
        return fail(errorMessage(e));
      }
    },
  );

  server.registerTool(
    "atomic_estimate_size",
    {
      description:
        "Estimate a query's result rows/bytes from the physical plan's statistics, without running it. " +
        "Statistics come from source metadata: Parquet reports a row estimate, CSV/JSON report null " +
        "(null means unavailable, not zero).",
      inputSchema: {
        sql: z.string().describe("SQL query to estimate"),
      },
    },
    async ({ sql: query }) => {
      try {
        const plan = verbosePlan(query).find((r) => r.plan_type === "physical_plan_with_stats")?.plan;
        if (plan === undefined) return fail("Physical plan with statistics was not produced for this query.");
        const root = plan.split("\n")[0] ?? "";
        const stats = root.slice(root.indexOf("statistics="));
        const rowsStat = /Rows=([^,\]]+)/.exec(stats)?.[1] ?? "Absent";
        const bytesStat = /Bytes=([^,\]]+)/.exec(stats)?.[1] ?? "Absent";
        return json({
          rows: parseStatValue(rowsStat),
          bytes: parseStatValue(bytesStat),
          rootOperator: root.split(", statistics=")[0],
        });
      } catch (e) {
        return fail(errorMessage(e));
      }
    },
  );

  server.registerTool(
    "atomic_list_tables",
    {
      description: "List the tables registered in this server's SQL context.",
      inputSchema: {},
    },
    async () => json({ tables: sql.tableNames() }),
  );

  server.registerTool(
    "atomic_table_schema",
    {
      description: "Column names, types, and nullability for a registered table.",
      inputSchema: {
        table: z.string().describe("Registered table name"),
      },
    },
    async ({ table }) => {
      if (registeredTable(table) === undefined) {
        return fail(`Unknown table '${table}'. Registered: ${sql.tableNames().join(", ") || "(none)"}`);
      }
      try {
        return json({ table, columns: sql.describe(table) });
      } catch (e) {
        return fail(errorMessage(e));
      }
    },
  );

  server.registerTool(
    "atomic_query_schema",
    {
      description: "Column names and types a query would return, resolved without executing it.",
      inputSchema: {
        sql: z.string().describe("SQL query to describe"),
      },
    },
    async ({ sql: query }) => {
      try {
        assertReadOnlySql(query);
        return json({ columns: sql.queryColumns(query).map(([column, type]) => ({ column, type })) });
      } catch (e) {
        return fail(errorMessage(e));
      }
    },
  );

  server.registerTool(
    "atomic_read_head",
    {
      description:
        `Read the first lines of a local file, to discover a data source's format before registering it. Reads at most ${MAX_HEAD_LINES} lines / ${MAX_HEAD_BYTES / 1024} KiB, ` +
        "and only from files inside the server's allowed data roots.",
      inputSchema: {
        path: z.string().describe("Path to the file"),
        lines: z.number().int().positive().max(MAX_HEAD_LINES).default(20),
      },
    },
    async ({ path, lines }) => {
      try {
        return json(roots.readHead(path, lines, MAX_HEAD_BYTES));
      } catch (e) {
        return fail(errorMessage(e));
      }
    },
  );
}
