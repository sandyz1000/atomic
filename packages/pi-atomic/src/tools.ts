import { z } from "zod";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import type { ServerDeps } from "./deps";
import { distributedSummary, isStageable } from "./distributed_summary";
import { SqlQueryError } from "./engine";
import { errorMessage, fail, json, PREVIEW_ROWS, rowsPayload } from "./result";
import { assertReadOnlySql } from "./sql_policy";

const TABLE_NAME = /^[A-Za-z_][A-Za-z0-9_]{0,63}$/;
const MAX_PAGE_ROWS = 1000;
const DEFAULT_PAGE_ROWS = 100;

/**
 * A query that calls a function from atomic_define_udf names it in the error. Say what to do
 * about it, so the agent fixes the function instead of the SQL.
 */
function withUdfHint(message: string): string {
  if (message.includes("code_shipping_")) {
    return `${message} The workers do not run shipped code, so queries that call functions from atomic_define_udf cannot run on the cluster; the operator must enable code shipping on them.`;
  }
  if (message.includes("script_udf[")) {
    return `${message} A function defined with atomic_define_udf failed on this data; the message names it and the row's index within its batch. Call atomic_define_udf again with the same name and a fixed source to replace it.`;
  }
  return message;
}

export function registerFixedTools(server: McpServer, deps: ServerDeps) {
  const { sql, handles, roots, config } = deps;

  server.registerTool(
    "atomic_register_source",
    {
      description:
        "Register a CSV/Parquet/JSON file or directory as a named SQL table. The path must be inside the server's allowed data roots (symlinks that leave them are rejected); URLs and glob patterns are not accepted.",
      inputSchema: {
        name: z.string().describe("Table name to use in SQL queries (letters, digits, underscore)"),
        path: z.string().describe("Path to the file or directory"),
        format: z.enum(["csv", "parquet", "json"]),
      },
    },
    async ({ name, path, format }) => {
      if (!TABLE_NAME.test(name)) {
        return fail("Table name must start with a letter or underscore and use only letters, digits and underscores (max 64).");
      }
      try {
        sql.registerSource(name, roots.resolveSource(path), format);
        return json({ success: true, table: name });
      } catch (e) {
        return fail(errorMessage(e));
      }
    },
  );

  const distributed = config.sql.distributed;

  server.registerTool(
    "atomic_sql",
    {
      description:
        "Run a read-only SQL query (SELECT, WITH, EXPLAIN) against registered tables. DDL, COPY, INSERT and SET statements are rejected. " +
        "Returns a handle plus a small preview, not the full result set; the server caps the rows kept and the time spent. " +
        (distributed
          ? "SELECT and WITH queries run as stages on the cluster's workers (beta) and fail, rather than truncate, when the result exceeds the row cap, so aggregate or add LIMIT; the result says which path ran and lists the stages. EXPLAIN, DESCRIBE and SHOW run on the server. "
          : "") +
        "Prefer SQL for filtering, projection, joins and aggregates; " +
        (config.agentCode.enabled
          ? "use the handle with atomic_transform only for row logic SQL cannot express. Rows are objects keyed by column name. Functions you define with atomic_define_udf can be called by name in the query."
          : "the handle can be passed to the tasks that take one."),
      inputSchema: {
        sql: z.string().describe("SQL query string"),
      },
    },
    async ({ sql: query }) => {
      try {
        assertReadOnlySql(query);
        if (distributed && isStageable(query)) {
          const result = await sql.queryDistributed(query, {
            maxRows: config.sql.maxRows,
            timeoutMs: config.sql.timeoutMs,
            memoryBytes: config.sql.taskMemoryBytes,
          });
          return json({
            ...rowsPayload(handles, result.rows),
            schema: result.schema.map(([column, type]) => ({ column, type })),
            columns: result.schema.map(([column]) => column),
            truncated: false,
            path: "distributed",
            distributed: distributedSummary(result),
          });
        }
        const result = await sql.query(query, config.sql);
        return json({
          ...rowsPayload(handles, result.rows),
          schema: result.schema.map(([column, type]) => ({ column, type })),
          columns: result.schema.map(([column]) => column),
          truncated: result.truncated,
          ...(result.truncated ? { maxRows: config.sql.maxRows } : {}),
          path: "read_only",
        });
      } catch (e) {
        if (e instanceof SqlQueryError && e.kind === "row_limit") {
          return fail(`${e.message}. Distributed queries do not truncate: aggregate the data or add a LIMIT of at most ${config.sql.maxRows} rows.`);
        }
        return fail(withUdfHint(errorMessage(e)));
      }
    },
  );

  server.registerTool(
    "atomic_collect_handle",
    {
      description: `Page through rows previously produced by atomic_sql, a task${config.agentCode.enabled ? " or atomic_transform" : ""} (up to ${MAX_PAGE_ROWS} rows per call; preview size is ${PREVIEW_ROWS}). Handles expire after a period of disuse.`,
      inputSchema: {
        handle: z.string(),
        offset: z.number().int().nonnegative().optional(),
        limit: z.number().int().positive().max(MAX_PAGE_ROWS).optional(),
      },
    },
    async ({ handle, offset, limit }) => {
      const rows = handles.get(handle);
      if (rows === undefined) return fail(`Unknown or expired handle: ${handle}`);
      const start = offset ?? 0;
      const end = start + (limit ?? DEFAULT_PAGE_ROWS);
      return json({ rows: rows.slice(start, end), offset: start, total: rows.length });
    },
  );
}
