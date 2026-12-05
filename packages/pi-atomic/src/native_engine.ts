import { existsSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import type { SqlContext } from "@atomic-compute/js";
import { limitsJson } from "./native_code_engine";
import {
  SqlQueryError,
  type DistributedLimits,
  type DistributedResult,
  type CodeError,
  type CodeLimits,
  type PlanRow,
  type QueryLimits,
  type QueryResult,
  type ScriptUdfDeclaration,
  type ScriptUdfSignature,
  type SourceFormat,
  type SqlEngine,
  type SqlErrorKind,
  type UdfOutcome,
} from "./engine";

const SCRIPT_UDF_KINDS = new Set(["script_udf", "code_shipping_disabled"]);

/** The engine's structured error carried by a rejected UDF call, or `undefined` for any other failure. */
function scriptUdfError(e: unknown): CodeError | undefined {
  const err = e as { kind?: unknown; scriptKind?: unknown; line?: unknown; column?: unknown; rowIndex?: unknown; message?: unknown };
  if (typeof err?.kind !== "string" || !SCRIPT_UDF_KINDS.has(err.kind)) return undefined;
  const num = (v: unknown) => (typeof v === "number" ? v : null);
  return {
    kind: typeof err.scriptKind === "string" ? err.scriptKind : err.kind,
    message: typeof err.message === "string" ? err.message : String(e),
    line: num(err.line),
    column: num(err.column),
    rowIndex: num(err.rowIndex),
  };
}

function bindingDeclaration(d: ScriptUdfDeclaration) {
  return { name: d.name, language: d.language, source: d.source, argTypes: d.argTypes, returnType: d.returnType };
}

/** The binding's `exports` map blocks the `./package.json` subpath, so walk up from the resolved entry. */
export function engineVersion(): string {
  let dir = dirname(require.resolve("@atomic-compute/js"));
  for (let depth = 0; depth < 4; depth++) {
    const candidate = join(dir, "package.json");
    if (existsSync(candidate)) {
      const pkg = JSON.parse(readFileSync(candidate, "utf8")) as { name?: string; version?: string };
      if (pkg.name === "@atomic-compute/js") return pkg.version ?? "unknown";
    }
    const parent = dirname(dir);
    if (parent === dir) break;
    dir = parent;
  }
  return "unknown";
}

/**
 * `SqlEngine` backed by the native binding. Statements from the agent only ever reach the
 * `*ReadOnly` entry points, which reject DDL, DML and session statements before executing.
 */
export class NativeSqlEngine implements SqlEngine {
  private readonly sql: SqlContext;

  /**
   * With `distributed`, the SQL context is built over a compute `Context`, which reads the
   * cluster from the environment (`ATOMIC_DEPLOYMENT_MODE`, `hosts.conf`). Without it the
   * context never contacts a worker.
   */
  constructor(options: { distributed?: boolean } = {}) {
    // Loaded here, not at module scope, so importing this file does not require the addon.
    const native = require("@atomic-compute/js") as typeof import("@atomic-compute/js");
    this.sql = options.distributed === true ? new native.SqlContext(new native.Context()) : new native.SqlContext();
  }

  version(): string {
    return engineVersion();
  }

  registerSource(name: string, canonicalPath: string, format: SourceFormat): void {
    if (format === "csv") this.sql.registerCsv(name, canonicalPath);
    else if (format === "parquet") this.sql.registerParquet(name, canonicalPath);
    else this.sql.registerJson(name, canonicalPath);
  }

  tableNames(): string[] {
    return this.sql.tableNames();
  }

  async query(sql: string, limits: QueryLimits): Promise<QueryResult> {
    const result = await this.sql.queryReadOnly(sql, limits.maxRows, limits.timeoutMs);
    return {
      schema: result.schema.map(([column, type]) => [column ?? "", type ?? ""]),
      rows: result.rows,
      truncated: result.truncated,
    };
  }

  async queryDistributed(sql: string, limits: DistributedLimits): Promise<DistributedResult> {
    if (typeof this.sql.sqlDistributed !== "function") {
      throw new SqlQueryError("The engine binding has no sqlDistributed; rebuild @atomic-compute/js.", "unsupported");
    }
    try {
      const result = await this.sql.sqlDistributed(sql, {
        maxRows: limits.maxRows,
        timeoutMs: limits.timeoutMs,
        ...(limits.memoryBytes === undefined ? {} : { memoryBytes: limits.memoryBytes }),
      });
      return {
        schema: result.schema.map(([column, type]) => [column ?? "", type ?? ""]),
        rows: result.rows,
        placement: result.placement === "workers" ? "workers" : "driver",
        plan: result.plan,
        stages: result.stages,
      };
    } catch (e) {
      const kind = (e as { kind?: unknown }).kind;
      throw new SqlQueryError(e instanceof Error ? e.message : String(e), typeof kind === "string" ? (kind as SqlErrorKind) : "other");
    }
  }

  explainStages(sql: string): string {
    return this.sql.explainStages(sql);
  }

  explain(sql: string): PlanRow[] {
    return this.sql.sqlReadOnly(`EXPLAIN VERBOSE ${sql}`).collect() as PlanRow[];
  }

  describe(table: string): unknown[] {
    return this.sql.sqlReadOnly(`DESCRIBE ${table}`).collect();
  }

  queryColumns(sql: string): [string, string][] {
    return this.sql.sqlReadOnly(sql).dtypes().map(([column, type]) => [column ?? "", type ?? ""]);
  }

  async registerScriptUdf(declaration: ScriptUdfDeclaration, limits: CodeLimits): Promise<UdfOutcome<ScriptUdfSignature>> {
    if (typeof this.sql.registerScriptUdf !== "function") {
      throw new Error("The engine binding has no registerScriptUdf; rebuild @atomic-compute/js.");
    }
    try {
      const info = await this.sql.registerScriptUdf(bindingDeclaration(declaration), limitsJson(limits));
      return {
        ok: true,
        value: { name: info.name, language: info.language === "python" ? "python" : "js", argTypes: info.argTypes, returnType: info.returnType },
      };
    } catch (e) {
      const error = scriptUdfError(e);
      if (error === undefined) throw e;
      return { ok: false, error };
    }
  }

  async dryRunScriptUdf(declaration: ScriptUdfDeclaration, rows: unknown[][], limits: CodeLimits): Promise<UdfOutcome<unknown[]>> {
    if (typeof this.sql.dryRunScriptUdf !== "function") {
      throw new Error("The engine binding has no dryRunScriptUdf; rebuild @atomic-compute/js.");
    }
    try {
      const text = await this.sql.dryRunScriptUdf(bindingDeclaration(declaration), JSON.stringify(rows), limitsJson(limits));
      return { ok: true, value: JSON.parse(text) as unknown[] };
    } catch (e) {
      const error = scriptUdfError(e);
      if (error === undefined) throw e;
      return { ok: false, error };
    }
  }
}
