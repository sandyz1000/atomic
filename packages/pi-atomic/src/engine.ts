export type SourceFormat = "csv" | "parquet" | "json";

export interface PlanRow {
  plan: string;
  plan_type: string;
}

export interface QueryLimits {
  maxRows: number;
  timeoutMs: number;
}

export interface QueryResult {
  /** `[column, type]` pairs in result order. */
  schema: [string, string][];
  rows: unknown[];
  /** The result had more than `maxRows` rows and was cut. */
  truncated: boolean;
}

/**
 * The SQL surface the tools need. Every statement an agent supplies goes through a
 * read-only path in the engine; nothing here can create tables or write files except
 * `registerSource`, which the tools only call with a path already checked against the
 * data roots.
 */
export interface SqlEngine {
  version(): string;
  registerSource(name: string, canonicalPath: string, format: SourceFormat): void;
  tableNames(): string[];
  /** Run a read-only query off the event loop, within the row and time limits. */
  query(sql: string, limits: QueryLimits): Promise<QueryResult>;
  /** `EXPLAIN VERBOSE` rows for a read-only statement; plans without executing it. */
  explain(sql: string): PlanRow[];
  /** Column names, types and nullability of a registered table. */
  describe(table: string): unknown[];
  /** Columns a read-only statement would return, resolved without executing it. */
  queryColumns(sql: string): [string, string][];
}

/** Runs a registered task off the event loop and returns its result. */
export interface TaskRunner {
  run(task: string, args: unknown, timeoutMs: number): Promise<unknown>;
  close(): Promise<void>;
}

export type CodeLanguage = "js" | "python";
export type CodeOp = "map" | "filter" | "flat_map" | "reduce" | "key_by";

/** Limits an operator may lower; anything left out keeps the engine's own value. */
export interface CodeLimits {
  timeoutMs?: number;
  heapMb?: number;
}

/** A failed sandbox call, as the engine reports it. Positions are 1-based; `rowIndex` is 0-based. */
export interface CodeError {
  kind: string;
  message: string;
  line: number | null;
  column: number | null;
  rowIndex: number | null;
}

export type CodeOutcome =
  | { ok: true; rows: unknown[]; rowsIn: number; rowsOut: number; durationMs: number }
  | { ok: false; error: CodeError };

/**
 * Where agent-written code runs. Implementations must execute it outside the calling
 * process (the engine's sandbox: a fresh V8 isolate per JS job, a hardened subprocess per
 * Python job) and append every submission to the engine's audit log. Nothing here may
 * `eval`, or otherwise run the source in the server's own process.
 */
export interface CodeEngine {
  /** Size and syntax check without running the function on data. */
  validate(language: CodeLanguage, source: string, limits: CodeLimits): Promise<CodeOutcome>;
  /** Run on `rows`, which the caller has already cut to the sample. */
  dryRun(language: CodeLanguage, op: CodeOp, source: string, rows: unknown[], limits: CodeLimits): Promise<CodeOutcome>;
  /** Run on every row. */
  transform(language: CodeLanguage, op: CodeOp, source: string, rows: unknown[], limits: CodeLimits): Promise<CodeOutcome>;
}
