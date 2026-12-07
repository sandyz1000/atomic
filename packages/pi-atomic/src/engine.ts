export type SourceFormat = "csv" | "parquet" | "json";

export interface PlanRow {
  plan: string;
  plan_type: string;
}

export interface QueryLimits {
  maxRows: number;
  timeoutMs: number;
}

/** Limits of a distributed query. `memoryBytes` is the pool of each stage task. */
export interface DistributedLimits extends QueryLimits {
  memoryBytes?: number;
}

/** What ran for one stage of a distributed query. */
export interface StageStats {
  stageId: number;
  taskCount: number;
  /** Tasks sent to workers, reruns and retries included. */
  dispatched: number;
  reruns: number;
  /** Successful tasks per worker. */
  workers: Record<string, number>;
  /** Result bytes returned to the driver; zero for every stage but the final one. */
  bytesToDriver: number;
}

export interface DistributedResult {
  schema: [string, string][];
  rows: unknown[];
  /** `workers` when stage tasks ran on workers, `driver` when the engine had none and ran the staged plan itself. */
  placement: "workers" | "driver";
  /** The stage plan text, unbounded; callers cut it. */
  plan: string;
  stages: StageStats[];
}

/** Why a query failed, as the engine classifies it. */
export type SqlErrorKind =
  | "memory_limit"
  | "row_limit"
  | "timeout"
  | "driver_only"
  | "unsupported"
  | "not_allowed"
  | "cancelled"
  | "stage"
  | "distributed"
  | "script_udf"
  | "code_shipping_disabled"
  | "sql"
  | "other";

/** A distributed query the engine rejected or could not finish; `kind` is the engine's category. */
export class SqlQueryError extends Error {
  constructor(
    message: string,
    readonly kind: SqlErrorKind,
  ) {
    super(message);
    this.name = "SqlQueryError";
  }
}

export interface QueryResult {
  /** `[column, type]` pairs in result order. */
  schema: [string, string][];
  rows: unknown[];
  /** The result had more than `maxRows` rows and was cut. */
  truncated: boolean;
}

/** A scalar function written as source, to be called from SQL by `name`. */
export interface ScriptUdfDeclaration {
  /** SQL name: lowercase letters, digits and underscores. */
  name: string;
  language: CodeLanguage;
  source: string;
  /** One type name per argument (`int64`, `float64`, `utf8`, `timestamp(us)`, `decimal(10, 2)`, ...). */
  argTypes: string[];
  returnType: string;
}

/** What the engine registered, with canonical type names. */
export interface ScriptUdfSignature {
  name: string;
  language: CodeLanguage;
  argTypes: string[];
  returnType: string;
}

/** Result of a UDF call into the engine: a value, or the engine's structured error. */
export type UdfOutcome<T> = { ok: true; value: T } | { ok: false; error: CodeError };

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
  /**
   * Run a read-only query as stages on the cluster's workers (or in process when the engine
   * has none). Fails with `SqlQueryError` instead of truncating past `maxRows`.
   */
  queryDistributed(sql: string, limits: DistributedLimits): Promise<DistributedResult>;
  /** The distributed stage plan of a read-only statement, as text; nothing is executed. */
  explainStages(sql: string): string;
  /** `EXPLAIN VERBOSE` rows for a read-only statement; plans without executing it. */
  explain(sql: string): PlanRow[];
  /** Column names, types and nullability of a registered table. */
  describe(table: string): unknown[];
  /** Columns a read-only statement would return, resolved without executing it. */
  queryColumns(sql: string): [string, string][];
  /**
   * Validate `declaration` in the sandbox and register it, so later queries on every path
   * (read-only and distributed) can call it. Registering a name again replaces the function.
   * `limits` can only lower the engine's sandbox limits for this function.
   */
  registerScriptUdf(declaration: ScriptUdfDeclaration, limits: CodeLimits): Promise<UdfOutcome<ScriptUdfSignature>>;
  /**
   * Run `declaration` on sample argument rows in the sandbox without registering it, and
   * return what the function returned for each row.
   */
  dryRunScriptUdf(declaration: ScriptUdfDeclaration, rows: unknown[][], limits: CodeLimits): Promise<UdfOutcome<unknown[]>>;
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
