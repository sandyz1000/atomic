import {
  SqlQueryError,
  type CodeEngine,
  CodeError,
  CodeLanguage,
  CodeLimits,
  CodeOp,
  CodeOutcome,
  DistributedLimits,
  DistributedResult,
  PlanRow,
  QueryLimits,
  QueryResult,
  ScriptUdfDeclaration,
  ScriptUdfSignature,
  SourceFormat,
  SqlEngine,
  SqlErrorKind,
  TaskRunner,
  UdfOutcome,
} from "../../src/engine";
import { WireContext } from "./wire_context";
import { getRegisteredTasks } from "../../src/registry";
import "../../tasks/index";

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

const DEFAULT_ROWS = [
  { id: 1, region: "east", amount: 10 },
  { id: 2, region: "west", amount: 20 },
  { id: 3, region: "east", amount: 30 },
];

/** In-memory `SqlEngine` that records what it was asked to do and enforces nothing itself. */
export class MockSqlEngine implements SqlEngine {
  readonly tables = new Map<string, { path: string; format: SourceFormat }>();
  readonly queries: string[] = [];
  readonly explained: string[] = [];
  readonly distributedQueries: { sql: string; limits: DistributedLimits }[] = [];
  readonly stagesExplained: string[] = [];
  /** Plan text `explainStages` returns and the stage header lines `queryDistributed` reports. */
  stagePlan = "Stage 1: tasks=4, inputs=[], output=Hash([id@0], 4)\n  DataSourceExec\nStage 2: tasks=1, inputs=[1], output=Result\n  AggregateExec";
  failDistributedWith: { message: string; kind: SqlErrorKind } | undefined;
  rows: unknown[] = DEFAULT_ROWS;
  queryDelayMs = 0;
  failWith: string | undefined;
  /** Functions registered through `registerScriptUdf`, by name. */
  readonly udfs = new Map<string, ScriptUdfDeclaration>();
  readonly dryRuns: { declaration: ScriptUdfDeclaration; rows: unknown[][]; limits: CodeLimits }[] = [];
  /** The limits each registration was made under. */
  readonly udfLimits = new Map<string, CodeLimits>();
  /** What a source text computes in a dry run; nothing here evaluates the text itself. */
  readonly udfFunctions = new Map<string, (...args: any[]) => unknown>();
  /** Failure a source text produces, by stage. */
  readonly udfFailures = new Map<string, { stage: "dry_run" | "register"; error: Partial<CodeError> & { kind: string; message: string } }>();

  version(): string {
    return "0.0.0-mock";
  }

  registerSource(name: string, canonicalPath: string, format: SourceFormat): void {
    this.tables.set(name, { path: canonicalPath, format });
  }

  tableNames(): string[] {
    return [...this.tables.keys()];
  }

  async query(sql: string, limits: QueryLimits): Promise<QueryResult> {
    this.queries.push(sql);
    if (this.queryDelayMs > 0) await sleep(this.queryDelayMs);
    if (this.failWith !== undefined) throw new Error(this.failWith);
    return {
      schema: [
        ["id", "Int64"],
        ["region", "Utf8"],
        ["amount", "Int64"],
      ],
      rows: this.rows.slice(0, limits.maxRows),
      truncated: this.rows.length > limits.maxRows,
    };
  }

  async queryDistributed(sql: string, limits: DistributedLimits): Promise<DistributedResult> {
    this.distributedQueries.push({ sql, limits });
    if (this.failDistributedWith !== undefined) {
      throw new SqlQueryError(this.failDistributedWith.message, this.failDistributedWith.kind);
    }
    if (this.rows.length > limits.maxRows) {
      throw new SqlQueryError(`query result exceeds the row limit of ${limits.maxRows}`, "row_limit");
    }
    return {
      schema: [
        ["id", "Int64"],
        ["region", "Utf8"],
        ["amount", "Int64"],
      ],
      rows: this.rows,
      placement: "workers",
      plan: this.stagePlan,
      stages: [
        { stageId: 1, taskCount: 4, dispatched: 4, reruns: 0, workers: { "worker-a": 2, "worker-b": 2 }, bytesToDriver: 0 },
        { stageId: 2, taskCount: 1, dispatched: 1, reruns: 0, workers: { "worker-a": 1 }, bytesToDriver: 120 },
      ],
    };
  }

  explainStages(sql: string): string {
    this.stagesExplained.push(sql);
    return this.stagePlan;
  }

  explain(sql: string): PlanRow[] {
    this.explained.push(sql);
    return [
      { plan_type: "analyzed_logical_plan", plan: "Projection: orders.id\n  TableScan: orders" },
      { plan_type: "logical_plan", plan: "Projection: orders.id\n  TableScan: orders projection=[id]" },
      { plan_type: "physical_plan", plan: "CsvExec: file_groups={1 group}" },
      { plan_type: "physical_plan_with_stats", plan: "CsvExec: file_groups={1 group}, statistics=[Rows=Exact(3), Bytes=Exact(96), [(Col[0]:)]]" },
    ];
  }

  describe(table: string): unknown[] {
    return [{ column_name: "id", data_type: "Int64", is_nullable: "YES", table }];
  }

  queryColumns(): [string, string][] {
    return [
      ["id", "Int64"],
      ["region", "Utf8"],
    ];
  }

  private udfFailure(source: string, stage: "dry_run" | "register"): UdfOutcome<never> | undefined {
    const planned = this.udfFailures.get(source);
    if (planned === undefined || planned.stage !== stage) return undefined;
    return { ok: false, error: { line: null, column: null, rowIndex: null, ...planned.error } };
  }

  async registerScriptUdf(declaration: ScriptUdfDeclaration, limits: CodeLimits): Promise<UdfOutcome<ScriptUdfSignature>> {
    const failed = this.udfFailure(declaration.source, "register");
    if (failed !== undefined) return failed;
    this.udfs.set(declaration.name, declaration);
    this.udfLimits.set(declaration.name, limits);
    return {
      ok: true,
      value: {
        name: declaration.name,
        language: declaration.language,
        argTypes: declaration.argTypes.map((t) => t.toLowerCase()),
        returnType: declaration.returnType.toLowerCase(),
      },
    };
  }

  async dryRunScriptUdf(declaration: ScriptUdfDeclaration, rows: unknown[][], limits: CodeLimits): Promise<UdfOutcome<unknown[]>> {
    this.dryRuns.push({ declaration, rows, limits });
    const failed = this.udfFailure(declaration.source, "dry_run");
    if (failed !== undefined) return failed;
    const fn = this.udfFunctions.get(declaration.source) ?? ((...args: unknown[]) => args[0]);
    return { ok: true, value: rows.map((args) => fn(...args)) };
  }
}

/**
 * Runs the registered tasks against `WireContext`, which executes every function the way a
 * remote worker would: from its source text, with only the injected context in scope.
 */
export class WireTaskRunner implements TaskRunner {
  readonly calls: { task: string; args: unknown }[] = [];
  delayMs = 0;

  async run(task: string, args: unknown): Promise<unknown> {
    this.calls.push({ task, args });
    if (this.delayMs > 0) await sleep(this.delayMs);
    const entry = getRegisteredTasks().find((t) => t.spec.name === task);
    if (entry === undefined) throw new Error(`Unknown task '${task}'`);
    return entry.fn(new WireContext() as never, args);
  }

  async close(): Promise<void> {}
}

type RowFn = (...args: any[]) => any;

export interface CodeCall {
  stage: "validate" | "dry_run" | "run";
  language: CodeLanguage;
  op: CodeOp;
  source: string;
  rows: number;
  limits: CodeLimits;
}

type PlannedFailure = {
  stage?: CodeCall["stage"];
  error: Partial<CodeError> & { kind: string; message: string };
};

/**
 * Stand-in for the engine's sandbox. Tests register the behaviour a source text should have
 * (`functions`) or the failure it should produce (`failures`); nothing here evaluates source
 * text, which is the property the real tool must also keep.
 */
export class MockCodeEngine implements CodeEngine {
  readonly calls: CodeCall[] = [];
  readonly functions = new Map<string, RowFn>();
  readonly failures = new Map<string, PlannedFailure>();
  delayMs = 0;

  private planned(stage: CodeCall["stage"], source: string): CodeOutcome | undefined {
    const failure = this.failures.get(source);
    if (failure === undefined || (failure.stage !== undefined && failure.stage !== stage)) return undefined;
    return { ok: false, error: { line: null, column: null, rowIndex: null, ...failure.error } };
  }

  async validate(language: CodeLanguage, source: string, limits: CodeLimits): Promise<CodeOutcome> {
    this.calls.push({ stage: "validate", language, op: "map", source, rows: 0, limits });
    return this.planned("validate", source) ?? { ok: true, rows: [], rowsIn: 0, rowsOut: 0, durationMs: 0 };
  }

  async dryRun(language: CodeLanguage, op: CodeOp, source: string, rows: unknown[], limits: CodeLimits): Promise<CodeOutcome> {
    this.calls.push({ stage: "dry_run", language, op, source, rows: rows.length, limits });
    return this.planned("dry_run", source) ?? this.apply(op, source, rows);
  }

  async transform(language: CodeLanguage, op: CodeOp, source: string, rows: unknown[], limits: CodeLimits): Promise<CodeOutcome> {
    this.calls.push({ stage: "run", language, op, source, rows: rows.length, limits });
    if (this.delayMs > 0) await sleep(this.delayMs);
    return this.planned("run", source) ?? this.apply(op, source, rows);
  }

  private apply(op: CodeOp, source: string, rows: unknown[]): CodeOutcome {
    const fn = this.functions.get(source) ?? ((row: unknown) => row);
    let out: unknown[] = [];
    let index = -1;
    try {
      if (op === "map") out = rows.map((r, i) => ((index = i), fn(r)));
      else if (op === "filter") out = rows.filter((r, i) => ((index = i), fn(r) === true));
      else if (op === "flat_map") out = rows.flatMap((r, i) => ((index = i), fn(r) as unknown[]));
      else if (op === "key_by") out = rows.map((r, i) => ((index = i), [fn(r), r]));
      else out = rows.length === 0 ? [] : [rows.slice(1).reduce((acc, r, i) => ((index = i + 1), fn(acc, r)), rows[0])];
    } catch (e) {
      return { ok: false, error: { kind: "runtime", message: (e as Error).message, line: 1, column: 1, rowIndex: index >= 0 ? index : null } };
    }
    return { ok: true, rows: out, rowsIn: rows.length, rowsOut: out.length, durationMs: 1 };
  }
}
