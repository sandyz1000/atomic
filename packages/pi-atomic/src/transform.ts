import { z } from "zod";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import type { ServerDeps } from "./deps";
import type { CodeError, CodeLanguage, CodeLimits, CodeOp, CodeOutcome } from "./engine";
import { errorMessage, fail, json, PREVIEW_ROWS, type ToolResult } from "./result";

/** Source limit stated to the agent; the engine enforces its own (the same by default). */
export const MAX_SOURCE_BYTES = 64 * 1024;
export const DEFAULT_SAMPLE_ROWS = 100;
export const MAX_SAMPLE_ROWS = 1000;
/** Longest engine message passed back, so an error can never become a data channel. */
const MAX_MESSAGE_CHARS = 1000;

export type Stage = "validate" | "dry_run" | "run" | "register";

const HINTS: Record<string, string> = {
  source_too_large: `Shorten the function; the source limit is ${MAX_SOURCE_BYTES / 1024} KiB.`,
  syntax: "Fix the syntax at the reported line and column; the source must be exactly one function.",
  rejected: "Python imports are limited to math, json, re, datetime, statistics, collections, itertools, functools, decimal, fractions, string and operator; eval, exec, open and __import__ are not available.",
  runtime: "The function threw on the row at rowIndex; guard against missing or null fields, since rows are plain JSON.",
  wrong_return_type: "Return what the op requires: map any JSON value, filter a boolean, flat_map an array, key_by a string, finite number, boolean or null, reduce any JSON value.",
  not_serializable: "Return only JSON values (no undefined, NaN, Infinity, functions, Map, Set or bigint); use null for missing values.",
  unsupported_key: "key_by must return a string, finite number, boolean or null.",
  timeout: "The function ran too long; remove loops that do not end and reduce work per row.",
  memory_limit: "The function used too much memory; avoid building large arrays or strings per row.",
  output_too_large: "The output is too large; filter or aggregate rows instead of expanding them.",
  invalid_input: "Check language, op and the rows; rows must be JSON values.",
  unsupported_type: "Declare only boolean, int8..int64, uint8..uint64, float32, float64, utf8, large_utf8, binary, large_binary, date32, timestamp(unit[, tz]) or decimal(p, s); nested types are not supported.",
  invalid_spec: "The name must be lowercase letters, digits and underscores (at most 64), with 1 to 16 arguments and a non-empty source.",
  bad_value: "A value does not fit its declared type: return exactly what return_type says (integers for int types, strings for utf8, decimal and date/time types, null for NULL), and keep 64-bit integers within 2^53 in JavaScript.",
  bad_result: "The function must return one value per call.",
  code_shipping_disabled: "The cluster's workers do not run shipped code; the operator must enable code shipping on them, or the function can only run where distributed SQL is off.",
  code_shipping_no_token: "The cluster's workers need an auth token before they run shipped code.",
  unavailable: "This runtime is not available on the server; try the other language or run the server where it is installed.",
  crashed: "The sandbox process died; simplify the function and retry.",
  internal: "The sandbox failed internally; retry, and report it if it persists.",
};

export function hintFor(kind: string): string {
  return HINTS[kind] ?? "See the message.";
}

/** Structured tool error: JSON the agent can read, flagged `isError`. Contains no row data. */
export function codeFailure(stage: Stage, error: CodeError, hints: Record<string, string> = {}): ToolResult {
  const message = error.message.length > MAX_MESSAGE_CHARS ? `${error.message.slice(0, MAX_MESSAGE_CHARS)}...` : error.message;
  return {
    content: [
      {
        type: "text",
        text: JSON.stringify({
          error: {
            stage,
            kind: error.kind,
            message,
            line: error.line,
            column: error.column,
            rowIndex: error.rowIndex,
            hint: hints[error.kind] ?? hintFor(error.kind),
          },
        }),
      },
    ],
    isError: true,
  };
}

export interface WorkedExample {
  language: CodeLanguage;
  op: CodeOp;
  source: string;
  /** Rows the example is meant for, so tests can run it against the real engine. */
  rows: unknown[];
  /** What it produces for `rows`. */
  expected: unknown[];
  note?: string;
}

/** One worked example per op, plus one for Python. Shown in the tool description and run by the tests. */
export const WORKED_EXAMPLES: WorkedExample[] = [
  {
    language: "js",
    op: "map",
    source: "row => ({ id: row.id, total: row.qty * row.price })",
    rows: [{ id: 1, qty: 2, price: 5 }],
    expected: [{ id: 1, total: 10 }],
  },
  {
    language: "js",
    op: "filter",
    source: "row => row.amount > 100",
    rows: [{ amount: 50 }, { amount: 150 }],
    expected: [{ amount: 150 }],
    note: "must return a boolean",
  },
  {
    language: "js",
    op: "flat_map",
    source: "row => row.tags",
    rows: [{ tags: ["a", "b"] }, { tags: ["c"] }],
    expected: ["a", "b", "c"],
    note: "returns an array; one output row per element",
  },
  {
    language: "js",
    op: "key_by",
    source: "row => row.region",
    rows: [{ region: "east", n: 1 }],
    expected: [["east", { region: "east", n: 1 }]],
    note: "outputs [key, row] pairs",
  },
  {
    language: "js",
    op: "reduce",
    source: "(acc, row) => ({ amount: acc.amount + row.amount })",
    rows: [{ amount: 1 }, { amount: 2 }, { amount: 3 }],
    expected: [{ amount: 6 }],
    note: "acc starts as the first row; one output row",
  },
  {
    language: "python",
    op: "map",
    source: "lambda row: {'id': row['id'], 'n': len(row['name'])}",
    rows: [{ id: 1, name: "abc" }],
    expected: [{ id: 1, n: 3 }],
  },
];

function exampleLine(e: WorkedExample): string {
  return `${e.op}${e.language === "python" ? " (python)" : ""}: \`${e.source}\`${e.note === undefined ? "" : ` (${e.note})`}`;
}

export function transformDescription(maxInlineRows: number): string {
  return [
    "Beta. Run a function you write over rows, inside the engine's sandbox, and get the result as a new handle. Untrusted-code rules apply: the function cannot read files, use the network, or see anything but the row.",
    "Input: `input` is a handle from an earlier result (atomic_sql, a task, or atomic_transform) or an array of up to " +
      `${maxInlineRows} rows inline. Rows are plain JSON values, usually objects keyed by column name.`,
    "Source: exactly one function, at most 64 KiB. JavaScript (recommended) is a function expression such as `row => ...`; it runs in a fresh V8 isolate with no globals (no require, import, process, fetch, fs, timers or async), so use only the language builtins (Math, JSON, Date, String, Array, regular expressions). " +
      "Python is a lambda, or a `def` named fn (else the last def); imports are limited to math, json, re, datetime, statistics, collections, itertools, functools, decimal, fractions, string, operator; eval, exec, open and __import__ are removed. Python needs python3 on the server and runs in a hardened subprocess, which limits resources but is not a hard security boundary.",
    "Ops: map (row -> any JSON value), filter (row -> boolean, never a truthy value), flat_map (row -> array), key_by (row -> string, finite number, boolean or null; outputs [key, row] pairs), reduce ((acc, row) -> value; acc starts as the first row; yields one row, none for empty input).",
    "Functions must be pure and deterministic. Return JSON values only: use null, not undefined; NaN, Infinity, Map, Set, bigint and functions are errors; tuples become lists. Integers above 2^53 lose precision through JSON. The return type is checked, never coerced.",
    "Flow: the source is validated, run on the first `sample_rows` rows (default 100, max 1000), then on all rows unless `dry_run_only` is true. Limits per run: 60 s, 256 MiB memory, 64 MiB output (an operator may lower the time and memory).",
    "Success returns { handle, previewRows (first " + PREVIEW_ROWS + "), rowCount, rows_in, rows_out, duration_ms, dry_run }. With dry_run_only it returns the sample result and no handle.",
    'Failure is a tool error whose text is JSON { error: { stage: "validate"|"dry_run"|"run", kind, message, line, column, rowIndex, hint } }. line and column are 1-based in your source, rowIndex is 0-based in the input, and the tool adds no row contents to errors, only the index. Fix the function and call again; nothing was stored.',
    "Examples (JavaScript unless noted):\n" + WORKED_EXAMPLES.map(exampleLine).join("\n"),
  ].join("\n");
}

/** Limits the operator lowered; anything unset stays with the engine. */
function codeLimits(deps: ServerDeps): CodeLimits {
  const { timeoutSecs, heapMb } = deps.config.agentCode;
  return {
    ...(timeoutSecs === undefined ? {} : { timeoutMs: timeoutSecs * 1000 }),
    ...(heapMb === undefined ? {} : { heapMb }),
  };
}

export function transformInputSchema(maxInlineRows: number) {
  return z.strictObject({
    language: z.enum(["js", "python"]).describe("js is recommended; python runs in a subprocess"),
    op: z.enum(["map", "filter", "flat_map", "reduce", "key_by"]),
    source: z
      .string()
      .min(1)
      .max(MAX_SOURCE_BYTES)
      .refine((s) => Buffer.byteLength(s) <= MAX_SOURCE_BYTES, `source must be at most ${MAX_SOURCE_BYTES} bytes`)
      .describe("The function's source text: one function, e.g. `row => row.amount > 100`"),
    input: z
      .union([z.string().min(1), z.array(z.unknown()).max(maxInlineRows)])
      .describe(`A handle from an earlier tool result, or up to ${maxInlineRows} rows inline`),
    sample_rows: z
      .number()
      .int()
      .positive()
      .max(MAX_SAMPLE_ROWS)
      .optional()
      .describe(`Rows used for the dry run (default ${DEFAULT_SAMPLE_ROWS}, max ${MAX_SAMPLE_ROWS})`),
    dry_run_only: z.boolean().optional().describe("Only validate and dry-run; do not run on all rows or store a result"),
  });
}

export function registerTransformTool(server: McpServer, deps: ServerDeps) {
  const { code, handles, config } = deps;
  const maxInline = config.agentCode.maxInlineRows;

  server.registerTool(
    "atomic_transform",
    {
      description: transformDescription(maxInline),
      inputSchema: transformInputSchema(maxInline),
    },
    async ({ language, op, source, input, sample_rows, dry_run_only }) => {
      let rows: unknown[];
      if (typeof input === "string") {
        const stored = handles.get(input);
        if (stored === undefined) return fail(`Unknown or expired handle: ${input}`);
        rows = stored;
      } else {
        rows = input;
      }

      const lang = language as CodeLanguage;
      const operation = op as CodeOp;
      const limits = codeLimits(deps);
      const sample = rows.slice(0, sample_rows ?? DEFAULT_SAMPLE_ROWS);

      try {
        const checked = await code.validate(lang, source, limits);
        if (!checked.ok) return codeFailure("validate", checked.error);

        const dry: CodeOutcome = await code.dryRun(lang, operation, source, sample, limits);
        if (!dry.ok) return codeFailure("dry_run", dry.error);
        const dryRun = { sample_rows: sample.length, rows_in: dry.rowsIn, rows_out: dry.rowsOut, duration_ms: dry.durationMs };

        if (dry_run_only === true) {
          return json({ dry_run_only: true, ...dryRun, previewRows: dry.rows.slice(0, PREVIEW_ROWS) });
        }

        const full = await code.transform(lang, operation, source, rows, limits);
        if (!full.ok) return codeFailure("run", full.error);

        const handle = handles.store(full.rows);
        return json({
          ...(handle === undefined
            ? { handle: null, note: "Result exceeds the server's handle budget; only the preview is available." }
            : { handle }),
          previewRows: full.rows.slice(0, PREVIEW_ROWS),
          rowCount: full.rows.length,
          rows_in: full.rowsIn,
          rows_out: full.rowsOut,
          duration_ms: full.durationMs,
          dry_run: dryRun,
        });
      } catch (e) {
        return fail(`Sandbox call failed: ${errorMessage(e)}`);
      }
    },
  );
}
