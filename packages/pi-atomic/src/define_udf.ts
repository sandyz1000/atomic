import { z } from "zod";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import type { ServerDeps } from "./deps";
import type { CodeLanguage, CodeLimits, ScriptUdfDeclaration } from "./engine";
import { errorMessage, fail, json } from "./result";
import { codeFailure, MAX_SOURCE_BYTES } from "./transform";

/** Sample calls a dry run may use, and results echoed back. */
export const MAX_SAMPLE_CALLS = 100;
const ECHOED_RESULTS = 20;
export const MAX_UDF_ARGS = 16;

/** Hints that differ from `atomic_transform`'s: a function has no op, only a declared return type. */
const UDF_HINTS: Record<string, string> = {
  wrong_return_type: "Return a plain value of return_type, not a promise: async functions and promises are not supported.",
  runtime: "The function threw on the call at rowIndex; guard against null arguments, since SQL NULL arrives as null (None in Python).",
  syntax: "Fix the syntax at the reported line and column; the source must be exactly one function whose parameters are the SQL arguments.",
};

const UDF_NAME = /^[a-z_][a-z0-9_]{0,63}$/;

export function defineUdfDescription(maxUdfs: number): string {
  return [
    "Beta. Define a scalar SQL function by writing its body in JavaScript or Python; atomic_sql queries can then call it by name, on the read-only path and on the distributed path. The body runs in the engine's sandbox, once per batch of rows, and can use nothing but its arguments.",
    "Source: exactly one function, at most 64 KiB. JavaScript (recommended): a function expression whose parameters are the SQL arguments in order, such as `(price, qty) => price * qty` or `function (s) { return s.trim(); }`. No globals exist (no require, import, process, fetch, fs, timers or async). " +
      "Python: a lambda such as `lambda price, qty: price * qty`, or source defining `def fn(price, qty): ...` (named fn, else the last def); imports are limited to math, json, re, datetime, statistics, collections, itertools, functools, decimal, fractions, string, operator, and eval, exec, open and __import__ are removed.",
    "Types: arg_types has one entry per SQL argument and return_type one entry; each is boolean, int8, int16, int32, int64, uint8, uint16, uint32, uint64, float32, float64, utf8, large_utf8, binary, large_binary, date32, timestamp(unit) or timestamp(unit, zone) with unit s, ms, us or ns, or decimal(precision, scale). Lists, structs and maps are not supported.",
    "Values: integers and floats arrive as numbers, utf8 as strings, boolean as booleans, binary as base64 strings, date32 as 'YYYY-MM-DD', timestamp as ISO-8601 strings (with an offset when the type has a zone), decimal as decimal strings such as '12.30'. SQL NULL arrives as null (None in Python) and a null return is SQL NULL. " +
      "The return value must be of the declared type and is never coerced: an int type needs an integer (not 2.5), utf8 a string, a timestamp an ISO-8601 string, a decimal a decimal string. JavaScript numbers hold integers exactly only up to 2^53: larger 64-bit values fail with a typed error, so use Python or a string/decimal column for them.",
    "Flow: the source is validated in the sandbox, optionally run on the sample_args you supply (one array of arguments per sample call, at most " +
      `${MAX_SAMPLE_CALLS}), then registered. A failed step stores nothing. Redefining a name replaces the function; at most ${maxUdfs} different functions can be defined.`,
    "Limits per call: 60 s, 256 MiB memory, 64 MiB output (an operator may lower them). Functions must be pure: the same arguments give the same result.",
    "Success returns { registered, name, language, arg_types, return_type, call, dry_run?, udfs_defined, udfs_max }. " +
      'Failure is a tool error whose text is JSON { error: { stage: "validate"|"dry_run"|"register", kind, message, line, column, rowIndex, hint } }; rowIndex is the 0-based sample call that failed, and no argument values are echoed.',
    "On a cluster, the distributed path ships the source to the workers, which run it only when the operator has enabled code shipping on them; otherwise atomic_sql fails with code_shipping_disabled and the same query still works without the function.",
    "Examples: `(price, qty) => price * qty` with arg_types [float64, int64], return_type float64. `lambda s: s.strip().lower() if s is not None else None` (python) with arg_types [utf8], return_type utf8.",
  ].join("\n");
}

export function defineUdfInputSchema() {
  return z.strictObject({
    name: z
      .string()
      .regex(UDF_NAME, "lowercase letters, digits and underscores, starting with a letter or underscore, at most 64 characters")
      .describe("SQL name of the function, as used in atomic_sql"),
    language: z.enum(["js", "python"]).describe("js is recommended; python runs in a subprocess"),
    source: z
      .string()
      .min(1)
      .max(MAX_SOURCE_BYTES)
      .refine((s) => Buffer.byteLength(s) <= MAX_SOURCE_BYTES, `source must be at most ${MAX_SOURCE_BYTES} bytes`)
      .describe("The function's source text: one function whose parameters are the SQL arguments in order"),
    arg_types: z
      .array(z.string().min(1).max(64))
      .min(1)
      .max(MAX_UDF_ARGS)
      .describe("One type per SQL argument, for example ['float64', 'int64']"),
    return_type: z.string().min(1).max(64).describe("The SQL return type, for example 'float64'"),
    sample_args: z
      .array(z.array(z.unknown()).max(MAX_UDF_ARGS))
      .max(MAX_SAMPLE_CALLS)
      .optional()
      .describe("Optional sample calls: one array of argument values per call, run before the function is registered"),
  });
}

/** Limits the operator lowered; anything unset stays with the engine. */
function codeLimits(deps: ServerDeps): CodeLimits {
  const { timeoutSecs, heapMb } = deps.config.agentCode;
  return {
    ...(timeoutSecs === undefined ? {} : { timeoutMs: timeoutSecs * 1000 }),
    ...(heapMb === undefined ? {} : { heapMb }),
  };
}

export function registerDefineUdfTool(server: McpServer, deps: ServerDeps) {
  const { code, sql, udfs, config } = deps;

  server.registerTool(
    "atomic_define_udf",
    {
      description: defineUdfDescription(config.agentCode.maxUdfs),
      inputSchema: defineUdfInputSchema(),
    },
    async ({ name, language, source, arg_types, return_type, sample_args }) => {
      if (!udfs.canDefine(name)) {
        return fail(
          `UDF limit reached: ${udfs.max} functions are defined (ATOMIC_MCP_MAX_UDFS). Redefine one of ${udfs
            .list()
            .map((u) => u.name)
            .join(", ")} or ask the operator to raise the limit.`,
        );
      }
      const declaration: ScriptUdfDeclaration = {
        name,
        language: language as CodeLanguage,
        source,
        argTypes: arg_types,
        returnType: return_type,
      };
      try {
        const limits = codeLimits(deps);
        const checked = await code.validate(declaration.language, source, limits);
        if (!checked.ok) return codeFailure("validate", checked.error, UDF_HINTS);

        let dryRun: { sample_calls: number; results: unknown[]; truncated: boolean } | undefined;
        if (sample_args !== undefined && sample_args.length > 0) {
          const dry = await sql.dryRunScriptUdf(declaration, sample_args, limits);
          if (!dry.ok) return codeFailure("dry_run", dry.error, UDF_HINTS);
          dryRun = {
            sample_calls: sample_args.length,
            results: dry.value.slice(0, ECHOED_RESULTS),
            truncated: dry.value.length > ECHOED_RESULTS,
          };
        }

        const registered = await sql.registerScriptUdf(declaration, limits);
        if (!registered.ok) return codeFailure("register", registered.error, UDF_HINTS);
        udfs.record(registered.value);

        const signature = registered.value;
        return json({
          registered: true,
          name: signature.name,
          language: signature.language,
          arg_types: signature.argTypes,
          return_type: signature.returnType,
          call: `${signature.name}(${signature.argTypes.map((_, i) => `arg${i + 1}`).join(", ")})`,
          ...(dryRun === undefined ? {} : { dry_run: dryRun }),
          udfs_defined: udfs.size,
          udfs_max: udfs.max,
        });
      } catch (e) {
        return fail(`Sandbox call failed: ${errorMessage(e)}`);
      }
    },
  );
}
