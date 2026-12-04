import { z } from "zod";
import { registerTask } from "../src/registry";

type Row = Record<string, unknown>;

const MAX_JOIN_ROWS = 1_000_000;

registerTask(
  {
    name: "atomic_reduce_by_key",
    description:
      "Group rows from an earlier result by one column and reduce another with a built-in operation (sum, min, max, count). " +
      "Takes a handle from atomic_sql or another tool and returns rows shaped {key, value} behind a new handle. " +
      "Use this instead of custom code when sum, min, max or count is enough.",
    inputSchema: {
      rows: z.string().describe("Handle to rows produced by an earlier tool call"),
      key: z.string().describe("Column to group by"),
      op: z.enum(["sum", "min", "max", "count"]).describe("Reduction applied to each group"),
      value: z.string().optional().describe("Numeric column to reduce; required unless op is count"),
    },
    handleArgs: ["rows"],
    returnsRows: true,
  },
  (ctx, args: { rows: Row[]; key: string; op: "sum" | "min" | "max" | "count"; value?: string }) => {
    if (args.op !== "count") {
      if (args.value === undefined) throw new Error(`'value' is required when op is '${args.op}'`);
      const column = args.value;
      const bad = args.rows.findIndex((row) => !Number.isFinite(Number(row[column])) || row[column] === null);
      if (bad >= 0) throw new Error(`Row ${bad} has a non-numeric '${column}': ${JSON.stringify(args.rows[bad]?.[column])}`);
    }
    // Column names and the operation travel as context so the functions stay free of closures.
    const pairs = ctx
      .parallelize(args.rows)
      .mapWithContext(
        { key: args.key, value: args.value ?? args.key, op: args.op },
        (row: Row, c: { key: string; value: string; op: string }): [string, number] => [
          String(row[c.key]),
          c.op === "count" ? 1 : Number(row[c.value]),
        ],
      )
      .reduceByKeyWithContext({ op: args.op }, (a: number, b: number, c: { op: string }) =>
        c.op === "min" ? Math.min(a, b) : c.op === "max" ? Math.max(a, b) : a + b,
      )
      .collect() as [string, number][];
    return pairs.map(([key, value]) => ({ key, value }));
  },
);

function mergeRows(left: Row, right: Row | null): Row {
  const merged: Row = { ...left };
  for (const [column, value] of Object.entries(right ?? {})) {
    merged[column in merged ? `${column}_right` : column] = value;
  }
  return merged;
}

function keyed(rows: Row[], column: string): [string, Row][] {
  return rows.flatMap((row): [string, Row][] => (row[column] == null ? [] : [[JSON.stringify(row[column]), row]]));
}

function joinSize(left: [string, Row][], right: [string, Row][], how: "inner" | "left"): number {
  const rightCounts = new Map<string, number>();
  for (const [key] of right) rightCounts.set(key, (rightCounts.get(key) ?? 0) + 1);
  let total = 0;
  for (const [key] of left) total += rightCounts.get(key) ?? (how === "left" ? 1 : 0);
  return total;
}

registerTask(
  {
    name: "atomic_join",
    description:
      "Join two row sets from earlier results on one column each. Takes two handles and returns the merged rows behind a new handle; " +
      "a right-side column that clashes with a left-side one is suffixed _right. Rows whose join key is null never match. " +
      `Fails rather than producing more than ${MAX_JOIN_ROWS} rows.`,
    inputSchema: {
      left: z.string().describe("Handle to the left rows"),
      right: z.string().describe("Handle to the right rows"),
      leftKey: z.string().describe("Join column in the left rows"),
      rightKey: z.string().describe("Join column in the right rows"),
      how: z.enum(["inner", "left"]).default("inner"),
    },
    handleArgs: ["left", "right"],
    returnsRows: true,
  },
  (ctx, args: { left: Row[]; right: Row[]; leftKey: string; rightKey: string; how?: "inner" | "left" }) => {
    const how = args.how ?? "inner";
    const leftPairs = keyed(args.left, args.leftKey);
    const rightPairs = keyed(args.right, args.rightKey);
    // Left rows with a null key cannot match but still belong to a left join.
    const unmatched = how === "left" ? args.left.filter((row) => row[args.leftKey] == null) : [];
    const size = joinSize(leftPairs, rightPairs, how) + unmatched.length;
    if (size > MAX_JOIN_ROWS) throw new Error(`Join would produce ${size} rows; the limit is ${MAX_JOIN_ROWS}`);

    const left = ctx.parallelize(leftPairs);
    const right = ctx.parallelize(rightPairs);
    const joined = (how === "left" ? left.leftOuterJoin(right) : left.join(right)).collect() as [
      string,
      [Row, Row | null],
    ][];
    return [...joined.map(([, [l, r]]) => mergeRows(l, r)), ...unmatched];
  },
);
