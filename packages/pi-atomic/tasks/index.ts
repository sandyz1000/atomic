import { z } from "zod";
import { registerTask } from "../src/registry";
import "./relational";

registerTask(
  {
    name: "word_count",
    description: "Count word occurrences across an array of input lines using a distributed map-reduce pipeline.",
    inputSchema: {
      lines: z.array(z.string()).describe("Lines of text to word-count"),
    },
  },
  (ctx, args: { lines: string[] }) => {
    const counts = ctx
      .parallelize(args.lines)
      .flatMap((line: string) => line.split(/\s+/).filter(Boolean))
      .map((word: string): [string, number] => [word, 1])
      .reduceByKey((a: number, b: number) => a + b)
      .collect();
    return Object.fromEntries(counts);
  },
);

registerTask(
  {
    name: "count_by",
    description:
      "Count rows from an earlier tool result, grouped by one of their columns. Takes the handle returned by atomic_sql or by another task.",
    inputSchema: {
      rows: z.string().describe("Handle to rows produced by an earlier tool call"),
      column: z.string().describe("Column to group by"),
    },
    handleArgs: ["rows"],
  },
  (ctx, args: { rows: Record<string, unknown>[]; column: string }) => {
    // The column name travels as context: a closure over `args` would not survive being
    // shipped to a worker as source text.
    const counts = ctx
      .parallelize(args.rows)
      .mapWithContext(
        { column: args.column },
        (row: Record<string, unknown>, c: { column: string }): [string, number] => [String(row[c.column]), 1],
      )
      .reduceByKey((a: number, b: number) => a + b)
      .collect();
    return Object.fromEntries(counts);
  },
);
