import { describe, expect, it } from "vitest";
import { getRegisteredTasks } from "../src/registry";
import { WireContext } from "./helpers/wire_context";
import "../tasks/index";

type Row = Record<string, unknown>;

function run(name: string, args: unknown): any {
  const entry = getRegisteredTasks().find((t) => t.spec.name === name);
  if (entry === undefined) throw new Error(`no task ${name}`);
  return entry.fn(new WireContext() as never, args);
}

const ORDERS: Row[] = [
  { id: 1, region: "east", amount: 10 },
  { id: 2, region: "west", amount: 20 },
  { id: 3, region: "east", amount: 30 },
];

describe("closures survive being shipped as source", () => {
  it("fails a closure over driver state, as a worker would", () => {
    const captured = { column: "region" };
    const rdd = new WireContext().parallelize(ORDERS);
    expect(() => rdd.map((row: Row) => [String(row[captured.column]), 1])).toThrow(/captured is not defined/);
  });

  it("count_by passes its column as context, not a closure", () => {
    expect(run("count_by", { rows: ORDERS, column: "region" })).toEqual({ east: 2, west: 1 });
  });

  it("word_count uses only self-contained functions", () => {
    expect(run("word_count", { lines: ["a b a", "b a"] })).toEqual({ a: 3, b: 2 });
  });

  it("every registered task runs under the wire contract", () => {
    const inputs: Record<string, unknown> = {
      word_count: { lines: ["x"] },
      count_by: { rows: ORDERS, column: "id" },
      atomic_reduce_by_key: { rows: ORDERS, key: "region", op: "count" },
      atomic_join: { left: ORDERS, right: ORDERS, leftKey: "id", rightKey: "id" },
    };
    for (const { spec } of getRegisteredTasks()) {
      expect(inputs, `add wire coverage for task '${spec.name}'`).toHaveProperty(spec.name);
      expect(() => run(spec.name, inputs[spec.name])).not.toThrow();
    }
  });
});

describe("atomic_reduce_by_key", () => {
  const reduce = (op: string, value?: string) => run("atomic_reduce_by_key", { rows: ORDERS, key: "region", op, value });
  const asMap = (rows: { key: string; value: number }[]) => Object.fromEntries(rows.map((r) => [r.key, r.value]));

  it("sums", () => expect(asMap(reduce("sum", "amount"))).toEqual({ east: 40, west: 20 }));
  it("takes min", () => expect(asMap(reduce("min", "amount"))).toEqual({ east: 10, west: 20 }));
  it("takes max", () => expect(asMap(reduce("max", "amount"))).toEqual({ east: 30, west: 20 }));
  it("counts", () => expect(asMap(reduce("count"))).toEqual({ east: 2, west: 1 }));

  it("requires a value column except for count", () => {
    expect(() => reduce("sum")).toThrow(/'value' is required/);
  });

  it("names the first non-numeric row", () => {
    const rows = [...ORDERS, { id: 4, region: "east", amount: "n/a" }];
    expect(() => run("atomic_reduce_by_key", { rows, key: "region", op: "sum", value: "amount" })).toThrow(/Row 3/);
  });
});

describe("atomic_join", () => {
  const customers: Row[] = [
    { id: 1, name: "ann" },
    { id: 3, name: "cy" },
    { id: 9, name: "zed" },
  ];

  it("inner joins and suffixes clashing columns", () => {
    const joined = run("atomic_join", { left: ORDERS, right: customers, leftKey: "id", rightKey: "id" }) as Row[];
    expect(joined).toHaveLength(2);
    expect(joined[0]).toMatchObject({ id: 1, name: "ann", id_right: 1, region: "east" });
  });

  it("left join keeps unmatched left rows", () => {
    const joined = run("atomic_join", { left: ORDERS, right: customers, leftKey: "id", rightKey: "id", how: "left" }) as Row[];
    expect(joined).toHaveLength(3);
    expect(joined.find((r) => r.id === 2)).toEqual({ id: 2, region: "west", amount: 20 });
  });

  it("never matches null keys", () => {
    const left = [{ id: null, v: 1 }];
    const right = [{ id: null, w: 2 }];
    expect(run("atomic_join", { left, right, leftKey: "id", rightKey: "id" })).toEqual([]);
    expect(run("atomic_join", { left, right, leftKey: "id", rightKey: "id", how: "left" })).toEqual(left);
  });

  it("refuses a join that would explode", () => {
    const side = Array.from({ length: 1100 }, (_, i) => ({ k: 1, i }));
    expect(() => run("atomic_join", { left: side, right: side, leftKey: "k", rightKey: "k" })).toThrow(/limit/);
  });
});
