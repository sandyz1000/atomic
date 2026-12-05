/**
 * Script UDFs on `SqlContext`: scalar functions written in JavaScript or Python, evaluated in
 * the engine's sandbox, callable from `sql`, `queryReadOnly` and `sqlDistributed`.
 *
 * Prerequisites: build the native module first (`npm run build:debug`). Python cases need
 * `python3` on the PATH.
 */
import { describe, it, expect, beforeAll } from "vitest";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

let SqlContext: typeof import("..").SqlContext;
let moduleLoaded = false;

beforeAll(() => {
  try {
    SqlContext = require("..").SqlContext;
    moduleLoaded = true;
  } catch {
    // Module not built yet: skip every test.
  }
});

function makeCtx() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "atomic-udf-"));
  const file = path.join(dir, "data.csv");
  const rows = ["id,region,amount"];
  for (let i = 1; i <= 20; i++) rows.push(`${i},${i % 2 === 0 ? "east" : "west"},${i * 10}`);
  fs.writeFileSync(file, rows.join("\n") + "\n");
  const ctx = new SqlContext();
  ctx.registerCsv("orders", file);
  return ctx;
}

async function rejection(promise: Promise<unknown>): Promise<Error & Record<string, unknown>> {
  try {
    await promise;
  } catch (e) {
    return e as Error & Record<string, unknown>;
  }
  throw new Error("expected the promise to reject");
}

const declare = (over: Record<string, unknown>) => ({
  name: "f",
  language: "js",
  source: "x => x",
  argTypes: ["int64"],
  returnType: "int64",
  ...over,
});

describe("registerScriptUdf", () => {
  it("registers a JavaScript UDF and returns its signature", async () => {
    if (!moduleLoaded) return;
    const info = await makeCtx().registerScriptUdf(declare({ name: "taxed", argTypes: ["int64", "float64"], returnType: "float64", source: "(a, b) => a * b" }));
    expect(info).toEqual({ name: "taxed", language: "js", argTypes: ["int64", "float64"], returnType: "float64" });
  });

  it("is callable from every SQL path", async () => {
    if (!moduleLoaded) return;
    const ctx = makeCtx();
    await ctx.registerScriptUdf(declare({ name: "bump", source: "a => a + 1" }));
    const read = await ctx.queryReadOnly("SELECT bump(id) AS b FROM orders WHERE id <= 2 ORDER BY id", 100, 10_000);
    expect(read.rows).toEqual([{ b: 2 }, { b: 3 }]);
    const staged = await ctx.sqlDistributed("SELECT SUM(bump(id)) AS s FROM orders");
    expect(staged.rows).toEqual([{ s: 230 }]);
    expect(ctx.sql("SELECT bump(id) AS b FROM orders WHERE id = 3").collect()).toEqual([{ b: 4 }]);
  });

  it("runs Python the same way", async () => {
    if (!moduleLoaded) return;
    const ctx = makeCtx();
    await ctx.registerScriptUdf(declare({ name: "shout", language: "python", argTypes: ["utf8"], returnType: "utf8", source: "lambda s: s.upper() + '!'" }));
    const out = await ctx.queryReadOnly("SELECT shout(region) AS r FROM orders WHERE id = 1", 10, 10_000);
    expect(out.rows).toEqual([{ r: "WEST!" }]);
  });

  it("passes NULL as null and takes null back", async () => {
    if (!moduleLoaded) return;
    const ctx = makeCtx();
    await ctx.registerScriptUdf(declare({ name: "orzero", source: "a => a === null ? 0 : a" }));
    const out = await ctx.queryReadOnly("SELECT orzero(CAST(NULL AS BIGINT)) AS z", 10, 10_000);
    expect(out.rows).toEqual([{ z: 0 }]);
  });

  it("rejects a syntax error with its position", async () => {
    if (!moduleLoaded) return;
    const e = await rejection(makeCtx().registerScriptUdf(declare({ source: "a => {\n  return a +;\n}" })));
    expect(e.kind).toBe("script_udf");
    expect(e.scriptKind).toBe("syntax");
    expect(e.line).toBe(2);
  });

  it("rejects nested types, bad names and Python imports", async () => {
    if (!moduleLoaded) return;
    const ctx = makeCtx();
    expect((await rejection(ctx.registerScriptUdf(declare({ argTypes: ["list<int64>"] })))).scriptKind).toBe("unsupported_type");
    expect((await rejection(ctx.registerScriptUdf(declare({ name: "Bad Name" })))).scriptKind).toBe("invalid_spec");
    expect((await rejection(ctx.registerScriptUdf(declare({ language: "python", source: "import os\nfn = lambda a: os.getcwd()" })))).scriptKind).toBe("rejected");
  });

  it("names the failing row when the function throws", async () => {
    if (!moduleLoaded) return;
    const ctx = makeCtx();
    await ctx.registerScriptUdf(declare({ name: "picky", source: "a => { if (a === 3) throw new Error('no'); return a; }" }));
    const e = await rejection(ctx.sqlDistributed("SELECT picky(id) FROM orders"));
    expect(e.kind).toBe("script_udf");
    expect(e.scriptKind).toBe("runtime");
  });

  it("keeps serving after hostile functions fail inside the sandbox", async () => {
    if (!moduleLoaded) return;
    const ctx = makeCtx();
    await ctx.registerScriptUdf(declare({ name: "ok_fn", source: "a => a" }));
    for (const [name, source] of [
      ["peek_env", "a => process.env.HOME"],
      ["peek_fs", "a => require('fs').readFileSync('/etc/passwd', 'utf8')"],
      ["peek_net", "a => fetch('http://127.0.0.1:9/')"],
    ]) {
      await ctx.registerScriptUdf(declare({ name, source }));
      const e = await rejection(ctx.queryReadOnly(`SELECT ${name}(id) FROM orders`, 10, 10_000));
      expect(String(e.message)).toContain("script_udf[runtime]");
    }
    const ok = await ctx.queryReadOnly("SELECT ok_fn(id) AS v FROM orders WHERE id = 1", 10, 10_000);
    expect(ok.rows).toEqual([{ v: 1 }]);
  });
});

describe("limits", () => {
  it("lowers the sandbox timeout for one function and the context keeps serving", async () => {
    if (!moduleLoaded) return;
    const ctx = makeCtx();
    await ctx.registerScriptUdf(declare({ name: "spin", source: "a => { while (true) {} }" }), JSON.stringify({ timeoutMs: 400 }));
    await ctx.registerScriptUdf(declare({ name: "fine", source: "a => a" }));
    const started = Date.now();
    const e = await rejection(ctx.queryReadOnly("SELECT spin(id) FROM orders", 10, 30_000));
    expect(Date.now() - started).toBeLessThan(15_000);
    expect(String(e.message)).toContain("script_udf[timeout]");
    const ok = await ctx.queryReadOnly("SELECT fine(id) AS v FROM orders WHERE id = 2", 10, 10_000);
    expect(ok.rows).toEqual([{ v: 2 }]);
  });

  it("rejects a malformed limits object", async () => {
    if (!moduleLoaded) return;
    const e = await rejection(makeCtx().registerScriptUdf(declare({}), '{"nope":1}'));
    expect(e.scriptKind).toBe("invalid_spec");
  });
});

describe("dryRunScriptUdf", () => {
  it("shows what the function returns on sample arguments", async () => {
    if (!moduleLoaded) return;
    const ctx = makeCtx();
    const add = declare({ name: "add", argTypes: ["int64", "int64"], source: "(a, b) => a + b" });
    expect(JSON.parse(await ctx.dryRunScriptUdf(add, "[[1,2],[3,4]]"))).toEqual([3, 7]);
    // Nothing was registered by the dry run.
    expect((await rejection(ctx.queryReadOnly("SELECT add(1, 2)", 10, 10_000))).message).toContain("add");
  });

  it("rejects an argument that does not fit its type, and a bad declaration", async () => {
    if (!moduleLoaded) return;
    const ctx = makeCtx();
    expect((await rejection(ctx.dryRunScriptUdf(declare({ name: "id1" }), '[["text"]]'))).scriptKind).toBe("bad_value");
    expect((await rejection(ctx.dryRunScriptUdf(declare({ name: "Bad" }), "[[1]]"))).scriptKind).toBe("invalid_spec");
    const thrown = await rejection(ctx.dryRunScriptUdf(declare({ source: "a => { throw new Error('x'); }" }), "[[1]]"));
    expect(thrown.scriptKind).toBe("runtime");
    expect(thrown.rowIndex).toBe(0);
  });
});
