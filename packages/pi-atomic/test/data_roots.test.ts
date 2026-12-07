import { mkdirSync, symlinkSync, truncateSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { beforeAll, describe, expect, it } from "vitest";
import { DataRoots, PathPolicyError } from "../src/data_roots";
import { tempRoot } from "./helpers/harness";

let root: string;
let outside: string;
let roots: DataRoots;

beforeAll(() => {
  root = tempRoot("roots-in-");
  outside = tempRoot("roots-out-");
  writeFileSync(join(root, "orders.csv"), "id,total\n1,10\n2,20\n3,30\n");
  writeFileSync(join(outside, "secret.txt"), "top secret\n");
  mkdirSync(join(root, "sub"));
  writeFileSync(join(root, "sub", "a.csv"), "x\n1\n");
  symlinkSync(join(outside, "secret.txt"), join(root, "link-to-secret"));
  symlinkSync(outside, join(root, "link-to-dir"));
  mkdirSync(join(root, "tree"));
  symlinkSync(join(outside, "secret.txt"), join(root, "tree", "sneaky.csv"));
  roots = new DataRoots([root]);
});

describe("DataRoots.resolve", () => {
  it("accepts a file inside the root", () => {
    expect(roots.resolve(join(root, "orders.csv"))).toBe(join(root, "orders.csv"));
  });

  it("rejects dot-dot traversal", () => {
    expect(() => roots.resolve(join(root, "..", "etc", "passwd"))).toThrow(PathPolicyError);
    expect(() => roots.resolve(`${root}/sub/../../${outside.split("/").pop()}/secret.txt`)).toThrow(PathPolicyError);
  });

  it("allows dot-dot that stays inside the root", () => {
    expect(roots.resolve(join(root, "sub", "..", "orders.csv"))).toBe(join(root, "orders.csv"));
  });

  it("rejects /etc/passwd", () => {
    expect(() => roots.resolve("/etc/passwd")).toThrow(PathPolicyError);
  });

  it("rejects a symlink that leaves the root", () => {
    expect(() => roots.resolve(join(root, "link-to-secret"))).toThrow(PathPolicyError);
    expect(() => roots.resolve(join(root, "link-to-dir", "secret.txt"))).toThrow(PathPolicyError);
  });

  it("rejects URLs, globs, NUL and empty paths", () => {
    expect(() => roots.resolve("file:///etc/passwd")).toThrow(/URLs/);
    expect(() => roots.resolve("s3://bucket/key")).toThrow(/URLs/);
    expect(() => roots.resolve(join(root, "*.csv"))).toThrow(/Glob/);
    expect(() => roots.resolve(`${join(root, "orders.csv")}\0.txt`)).toThrow(PathPolicyError);
    expect(() => roots.resolve("")).toThrow(PathPolicyError);
  });

  it("rejects a sibling directory that shares the root's prefix", () => {
    const sibling = `${root}-evil`;
    mkdirSync(sibling);
    writeFileSync(join(sibling, "x.csv"), "x\n");
    expect(() => roots.resolve(join(sibling, "x.csv"))).toThrow(PathPolicyError);
  });
});

describe("DataRoots.resolveSource", () => {
  it("rejects a directory holding a symlink that escapes", () => {
    expect(() => roots.resolveSource(join(root, "tree"))).toThrow(PathPolicyError);
  });

  it("accepts a clean directory", () => {
    expect(roots.resolveSource(join(root, "sub"))).toBe(join(root, "sub"));
  });
});

describe("DataRoots.readHead", () => {
  it("returns the first lines", () => {
    const head = roots.readHead(join(root, "orders.csv"), 2, 1024);
    expect(head.lines).toEqual(["id,total", "1,10"]);
    expect(head.truncated).toBe(true);
  });

  it("reports a fully read file as not truncated", () => {
    const head = roots.readHead(join(root, "orders.csv"), 50, 1024);
    expect(head.lines).toHaveLength(4);
    expect(head.truncated).toBe(false);
  });

  it("refuses a directory", () => {
    expect(() => roots.readHead(join(root, "sub"), 5, 1024)).toThrow(/directory/);
  });

  it("refuses paths outside the roots", () => {
    expect(() => roots.readHead("/etc/passwd", 5, 1024)).toThrow(PathPolicyError);
  });

  it("reads a huge file without loading it", () => {
    const big = join(root, "big.bin");
    writeFileSync(big, "");
    truncateSync(big, 3 * 1024 * 1024 * 1024);
    const before = process.memoryUsage();
    const started = Date.now();
    const head = roots.readHead(big, 10, 64 * 1024);
    const after = process.memoryUsage();
    expect(head.truncated).toBe(true);
    expect(after.arrayBuffers - before.arrayBuffers).toBeLessThan(8 * 1024 * 1024);
    expect(after.rss - before.rss).toBeLessThan(64 * 1024 * 1024);
    expect(Date.now() - started).toBeLessThan(2000);
  });
});
