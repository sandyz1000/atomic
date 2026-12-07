import { closeSync, lstatSync, openSync, readSync, readdirSync, realpathSync, statSync } from "node:fs";
import { isAbsolute, join, relative, resolve, sep } from "node:path";
import { StringDecoder } from "node:string_decoder";

export class PathPolicyError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "PathPolicyError";
  }
}

/** Characters DataFusion would treat as a glob, which could widen a registered path. */
const GLOB_CHARS = /[*?[\]{}]/;
const SCHEME = /^[A-Za-z][A-Za-z0-9+.-]*:\/\//;
const MAX_DIRECTORY_ENTRIES = 10_000;

export interface HeadResult {
  path: string;
  lines: string[];
  truncated: boolean;
}

/**
 * The directories the file tools may touch. Every request is canonicalized with
 * `realpath` before the containment check, so `..` segments and symlinks cannot lead
 * outside a root, and the engine is handed the canonical path rather than the request.
 */
export class DataRoots {
  readonly roots: string[];

  constructor(roots: string[]) {
    this.roots = roots.map((root) => {
      try {
        return realpathSync.native(root);
      } catch {
        throw new PathPolicyError(`Data root '${root}' does not exist or is not accessible`);
      }
    });
    if (this.roots.length === 0) throw new PathPolicyError("At least one data root is required");
  }

  private contains(canonical: string): boolean {
    return this.roots.some((root) => {
      const rel = relative(root, canonical);
      return rel === "" || (rel !== ".." && !rel.startsWith(`..${sep}`) && !isAbsolute(rel));
    });
  }

  private denied(requested: string): PathPolicyError {
    return new PathPolicyError(
      `Path '${requested}' is outside the allowed data roots or does not exist. Allowed roots: ${this.roots.join(", ")}`,
    );
  }

  /** Canonical path of an existing file or directory inside a data root. */
  resolve(requested: string): string {
    if (requested.length === 0 || requested.includes("\0")) throw new PathPolicyError("Path is empty or contains NUL");
    if (SCHEME.test(requested)) throw new PathPolicyError("URLs are not allowed; pass a local path");
    if (GLOB_CHARS.test(requested)) throw new PathPolicyError("Glob characters are not allowed in paths");

    let canonical: string;
    try {
      canonical = realpathSync.native(resolve(requested));
    } catch {
      throw this.denied(requested);
    }
    if (!this.contains(canonical)) throw this.denied(requested);
    return canonical;
  }

  /**
   * Like `resolve`, and for a directory also checks every entry beneath it: a symlink
   * inside an allowed directory must not lead out of the roots either.
   */
  resolveSource(requested: string): string {
    const canonical = this.resolve(requested);
    if (statSync(canonical).isDirectory()) this.checkTree(canonical, requested, { seen: 0 });
    return canonical;
  }

  private checkTree(dir: string, requested: string, budget: { seen: number }): void {
    for (const entry of readdirSync(dir)) {
      budget.seen += 1;
      if (budget.seen > MAX_DIRECTORY_ENTRIES) {
        throw new PathPolicyError(`Directory '${requested}' has more than ${MAX_DIRECTORY_ENTRIES} entries`);
      }
      const child = join(dir, entry);
      if (lstatSync(child).isSymbolicLink()) {
        let target: string;
        try {
          target = realpathSync.native(child);
        } catch {
          throw this.denied(child);
        }
        if (!this.contains(target)) throw this.denied(child);
        if (statSync(target).isDirectory()) this.checkTree(target, requested, budget);
      } else if (lstatSync(child).isDirectory()) {
        this.checkTree(child, requested, budget);
      }
    }
  }

  /** First `lines` lines of a file, reading at most `maxBytes` from disk. */
  readHead(requested: string, lines: number, maxBytes: number): HeadResult {
    const canonical = this.resolve(requested);
    if (statSync(canonical).isDirectory()) throw new PathPolicyError(`${requested} is a directory; pass a file.`);

    const fd = openSync(canonical, "r");
    let bytesRead: number;
    let fileSize: number;
    const buffer = Buffer.alloc(maxBytes);
    try {
      bytesRead = readSync(fd, buffer, 0, maxBytes, 0);
      fileSize = statSync(canonical).size;
    } finally {
      closeSync(fd);
    }

    const text = new StringDecoder("utf8").write(buffer.subarray(0, bytesRead));
    const all = text.split("\n");
    const cutMidFile = fileSize > bytesRead;
    // The last piece is a partial line when the read stopped early, or an empty string after a final newline.
    all.pop();
    if (!cutMidFile && !text.endsWith("\n") && text.length > 0) all.push(text.slice(text.lastIndexOf("\n") + 1));
    return {
      path: requested,
      lines: all.slice(0, lines),
      truncated: all.length > lines || cutMidFile,
    };
  }
}
