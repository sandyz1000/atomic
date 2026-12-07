export class SqlPolicyError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "SqlPolicyError";
  }
}

const QUERY_KEYWORDS = new Set(["select", "with", "values", "describe", "show", "table"]);
const EXPLAIN_MODIFIERS = new Set(["analyze", "verbose"]);

/** Drop leading whitespace and SQL comments so a comment cannot hide the statement keyword. */
function stripLeading(sql: string): string {
  let rest = sql;
  for (;;) {
    const trimmed = rest.replace(/^\s+/, "");
    if (trimmed.startsWith("--")) {
      const newline = trimmed.indexOf("\n");
      rest = newline === -1 ? "" : trimmed.slice(newline + 1);
    } else if (trimmed.startsWith("/*")) {
      const end = trimmed.indexOf("*/");
      rest = end === -1 ? "" : trimmed.slice(end + 2);
    } else {
      return trimmed;
    }
  }
}

/** True when a `;` outside quotes and comments is followed by more SQL. */
function hasSecondStatement(sql: string): boolean {
  let quote: string | undefined;
  for (let i = 0; i < sql.length; i++) {
    const c = sql[i]!;
    if (quote !== undefined) {
      if (c === quote) quote = undefined;
    } else if (c === "'" || c === '"') {
      quote = c;
    } else if (c === "-" && sql[i + 1] === "-") {
      const newline = sql.indexOf("\n", i);
      if (newline === -1) return false;
      i = newline;
    } else if (c === "/" && sql[i + 1] === "*") {
      const end = sql.indexOf("*/", i + 2);
      if (end === -1) return false;
      i = end + 1;
    } else if (c === ";") {
      return stripLeading(sql.slice(i + 1).replace(/^[\s;]+/, "")).length > 0;
    }
  }
  return false;
}

function reject(detail: string): never {
  throw new SqlPolicyError(
    `Only read-only queries are allowed (SELECT, WITH, EXPLAIN); ${detail}. DDL, COPY, INSERT and SET statements are rejected.`,
  );
}

/**
 * First line of defense for statements an agent supplies: a single query statement, with
 * `EXPLAIN` (and `EXPLAIN ANALYZE`) only wrapping another query. The engine enforces the
 * same rule with DataFusion's read-only options, which is the authoritative check; this one
 * turns obvious writes away before they reach the engine and gives the agent a clear message.
 */
export function assertReadOnlySql(sql: string): void {
  if (hasSecondStatement(sql)) reject("found more than one statement");

  let rest = stripLeading(sql);
  for (;;) {
    const keyword = /^[A-Za-z]+/.exec(rest)?.[0]?.toLowerCase();
    if (keyword === "explain") {
      rest = stripLeading(rest.slice("explain".length));
      let modifier = /^[A-Za-z]+/.exec(rest)?.[0]?.toLowerCase();
      while (modifier !== undefined && EXPLAIN_MODIFIERS.has(modifier)) {
        rest = stripLeading(rest.slice(modifier.length));
        modifier = /^[A-Za-z]+/.exec(rest)?.[0]?.toLowerCase();
      }
      continue;
    }
    if (keyword === undefined || !QUERY_KEYWORDS.has(keyword)) reject(`got '${keyword ?? rest.slice(0, 20)}'`);
    return;
  }
}
