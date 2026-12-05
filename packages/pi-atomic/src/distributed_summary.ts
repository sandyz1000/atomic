import type { DistributedResult, StageStats } from "./engine";

/** Stages listed in a tool result; a deeper plan is cut and says so. */
export const MAX_SUMMARY_STAGES = 50;
/** Bytes of plan text `atomic_explain` returns. */
export const MAX_PLAN_BYTES = 16 * 1024;

/** Keywords of statements that plan as a query. `EXPLAIN`, `DESCRIBE` and `SHOW` stay on the driver path. */
const STAGEABLE = new Set(["select", "with", "values", "table"]);

/** Drop leading whitespace and SQL comments, as `assertReadOnlySql` does before it reads the keyword. */
function firstKeyword(sql: string): string | undefined {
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
      return /^[A-Za-z]+/.exec(trimmed)?.[0]?.toLowerCase();
    }
  }
}

/** Whether a read-only statement is a query the engine can split into stages. */
export function isStageable(sql: string): boolean {
  const keyword = firstKeyword(sql);
  return keyword !== undefined && STAGEABLE.has(keyword);
}

/** `text` cut to `maxBytes` of UTF-8 on a line boundary where possible. */
export function boundText(text: string, maxBytes: number): { text: string; truncated: boolean } {
  if (Buffer.byteLength(text, "utf8") <= maxBytes) return { text, truncated: false };
  let cut = Buffer.from(text, "utf8").subarray(0, maxBytes).toString("utf8").replace(/�$/, "");
  const newline = cut.lastIndexOf("\n");
  if (newline > 0) cut = cut.slice(0, newline);
  return { text: cut, truncated: true };
}

export interface StageSummary {
  stage: number;
  tasks: number;
  dispatched: number;
  reruns: number;
  /** Distinct workers that ran tasks of the stage. */
  workers: number;
  bytesToDriver: number;
}

function summarizeStage(stats: StageStats): StageSummary {
  return {
    stage: stats.stageId,
    tasks: stats.taskCount,
    dispatched: stats.dispatched,
    reruns: stats.reruns,
    workers: Object.keys(stats.workers).length,
    bytesToDriver: stats.bytesToDriver,
  };
}

/** The `Stage N: tasks=..., inputs=[...], output=...` header lines of a plan, one per stage. */
export function stageHeaders(plan: string): string[] {
  return plan.split("\n").filter((line) => line.startsWith("Stage "));
}

/**
 * What the agent sees of a distributed run: where it ran, the stage headers of the plan and
 * per-stage task counts. Full plan text is `atomic_explain`'s job, so this stays small.
 */
export function distributedSummary(result: DistributedResult): Record<string, unknown> {
  const headers = stageHeaders(result.plan);
  return {
    placement: result.placement,
    stageCount: headers.length,
    stagePlan: headers.slice(0, MAX_SUMMARY_STAGES),
    stages: result.stages.slice(0, MAX_SUMMARY_STAGES).map(summarizeStage),
    ...(headers.length > MAX_SUMMARY_STAGES || result.stages.length > MAX_SUMMARY_STAGES ? { listTruncated: true } : {}),
  };
}
