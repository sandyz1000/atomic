import type { HandleStore } from "./handles";

/** Rows shown inline in a tool response; the rest stay behind a handle. */
export const PREVIEW_ROWS = 20;

export interface ToolResult {
  [key: string]: unknown;
  content: { type: "text"; text: string }[];
  isError?: boolean;
}

export function json(payload: unknown): ToolResult {
  return { content: [{ type: "text", text: JSON.stringify(payload) }] };
}

export function fail(message: string): ToolResult {
  return { content: [{ type: "text", text: message }], isError: true };
}

export function errorMessage(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

/**
 * Store `rows` behind a handle and return the handle with a preview. When the rows are
 * larger than the handle store's whole budget no handle is issued, and the response says so.
 */
export function rowsPayload(handles: HandleStore, rows: unknown[]): Record<string, unknown> {
  const handle = handles.store(rows);
  return {
    ...(handle === undefined
      ? { handle: null, note: "Result exceeds the server's handle budget; only the preview is available." }
      : { handle }),
    previewRows: rows.slice(0, PREVIEW_ROWS),
    rowCount: rows.length,
  };
}
