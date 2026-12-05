import type { CodeEngine, CodeError, CodeLanguage, CodeLimits, CodeOp, CodeOutcome } from "./engine";

type Binding = Pick<typeof import("@atomic-compute/js"), "sandboxTransform" | "sandboxDryRun" | "sandboxValidate">;

export function limitsJson(limits: CodeLimits): string | undefined {
  const patch: Record<string, number> = {};
  if (limits.timeoutMs !== undefined) patch.timeoutMs = limits.timeoutMs;
  if (limits.heapMb !== undefined) patch.heapMb = limits.heapMb;
  return Object.keys(patch).length === 0 ? undefined : JSON.stringify(patch);
}

interface Envelope {
  ok: boolean;
  rows?: unknown[];
  rowsIn?: number;
  rowsOut?: number;
  durationMs?: number;
  error?: Partial<CodeError>;
}

function parseOutcome(text: string): CodeOutcome {
  const parsed = JSON.parse(text) as Envelope;
  if (parsed.ok) {
    // `sandboxValidate` answers `{"ok":true}` with no rows.
    const rows = parsed.rows ?? [];
    return { ok: true, rows, rowsIn: parsed.rowsIn ?? 0, rowsOut: parsed.rowsOut ?? rows.length, durationMs: parsed.durationMs ?? 0 };
  }
  const e = parsed.error ?? {};
  return {
    ok: false,
    error: {
      kind: e.kind ?? "internal",
      message: e.message ?? "sandbox returned no error detail",
      line: e.line ?? null,
      column: e.column ?? null,
      rowIndex: e.rowIndex ?? null,
    },
  };
}

/** Stand-in when agent code is switched off; the tool is not registered, so it is never called. */
export class DisabledCodeEngine implements CodeEngine {
  private refuse(): never {
    throw new Error("Agent code is disabled on this server (ATOMIC_MCP_AGENT_CODE).");
  }

  async validate(): Promise<CodeOutcome> {
    return this.refuse();
  }

  async dryRun(): Promise<CodeOutcome> {
    return this.refuse();
  }

  async transform(): Promise<CodeOutcome> {
    return this.refuse();
  }
}

/**
 * `CodeEngine` backed by the native binding's sandbox entry points. Each call runs on the
 * libuv thread pool, so a long job does not block the event loop or other sessions, and the
 * code itself runs in the engine's isolate or subprocess, never in this process. The engine
 * writes the audit line (`ATOMIC_AUDIT_LOG`); this class logs nothing.
 */
export class NativeCodeEngine implements CodeEngine {
  private readonly binding: Binding;

  constructor() {
    // Loaded here, not at module scope, so importing this file does not require the addon.
    this.binding = require("@atomic-compute/js") as Binding;
    if (typeof this.binding.sandboxTransform !== "function") {
      throw new Error("The installed @atomic-compute/js binding has no sandbox API; rebuild it from this repository.");
    }
  }

  async validate(language: CodeLanguage, source: string, limits: CodeLimits): Promise<CodeOutcome> {
    return parseOutcome(await this.binding.sandboxValidate(language, source, limitsJson(limits)));
  }

  async dryRun(language: CodeLanguage, op: CodeOp, source: string, rows: unknown[], limits: CodeLimits): Promise<CodeOutcome> {
    return parseOutcome(await this.binding.sandboxDryRun(language, op, source, JSON.stringify(rows), rows.length, limitsJson(limits)));
  }

  async transform(language: CodeLanguage, op: CodeOp, source: string, rows: unknown[], limits: CodeLimits): Promise<CodeOutcome> {
    return parseOutcome(await this.binding.sandboxTransform(language, op, source, JSON.stringify(rows), limitsJson(limits)));
  }
}
