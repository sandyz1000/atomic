import type { ServerConfig } from "./config";
import type { DataRoots } from "./data_roots";
import type { CodeEngine, SqlEngine, TaskRunner } from "./engine";
import type { HandleStore } from "./handles";

/** Everything the tools depend on, injected so tests can swap the engine for a mock. */
export interface ServerDeps {
  config: ServerConfig;
  sql: SqlEngine;
  tasks: TaskRunner;
  /** Sandbox for agent-written code; used only when `config.agentCode.enabled`. */
  code: CodeEngine;
  handles: HandleStore;
  roots: DataRoots;
}
