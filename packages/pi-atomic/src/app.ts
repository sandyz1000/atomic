import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import "../tasks/index";
import { clusterEngineEnv, clusterHostsFile, type ClusterConfig } from "./cluster";
import type { ServerConfig } from "./config";
import { DataRoots } from "./data_roots";
import type { ServerDeps } from "./deps";
import { registerTaskTools } from "./dispatch";
import { HandleStore } from "./handles";
import { registerDefineUdfTool } from "./define_udf";
import { registerIntrospectTools } from "./introspect";
import { DisabledCodeEngine, NativeCodeEngine } from "./native_code_engine";
import { NativeSqlEngine } from "./native_engine";
import { WorkerTaskRunner } from "./task_runner";
import { UdfRegistry } from "./udfs";
import { registerFixedTools } from "./tools";
import { registerTransformTool } from "./transform";

export function buildServer(deps: ServerDeps): McpServer {
  const server = new McpServer({ name: "pi-atomic", version: "0.1.0-beta.1" });
  registerFixedTools(server, deps);
  registerIntrospectTools(server, deps);
  registerTaskTools(server, deps);
  // Agent-written code is a beta feature behind a switch; when off the tool does not exist.
  if (deps.config.agentCode.enabled) {
    registerTransformTool(server, deps);
    registerDefineUdfTool(server, deps);
  }
  return server;
}

/**
 * Point the engine at a remote cluster. The engine reads its settings from the environment
 * and finds workers in `hosts.conf` under the home directory, so the worker list is written
 * to a private directory that then becomes the process's home.
 */
function applyCluster(cluster: ClusterConfig): void {
  Object.assign(process.env, clusterEngineEnv(cluster));
  const home = mkdtempSync(join(tmpdir(), "pi-atomic-"));
  writeFileSync(join(home, "hosts.conf"), clusterHostsFile(cluster), { mode: 0o600 });
  process.env.HOME = home;
  process.env.USERPROFILE = home;
}

export function nativeDeps(config: ServerConfig): ServerDeps {
  if (config.cluster !== undefined) applyCluster(config.cluster);
  return {
    config,
    sql: new NativeSqlEngine({ distributed: config.sql.distributed }),
    tasks: new WorkerTaskRunner(),
    // Built only when the tool will be registered, so an older binding without the sandbox API
    // still serves everything else.
    code: config.agentCode.enabled ? new NativeCodeEngine() : new DisabledCodeEngine(),
    handles: new HandleStore(config.handles),
    roots: new DataRoots(config.dataRoots),
    udfs: new UdfRegistry(config.agentCode.maxUdfs),
  };
}
