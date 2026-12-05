import { mkdtempSync, realpathSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { loadConfig, type Env, type ServerConfig } from "../../src/config";
import { DataRoots } from "../../src/data_roots";
import type { ServerDeps } from "../../src/deps";
import { HandleStore } from "../../src/handles";
import { UdfRegistry } from "../../src/udfs";
import { startHttpServer, type RunningHttpServer } from "../../src/http";
import { buildServer } from "../../src/app";
import { MockCodeEngine, MockSqlEngine, WireTaskRunner } from "./mock_engine";

export interface TestDeps extends ServerDeps {
  sql: MockSqlEngine;
  tasks: WireTaskRunner;
  code: MockCodeEngine;
  /** Canonical data root the config allows. */
  root: string;
}

export function tempRoot(prefix = "pi-atomic-test-"): string {
  return realpathSync(mkdtempSync(join(tmpdir(), prefix)));
}

export function makeDeps(env: Env = {}, root: string = tempRoot()): TestDeps {
  const config: ServerConfig = loadConfig({ ATOMIC_MCP_DATA_ROOTS: root, ...env }, root);
  return {
    config,
    sql: new MockSqlEngine(),
    tasks: new WireTaskRunner(),
    code: new MockCodeEngine(),
    handles: new HandleStore(config.handles),
    roots: new DataRoots(config.dataRoots),
    udfs: new UdfRegistry(config.agentCode.maxUdfs),
    root,
  };
}

export interface Connected {
  client: Client;
  close(): Promise<void>;
}

/** Drive the server through the SDK client over the in-memory transport pair. */
export async function connectInMemory(deps: ServerDeps): Promise<Connected> {
  const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
  const server = buildServer(deps);
  const client = new Client({ name: "pi-atomic-test", version: "0.0.0" });
  await Promise.all([server.connect(serverSide), client.connect(clientSide)]);
  return {
    client,
    async close() {
      await client.close();
      await server.close();
    },
  };
}

export interface ConnectedHttp extends Connected {
  running: RunningHttpServer;
}

export async function startHttp(deps: ServerDeps): Promise<RunningHttpServer> {
  return startHttpServer({ ...deps.config.http, port: 0 }, () => buildServer(deps));
}

export async function connectHttp(deps: ServerDeps, token?: string): Promise<ConnectedHttp> {
  const running = await startHttp(deps);
  const client = new Client({ name: "pi-atomic-test", version: "0.0.0" });
  const requestInit = token === undefined ? undefined : { headers: { Authorization: `Bearer ${token}` } };
  await client.connect(new StreamableHTTPClientTransport(new URL(running.url), { requestInit }));
  return {
    client,
    running,
    async close() {
      await client.close();
      await running.close();
    },
  };
}

export interface ToolResponse {
  isError?: boolean;
  content?: unknown;
}

export function textOf(result: ToolResponse): string {
  const content = result.content as { type: string; text: string }[];
  return content[0]?.text ?? "";
}

export function jsonOf<T = any>(result: ToolResponse): T {
  return JSON.parse(textOf(result)) as T;
}

export async function call(client: Client, name: string, args: Record<string, unknown> = {}) {
  return (await client.callTool({ name, arguments: args })) as ToolResponse;
}
