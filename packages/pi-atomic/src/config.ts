import { delimiter, isAbsolute } from "node:path";
import { parseClusterConfig, type ClusterConfig } from "./cluster";

export class ConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "ConfigError";
  }
}

export interface HttpConfig {
  host: string;
  port: number;
  /** Bearer token clients must present. Required whenever `host` is not loopback. */
  token?: string;
  /** Host header names (with or without port) the server answers to. */
  allowedHosts: string[];
  /** Origin header values accepted when a client sends one. */
  allowedOrigins: string[];
  maxSessions: number;
}

export interface ServerConfig {
  transport: "stdio" | "http";
  /** Directories the file tools may read from, as given (canonicalized by `DataRoots`). */
  dataRoots: string[];
  http: HttpConfig;
  sql: {
    maxRows: number;
    timeoutMs: number;
    /**
     * Run `atomic_sql` as stages on the cluster's workers. Opt-in (beta) and only meaningful
     * with `cluster`; see `ATOMIC_MCP_SQL_DISTRIBUTED`.
     */
    distributed: boolean;
    /** Memory pool of each distributed stage task, in bytes; `undefined` leaves it unlimited. */
    taskMemoryBytes?: number;
  };
  handles: { ttlMs: number; maxBytes: number };
  task: { timeoutMs: number };
  /** Agent-written code (`atomic_transform`). */
  agentCode: AgentCodeConfig;
  cluster?: ClusterConfig;
}

export interface AgentCodeConfig {
  /** Whether `atomic_transform` is registered at all. */
  enabled: boolean;
  /** Lowered wall-clock limit per job, in seconds; `undefined` keeps the engine's own limit. */
  timeoutSecs?: number;
  /** Lowered heap limit per job, in MiB; `undefined` keeps the engine's own limit. */
  heapMb?: number;
  /** Most rows a caller may pass inline instead of by handle. */
  maxInlineRows: number;
  /** Most distinct functions `atomic_define_udf` may keep registered; redefining a name is free. */
  maxUdfs: number;
}

/** The engine's default limits (`SandboxLimits::default`); `ATOMIC_CODE_*` can only lower what applies. */
export const ENGINE_CODE_TIMEOUT_SECS = 60;
export const ENGINE_CODE_HEAP_MB = 256;

export type Env = Record<string, string | undefined>;

const MIN_TOKEN_LENGTH = 16;

export function isLoopbackHost(host: string): boolean {
  const bare = host.replace(/^\[|\]$/g, "").toLowerCase();
  return bare === "::1" || bare === "localhost" || /^127(\.\d{1,3}){3}$/.test(bare);
}

function intVar(env: Env, name: string, fallback: number, min: number, max: number): number {
  const raw = env[name];
  if (raw === undefined || raw === "") return fallback;
  if (!/^\d+$/.test(raw)) throw new ConfigError(`${name} must be a non-negative integer, got '${raw}'`);
  const value = Number(raw);
  if (value < min || value > max) throw new ConfigError(`${name} must be between ${min} and ${max}, got ${value}`);
  return value;
}

function optionalIntVar(env: Env, name: string, min: number, max: number): number | undefined {
  const raw = env[name];
  if (raw === undefined || raw === "") return undefined;
  return intVar(env, name, min, min, max);
}

function boolVar(env: Env, name: string): boolean | undefined {
  const raw = env[name]?.trim().toLowerCase();
  if (raw === undefined || raw === "") return undefined;
  if (raw === "1" || raw === "true") return true;
  if (raw === "0" || raw === "false") return false;
  throw new ConfigError(`${name} must be 0 or 1, got '${env[name]}'`);
}

/**
 * The limit the engine applies when the server passes none: its `ATOMIC_CODE_*` variable
 * when that is a lower positive integer, else its default. The server's own settings may
 * only go below this.
 */
function engineCodeCap(env: Env, name: string, fallback: number): number {
  const raw = env[name]?.trim();
  const value = raw !== undefined && /^\d+$/.test(raw) ? Number(raw) : 0;
  return value > 0 ? Math.min(value, fallback) : fallback;
}

function listVar(env: Env, name: string, separator: string): string[] {
  return (env[name] ?? "")
    .split(separator)
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
}

export function loadConfig(env: Env = process.env, cwd: string = process.cwd()): ServerConfig {
  const transport = env.ATOMIC_TRANSPORT ?? "stdio";
  if (transport !== "stdio" && transport !== "http") {
    throw new ConfigError(`ATOMIC_TRANSPORT must be 'stdio' or 'http', got '${transport}'`);
  }

  const dataRoots = listVar(env, "ATOMIC_MCP_DATA_ROOTS", delimiter);
  for (const root of dataRoots) {
    if (!isAbsolute(root)) throw new ConfigError(`ATOMIC_MCP_DATA_ROOTS entries must be absolute paths, got '${root}'`);
  }

  const host = env.ATOMIC_HTTP_HOST?.trim() || "127.0.0.1";
  const token = env.ATOMIC_MCP_AUTH_TOKEN || undefined;
  if (token !== undefined && token.length < MIN_TOKEN_LENGTH) {
    throw new ConfigError(`ATOMIC_MCP_AUTH_TOKEN must be at least ${MIN_TOKEN_LENGTH} characters`);
  }

  const configuredHosts = listVar(env, "ATOMIC_MCP_ALLOWED_HOSTS", ",");
  if (transport === "http" && !isLoopbackHost(host)) {
    if (token === undefined) {
      throw new ConfigError(
        `Binding HTTP to non-loopback host '${host}' requires ATOMIC_MCP_AUTH_TOKEN (at least ${MIN_TOKEN_LENGTH} characters)`,
      );
    }
    if (configuredHosts.length === 0) {
      throw new ConfigError(
        `Binding HTTP to non-loopback host '${host}' requires ATOMIC_MCP_ALLOWED_HOSTS (the Host header names clients use)`,
      );
    }
  }

  const clusterRaw = env.ATOMIC_MCP_CLUSTER;
  const cluster = clusterRaw === undefined || clusterRaw.trim() === "" ? undefined : parseClusterConfig(clusterRaw);
  const distributedSql = boolVar(env, "ATOMIC_MCP_SQL_DISTRIBUTED") ?? false;
  if (distributedSql && cluster === undefined) {
    throw new ConfigError("ATOMIC_MCP_SQL_DISTRIBUTED=1 requires ATOMIC_MCP_CLUSTER: distributed SQL runs on the cluster's workers");
  }

  // Agent code is on for a local client (stdio, or HTTP on loopback). A server reachable from
  // other hosts must be opted in explicitly with ATOMIC_MCP_AGENT_CODE=1.
  const remote = transport === "http" && !isLoopbackHost(host);
  const agentCode: AgentCodeConfig = {
    enabled: boolVar(env, "ATOMIC_MCP_AGENT_CODE") ?? !remote,
    timeoutSecs: optionalIntVar(env, "ATOMIC_MCP_CODE_TIMEOUT_SECS", 1, engineCodeCap(env, "ATOMIC_CODE_TIMEOUT_SECS", ENGINE_CODE_TIMEOUT_SECS)),
    heapMb: optionalIntVar(env, "ATOMIC_MCP_CODE_HEAP_MB", 8, engineCodeCap(env, "ATOMIC_CODE_HEAP_MB", ENGINE_CODE_HEAP_MB)),
    maxInlineRows: intVar(env, "ATOMIC_MCP_CODE_MAX_INLINE_ROWS", 1000, 1, 100_000),
    maxUdfs: intVar(env, "ATOMIC_MCP_MAX_UDFS", 32, 1, 1000),
  };

  return {
    transport,
    dataRoots: dataRoots.length > 0 ? dataRoots : [cwd],
    http: {
      host,
      port: intVar(env, "ATOMIC_HTTP_PORT", 3000, 0, 65535),
      token,
      allowedHosts: configuredHosts.length > 0 ? configuredHosts : ["localhost", "127.0.0.1", "[::1]"],
      allowedOrigins: listVar(env, "ATOMIC_MCP_ALLOWED_ORIGINS", ","),
      maxSessions: intVar(env, "ATOMIC_MCP_MAX_SESSIONS", 64, 1, 10_000),
    },
    sql: {
      maxRows: intVar(env, "ATOMIC_MCP_SQL_MAX_ROWS", 10_000, 1, 10_000_000),
      timeoutMs: intVar(env, "ATOMIC_MCP_SQL_TIMEOUT_MS", 30_000, 1, 3_600_000),
      distributed: distributedSql,
      taskMemoryBytes: optionalIntVar(env, "ATOMIC_MCP_SQL_TASK_MEMORY_BYTES", 1, Number.MAX_SAFE_INTEGER),
    },
    handles: {
      ttlMs: intVar(env, "ATOMIC_MCP_HANDLE_TTL_MS", 15 * 60_000, 1, 7 * 24 * 3_600_000),
      maxBytes: intVar(env, "ATOMIC_MCP_HANDLE_MAX_BYTES", 256 * 1024 * 1024, 1, Number.MAX_SAFE_INTEGER),
    },
    task: { timeoutMs: intVar(env, "ATOMIC_MCP_TASK_TIMEOUT_MS", 60_000, 1, 3_600_000) },
    agentCode,
    cluster,
  };
}
