import { accessSync, constants } from "node:fs";
import { isAbsolute } from "node:path";
import { z } from "zod";

export class ClusterConfigError extends Error {
  constructor(message: string) {
    super(`ATOMIC_MCP_CLUSTER: ${message}`);
    this.name = "ClusterConfigError";
  }
}

const IPV4 = /^(25[0-5]|2[0-4]\d|1?\d?\d)(\.(25[0-5]|2[0-4]\d|1?\d?\d)){3}$/;
const DEFAULT_DRIVER_PORT = 10_000;
const MIN_TOKEN_LENGTH = 16;

function validPort(value: string): boolean {
  return /^\d+$/.test(value) && Number(value) >= 1 && Number(value) <= 65535;
}

/** `ip` or `ip:port`, IPv4 only because the engine's `ATOMIC_LOCAL_IP` is an IPv4 address. */
const driverSchema = z.string().refine((value) => {
  const [ip, port, ...rest] = value.split(":");
  return rest.length === 0 && IPV4.test(ip ?? "") && (port === undefined || validPort(port));
}, "driver must be an IPv4 address, optionally followed by :port");

/** `user@ip:port`, the form the engine's hosts file uses for workers. */
const workerSchema = z.string().refine((value) => {
  const match = /^([A-Za-z0-9_.-]+)@([^:@]+):(\d+)$/.exec(value);
  return match !== null && IPV4.test(match[2] ?? "") && validPort(match[3] ?? "");
}, "each worker must look like user@ipv4:port");

const clusterSchema = z
  .object({
    driver: driverSchema,
    workers: z.array(workerSchema).min(1, "workers must list at least one worker"),
    token: z.string().min(MIN_TOKEN_LENGTH, `token must be at least ${MIN_TOKEN_LENGTH} characters`),
    tls: z.object({ caCert: z.string(), cert: z.string(), key: z.string() }).strict().optional(),
  })
  .strict();

export interface ClusterConfig {
  /** IPv4 of this driver, as workers reach it. */
  driverIp: string;
  driverPort: number;
  /** `user@ip:port` entries. */
  workers: string[];
  token: string;
  tls?: { caCert: string; cert: string; key: string };
}

function assertReadableFile(label: string, path: string): void {
  if (!isAbsolute(path)) throw new ClusterConfigError(`tls.${label} must be an absolute path`);
  try {
    accessSync(path, constants.R_OK);
  } catch {
    throw new ClusterConfigError(`tls.${label} '${path}' is not readable`);
  }
}

/**
 * Parse the `ATOMIC_MCP_CLUSTER` JSON document:
 * `{ "driver": "10.0.0.5", "workers": ["atomic@10.0.0.6:10001"], "token": "...", "tls": { "caCert", "cert", "key" } }`.
 */
export function parseClusterConfig(raw: string, checkFiles = true): ClusterConfig {
  let value: unknown;
  try {
    value = JSON.parse(raw);
  } catch {
    throw new ClusterConfigError("value is not valid JSON");
  }
  const parsed = clusterSchema.safeParse(value);
  if (!parsed.success) {
    const detail = parsed.error.issues.map((i) => `${i.path.join(".") || "(root)"}: ${i.message}`).join("; ");
    throw new ClusterConfigError(detail);
  }
  const { driver, workers, token, tls } = parsed.data;
  if (tls !== undefined && checkFiles) {
    assertReadableFile("caCert", tls.caCert);
    assertReadableFile("cert", tls.cert);
    assertReadableFile("key", tls.key);
  }
  const [driverIp = "", driverPort] = driver.split(":");
  return {
    driverIp,
    driverPort: driverPort === undefined ? DEFAULT_DRIVER_PORT : Number(driverPort),
    workers,
    token,
    tls,
  };
}

/** The environment the engine's `Context::from_env()` reads. */
export function clusterEngineEnv(cluster: ClusterConfig): Record<string, string> {
  const env: Record<string, string> = {
    ATOMIC_DEPLOYMENT_MODE: "distributed",
    ATOMIC_LOCAL_IP: cluster.driverIp,
    ATOMIC_AUTH_TOKEN: cluster.token,
  };
  if (cluster.tls !== undefined) {
    env.ATOMIC_TLS_CA_CERT = cluster.tls.caCert;
    env.ATOMIC_TLS_CERT = cluster.tls.cert;
    env.ATOMIC_TLS_KEY = cluster.tls.key;
  }
  return env;
}

/** Contents of the `hosts.conf` the engine reads from the home directory to find workers. */
export function clusterHostsFile(cluster: ClusterConfig): string {
  const slaves = cluster.workers.map((w) => JSON.stringify(w)).join(", ");
  return `master = ${JSON.stringify(`${cluster.driverIp}:${cluster.driverPort}`)}\nslaves = [${slaves}]\n`;
}
