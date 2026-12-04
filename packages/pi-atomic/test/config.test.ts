import { describe, expect, it } from "vitest";
import { clusterEngineEnv, clusterHostsFile, parseClusterConfig, ClusterConfigError } from "../src/cluster";
import { ConfigError, isLoopbackHost, loadConfig } from "../src/config";

const TOKEN = "t".repeat(24);

describe("loadConfig", () => {
  it("defaults to stdio, the working directory and loopback", () => {
    const config = loadConfig({}, "/work");
    expect(config.transport).toBe("stdio");
    expect(config.dataRoots).toEqual(["/work"]);
    expect(config.http.host).toBe("127.0.0.1");
    expect(config.http.token).toBeUndefined();
  });

  it("splits data roots on the path delimiter", () => {
    const config = loadConfig({ ATOMIC_MCP_DATA_ROOTS: "/a:/b" }, "/work");
    expect(config.dataRoots).toEqual(["/a", "/b"]);
  });

  it("rejects relative data roots", () => {
    expect(() => loadConfig({ ATOMIC_MCP_DATA_ROOTS: "data" })).toThrow(ConfigError);
  });

  it("requires a token to bind a non-loopback host", () => {
    const env = { ATOMIC_TRANSPORT: "http", ATOMIC_HTTP_HOST: "0.0.0.0", ATOMIC_MCP_ALLOWED_HOSTS: "mcp.example.com" };
    expect(() => loadConfig(env)).toThrow(/ATOMIC_MCP_AUTH_TOKEN/);
    expect(loadConfig({ ...env, ATOMIC_MCP_AUTH_TOKEN: TOKEN }).http.token).toBe(TOKEN);
  });

  it("requires allowed hosts to bind a non-loopback host", () => {
    const env = { ATOMIC_TRANSPORT: "http", ATOMIC_HTTP_HOST: "0.0.0.0", ATOMIC_MCP_AUTH_TOKEN: TOKEN };
    expect(() => loadConfig(env)).toThrow(/ATOMIC_MCP_ALLOWED_HOSTS/);
  });

  it("rejects a short token", () => {
    expect(() => loadConfig({ ATOMIC_MCP_AUTH_TOKEN: "short" })).toThrow(/at least/);
  });

  it("rejects bad numbers", () => {
    expect(() => loadConfig({ ATOMIC_HTTP_PORT: "70000" })).toThrow(ConfigError);
    expect(() => loadConfig({ ATOMIC_MCP_SQL_MAX_ROWS: "-1" })).toThrow(ConfigError);
    expect(() => loadConfig({ ATOMIC_TRANSPORT: "carrier-pigeon" })).toThrow(ConfigError);
  });

  it("classifies loopback hosts", () => {
    expect(["127.0.0.1", "127.9.9.9", "::1", "[::1]", "localhost"].every(isLoopbackHost)).toBe(true);
    expect(["0.0.0.0", "10.0.0.5", "example.com", "::"].some(isLoopbackHost)).toBe(false);
  });
});

const CLUSTER = {
  driver: "10.0.0.5:10000",
  workers: ["atomic@10.0.0.6:10001", "atomic@10.0.0.7:10001"],
  token: TOKEN,
};

describe("ATOMIC_MCP_CLUSTER", () => {
  it("parses a valid cluster", () => {
    const cluster = parseClusterConfig(JSON.stringify(CLUSTER));
    expect(cluster.driverIp).toBe("10.0.0.5");
    expect(cluster.driverPort).toBe(10000);
    expect(cluster.workers).toHaveLength(2);
  });

  it("translates to the engine's environment and hosts file", () => {
    const cluster = parseClusterConfig(JSON.stringify(CLUSTER));
    expect(clusterEngineEnv(cluster)).toEqual({
      ATOMIC_DEPLOYMENT_MODE: "distributed",
      ATOMIC_LOCAL_IP: "10.0.0.5",
      ATOMIC_AUTH_TOKEN: TOKEN,
    });
    expect(clusterHostsFile(cluster)).toBe(
      'master = "10.0.0.5:10000"\nslaves = ["atomic@10.0.0.6:10001", "atomic@10.0.0.7:10001"]\n',
    );
  });

  it("is loaded through loadConfig", () => {
    const config = loadConfig({ ATOMIC_MCP_CLUSTER: JSON.stringify(CLUSTER) });
    expect(config.cluster?.workers).toHaveLength(2);
  });

  it.each([
    ["not json", "{nope", /not valid JSON/],
    ["no workers", { ...CLUSTER, workers: [] }, /at least one worker/],
    ["bad worker", { ...CLUSTER, workers: ["10.0.0.6:10001"] }, /user@ipv4:port/],
    ["bad driver", { ...CLUSTER, driver: "not-an-ip" }, /IPv4/],
    ["short token", { ...CLUSTER, token: "abc" }, /token/],
    ["unknown key", { ...CLUSTER, extra: 1 }, /extra|Unrecognized/i],
    ["partial tls", { ...CLUSTER, tls: { caCert: "/ca.pem" } }, /tls/],
    ["missing tls file", { ...CLUSTER, tls: { caCert: "/nope/ca.pem", cert: "/nope/c.pem", key: "/nope/k.pem" } }, /not readable/],
  ])("rejects %s", (_name, value, pattern) => {
    const raw = typeof value === "string" ? value : JSON.stringify(value);
    expect(() => parseClusterConfig(raw)).toThrow(ClusterConfigError);
    expect(() => parseClusterConfig(raw)).toThrow(pattern);
  });

  it("maps tls paths into the engine environment", () => {
    const cluster = parseClusterConfig(
      JSON.stringify({ ...CLUSTER, tls: { caCert: "/ca.pem", cert: "/c.pem", key: "/k.pem" } }),
      false,
    );
    expect(clusterEngineEnv(cluster).ATOMIC_TLS_CA_CERT).toBe("/ca.pem");
    expect(clusterEngineEnv(cluster).ATOMIC_TLS_KEY).toBe("/k.pem");
  });
});
