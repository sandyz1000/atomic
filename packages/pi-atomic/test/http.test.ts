import { request } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { buildServer } from "../src/app";
import { loadConfig } from "../src/config";
import { checkRequest, startHttpServer, type RunningHttpServer } from "../src/http";
import { connectHttp, makeDeps } from "./helpers/harness";

const TOKEN = "s3cret-token-0123456789";
const INITIALIZE = JSON.stringify({
  jsonrpc: "2.0",
  id: 1,
  method: "initialize",
  params: { protocolVersion: "2025-03-26", capabilities: {}, clientInfo: { name: "raw", version: "0" } },
});

function rawPost(
  running: RunningHttpServer,
  headers: Record<string, string>,
  path = "/mcp",
): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const req = request(
      { host: "127.0.0.1", port: running.port, path, method: "POST", headers: { "Content-Type": "application/json", Accept: "application/json, text/event-stream", ...headers } },
      (res) => {
        let body = "";
        res.on("data", (chunk) => (body += chunk));
        res.on("end", () => resolve({ status: res.statusCode ?? 0, body }));
      },
    );
    req.on("error", reject);
    req.end(INITIALIZE);
  });
}

const open: RunningHttpServer[] = [];
afterEach(async () => {
  await Promise.all(open.splice(0).map((r) => r.close()));
});

async function serve(env: Record<string, string> = {}): Promise<RunningHttpServer> {
  const deps = makeDeps({ ATOMIC_TRANSPORT: "http", ATOMIC_HTTP_PORT: "0", ...env });
  const running = await startHttpServer(deps.config.http, () => buildServer(deps));
  open.push(running);
  return running;
}

describe("HTTP binding", () => {
  it("listens on loopback by default", async () => {
    const running = await serve();
    expect((running.server.address() as AddressInfo).address).toBe("127.0.0.1");
  });
});

describe("Host and Origin validation", () => {
  it("rejects a foreign Host header", async () => {
    const running = await serve();
    const res = await rawPost(running, { Host: "evil.example.com" });
    expect(res.status).toBe(403);
    expect(res.body).toMatch(/Host/);
  });

  it("accepts the loopback Host with a port", async () => {
    const running = await serve();
    const res = await rawPost(running, { Host: `127.0.0.1:${running.port}` });
    expect(res.status).toBe(200);
  });

  it("rejects an unlisted Origin", async () => {
    const running = await serve();
    const res = await rawPost(running, { Origin: "http://evil.example.com" });
    expect(res.status).toBe(403);
    expect(res.body).toMatch(/Origin/);
  });

  it("accepts a listed Origin", async () => {
    const running = await serve({ ATOMIC_MCP_ALLOWED_ORIGINS: "http://localhost:6274" });
    const res = await rawPost(running, { Origin: "http://localhost:6274" });
    expect(res.status).toBe(200);
  });

  it("serves only the MCP path", async () => {
    const running = await serve();
    expect((await rawPost(running, {}, "/other")).status).toBe(404);
  });

  it("checks Host case-insensitively and by name or name:port", () => {
    const config = loadConfig({ ATOMIC_MCP_ALLOWED_HOSTS: "MCP.example.com,10.0.0.1:3000" }).http;
    expect(checkRequest(config, "/mcp", { host: "mcp.example.com:8080" })).toBeUndefined();
    expect(checkRequest(config, "/mcp", { host: "10.0.0.1:3000" })).toBeUndefined();
    expect(checkRequest(config, "/mcp", { host: "10.0.0.1:4000" })?.status).toBe(403);
    expect(checkRequest(config, "/mcp", {})?.status).toBe(403);
  });
});

describe("bearer token", () => {
  it("rejects requests without or with a wrong token", async () => {
    const running = await serve({ ATOMIC_MCP_AUTH_TOKEN: TOKEN });
    const none = await rawPost(running, {});
    expect(none.status).toBe(401);
    const wrong = await rawPost(running, { Authorization: "Bearer not-the-token-at-all" });
    expect(wrong.status).toBe(401);
    const scheme = await rawPost(running, { Authorization: TOKEN });
    expect(scheme.status).toBe(401);
  });

  it("accepts the right token", async () => {
    const running = await serve({ ATOMIC_MCP_AUTH_TOKEN: TOKEN });
    const res = await rawPost(running, { Authorization: `Bearer ${TOKEN}` });
    expect(res.status).toBe(200);
  });

  it("serves a full MCP client session with the token", async () => {
    const deps = makeDeps({ ATOMIC_TRANSPORT: "http", ATOMIC_HTTP_PORT: "0", ATOMIC_MCP_AUTH_TOKEN: TOKEN });
    const connected = await connectHttp(deps, TOKEN);
    const tools = await connected.client.listTools();
    expect(tools.tools.length).toBeGreaterThan(5);
    await connected.close();
  });

  it("caps concurrent sessions", async () => {
    const running = await serve({ ATOMIC_MCP_MAX_SESSIONS: "1" });
    expect((await rawPost(running, {})).status).toBe(200);
    expect((await rawPost(running, {})).status).toBe(503);
  });
});
