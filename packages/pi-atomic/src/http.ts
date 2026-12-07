import { createHash, randomUUID, timingSafeEqual } from "node:crypto";
import { createServer, type IncomingHttpHeaders, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import type { HttpConfig } from "./config";

export const MCP_PATH = "/mcp";

export interface Rejection {
  status: number;
  message: string;
  headers?: Record<string, string>;
}

/** Name part of a Host header value, keeping the brackets of an IPv6 literal. */
function hostName(host: string): string {
  if (host.startsWith("[")) return host.slice(0, host.indexOf("]") + 1);
  const colon = host.lastIndexOf(":");
  return colon === -1 ? host : host.slice(0, colon);
}

function hostAllowed(host: string, allowed: string[]): boolean {
  const wanted = host.toLowerCase();
  return allowed.some((entry) => {
    const candidate = entry.toLowerCase();
    return candidate === wanted || candidate === hostName(wanted);
  });
}

function tokenMatches(presented: string, expected: string): boolean {
  const a = createHash("sha256").update(presented).digest();
  const b = createHash("sha256").update(expected).digest();
  return timingSafeEqual(a, b);
}

/**
 * Decide whether a request may reach the MCP transport. The Host and Origin checks stop a
 * web page from reaching a loopback server through DNS rebinding; the bearer token stops
 * anything else on the network. Returns a rejection, or `undefined` to let it through.
 */
export function checkRequest(config: HttpConfig, url: string | undefined, headers: IncomingHttpHeaders): Rejection | undefined {
  const host = headers.host;
  if (typeof host !== "string" || !hostAllowed(host, config.allowedHosts)) {
    return { status: 403, message: "Host header not allowed" };
  }

  const origin = headers.origin;
  if (origin !== undefined) {
    const normalized = (Array.isArray(origin) ? origin[0] : origin)?.replace(/\/$/, "").toLowerCase();
    if (normalized === undefined || !config.allowedOrigins.some((o) => o.replace(/\/$/, "").toLowerCase() === normalized)) {
      return { status: 403, message: "Origin not allowed" };
    }
  }

  if (config.token !== undefined) {
    const match = /^Bearer (.+)$/.exec(headers.authorization ?? "");
    if (match === null || !tokenMatches(match[1] ?? "", config.token)) {
      return { status: 401, message: "Missing or invalid bearer token", headers: { "WWW-Authenticate": "Bearer" } };
    }
  }

  const path = (url ?? "").split("?")[0];
  if (path !== MCP_PATH) return { status: 404, message: "Not found" };
  return undefined;
}

export interface RunningHttpServer {
  server: Server;
  port: number;
  url: string;
  close(): Promise<void>;
}

/**
 * Serve Streamable HTTP. A `Protocol` instance owns exactly one transport, so each session
 * gets its own `McpServer` from `buildServer`; everything else is shared through the closure
 * `buildServer` captures.
 */
export async function startHttpServer(config: HttpConfig, buildServer: () => McpServer): Promise<RunningHttpServer> {
  const sessions = new Map<string, StreamableHTTPServerTransport>();

  const http = createServer(async (req, res) => {
    const rejection = checkRequest(config, req.url, req.headers);
    if (rejection !== undefined) {
      res.writeHead(rejection.status, { "Content-Type": "text/plain", ...rejection.headers });
      res.end(rejection.message);
      return;
    }

    try {
      const sid = req.headers["mcp-session-id"];
      let transport = typeof sid === "string" ? sessions.get(sid) : undefined;

      if (!transport) {
        if (typeof sid === "string") {
          res.writeHead(404, { "Content-Type": "text/plain" }).end("Unknown mcp-session-id");
          return;
        }
        if (req.method !== "POST") {
          res.writeHead(400, { "Content-Type": "text/plain" }).end("Missing mcp-session-id");
          return;
        }
        if (sessions.size >= config.maxSessions) {
          res.writeHead(503, { "Content-Type": "text/plain" }).end("Too many sessions");
          return;
        }
        const created: StreamableHTTPServerTransport = new StreamableHTTPServerTransport({
          sessionIdGenerator: () => randomUUID(),
          onsessioninitialized: (id) => {
            sessions.set(id, created);
          },
        });
        created.onclose = () => {
          if (created.sessionId) sessions.delete(created.sessionId);
        };
        await buildServer().connect(created);
        transport = created;
      }

      await transport.handleRequest(req, res);
    } catch (err) {
      console.error(err);
      if (!res.headersSent) res.statusCode = 500;
      res.end("Internal server error");
    }
  });

  await new Promise<void>((resolve, reject) => {
    http.once("error", reject);
    http.listen(config.port, config.host, () => {
      http.off("error", reject);
      resolve();
    });
  });

  const { port } = http.address() as AddressInfo;
  const hostForUrl = config.host.includes(":") ? `[${config.host}]` : config.host;
  return {
    server: http,
    port,
    url: `http://${hostForUrl}:${port}${MCP_PATH}`,
    async close() {
      await Promise.all([...sessions.values()].map((t) => t.close()));
      http.closeAllConnections();
      await new Promise<void>((resolve) => http.close(() => resolve()));
    },
  };
}
