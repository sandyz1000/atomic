import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { buildServer, nativeDeps } from "./app";
import { loadConfig } from "./config";
import { startHttpServer } from "./http";

async function main() {
  const config = loadConfig();
  const deps = nativeDeps(config);

  if (config.transport === "http") {
    const running = await startHttpServer(config.http, () => buildServer(deps));
    console.error(`pi-atomic listening on ${running.url}`);
    return;
  }
  await buildServer(deps).connect(new StdioServerTransport());
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : err);
  process.exit(1);
});
