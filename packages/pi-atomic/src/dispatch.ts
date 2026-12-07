import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import type { ServerDeps } from "./deps";
import { getRegisteredTasks, type TaskSpec } from "./registry";
import { errorMessage, fail, json, rowsPayload } from "./result";

const LARGE_ARRAY_THRESHOLD = 50;

function resolveHandles(deps: ServerDeps, spec: TaskSpec, args: Record<string, unknown>) {
  const resolved = { ...args };
  for (const name of spec.handleArgs ?? []) {
    const rows = deps.handles.get(String(resolved[name]));
    if (rows === undefined) {
      return { error: `Unknown or expired handle for '${name}': ${String(resolved[name])}` };
    }
    resolved[name] = rows;
  }
  return { resolved };
}

export function registerTaskTools(server: McpServer, deps: ServerDeps) {
  for (const { spec } of getRegisteredTasks()) {
    server.registerTool(
      spec.name,
      { description: spec.description, inputSchema: spec.inputSchema },
      async (args: Record<string, unknown>) => {
        const { resolved, error } = resolveHandles(deps, spec, args);
        if (error !== undefined) return fail(error);

        try {
          const result = await deps.tasks.run(spec.name, resolved, deps.config.task.timeoutMs);
          const asHandle = spec.returnsRows === true || (Array.isArray(result) && result.length > LARGE_ARRAY_THRESHOLD);
          return json(asHandle && Array.isArray(result) ? rowsPayload(deps.handles, result) : result);
        } catch (e) {
          return fail(errorMessage(e));
        }
      },
    );
  }
}
