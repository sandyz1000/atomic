import { Context } from "@atomic-compute/js";
import { getRegisteredTasks } from "./registry";
import "../tasks/index";

export interface TaskRequest {
  id: number;
  task: string;
  args: unknown;
}

export type TaskResponse = { id: number; ok: true; result: unknown } | { id: number; ok: false; error: string };

/**
 * Entry point of the task child process. Tasks drive the native engine synchronously, so
 * they run here instead of on the server's event loop; the process owns the only `Context`
 * tasks use, and can be killed outright when a task overruns its timeout.
 */
function main(): void {
  const send = process.send?.bind(process);
  if (send === undefined) throw new Error("task_worker must be started with child_process.fork");
  let ctx: Context | undefined;

  process.on("message", (request: TaskRequest) => {
    try {
      const entry = getRegisteredTasks().find((t) => t.spec.name === request.task);
      if (entry === undefined) throw new Error(`Unknown task '${request.task}'`);
      ctx ??= new Context();
      const result = entry.fn(ctx, request.args);
      send({ id: request.id, ok: true, result } satisfies TaskResponse);
    } catch (e) {
      const error = e instanceof Error ? e.message : String(e);
      send({ id: request.id, ok: false, error } satisfies TaskResponse);
    }
  });
  // The parent going away must not leave an orphan holding the engine's ports.
  process.on("disconnect", () => process.exit(0));
}

main();
