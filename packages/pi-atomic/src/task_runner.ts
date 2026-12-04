import { fork, type ChildProcess } from "node:child_process";
import { existsSync } from "node:fs";
import { join } from "node:path";
import type { TaskRunner } from "./engine";
import type { TaskRequest, TaskResponse } from "./task_worker";

interface Job {
  request: TaskRequest;
  timeoutMs: number;
  resolve: (value: unknown) => void;
  reject: (reason: Error) => void;
}

export class TaskTimeoutError extends Error {
  constructor(task: string, timeoutMs: number) {
    super(`Task '${task}' timed out after ${timeoutMs} ms and its worker process was restarted`);
    this.name = "TaskTimeoutError";
  }
}

function workerEntry(): string {
  const beside = join(__dirname, "task_worker.js");
  if (existsSync(beside)) return beside;
  // Running from TypeScript sources (tests): fall back to the compiled output.
  return join(__dirname, "..", "dist", "src", "task_worker.js");
}

/**
 * Runs tasks in one child process, one at a time, so a task that blocks in the native
 * engine never stalls the server's event loop. A task that overruns its timeout gets its
 * process killed and replaced; the jobs queued behind it still run. A process, not a
 * thread, because terminating a thread in the middle of a native call aborts the host.
 */
export class WorkerTaskRunner implements TaskRunner {
  private child: ChildProcess | undefined;
  private readonly queue: Job[] = [];
  private active: { job: Job; timer: NodeJS.Timeout } | undefined;
  private nextId = 1;
  private closed = false;

  run(task: string, args: unknown, timeoutMs: number): Promise<unknown> {
    return new Promise((resolve, reject) => {
      if (this.closed) {
        reject(new Error("Task runner is closed"));
        return;
      }
      this.queue.push({ request: { id: this.nextId++, task, args }, timeoutMs, resolve, reject });
      this.pump();
    });
  }

  async close(): Promise<void> {
    this.closed = true;
    for (const job of this.queue.splice(0)) job.reject(new Error("Task runner is closed"));
    if (this.active !== undefined) {
      clearTimeout(this.active.timer);
      this.active.job.reject(new Error("Task runner is closed"));
      this.active = undefined;
    }
    const child = this.child;
    this.child = undefined;
    child?.kill("SIGKILL");
  }

  private ensureChild(): ChildProcess {
    if (this.child !== undefined) return this.child;
    // stdout goes to stderr: on the stdio transport the server's own stdout carries the protocol.
    const child = fork(workerEntry(), [], { stdio: ["ignore", 2, 2, "ipc"] });
    child.on("message", (response: TaskResponse) => this.onResponse(response));
    child.on("error", (e) => this.onCrash(child, e));
    child.on("exit", (code, signal) => this.onCrash(child, new Error(`Task worker exited (${signal ?? `code ${code}`})`)));
    this.child = child;
    return child;
  }

  private pump(): void {
    if (this.active !== undefined) return;
    const job = this.queue.shift();
    if (job === undefined) return;
    const timer = setTimeout(() => this.onTimeout(job), job.timeoutMs);
    this.active = { job, timer };
    this.ensureChild().send(job.request, (e) => {
      if (e !== null) this.complete(job, () => job.reject(e));
    });
  }

  private onResponse(response: TaskResponse): void {
    const job = this.active?.job;
    if (job === undefined || job.request.id !== response.id) return;
    this.complete(job, () => (response.ok ? job.resolve(response.result) : job.reject(new Error(response.error))));
  }

  private onTimeout(job: Job): void {
    if (this.active?.job !== job) return;
    const stuck = this.child;
    this.child = undefined;
    stuck?.kill("SIGKILL");
    this.complete(job, () => job.reject(new TaskTimeoutError(job.request.task, job.timeoutMs)));
  }

  private onCrash(child: ChildProcess, error: Error): void {
    if (this.child !== child) return;
    this.child = undefined;
    const job = this.active?.job;
    if (job !== undefined) this.complete(job, () => job.reject(error));
  }

  private complete(job: Job, settle: () => void): void {
    if (this.active?.job === job) {
      clearTimeout(this.active.timer);
      this.active = undefined;
    }
    settle();
    this.pump();
  }
}
