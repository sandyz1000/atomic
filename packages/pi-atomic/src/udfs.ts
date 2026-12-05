import type { ScriptUdfSignature } from "./engine";

/**
 * The functions `atomic_define_udf` has registered on the server's SQL context. The engine
 * keeps the functions; this keeps the count, so an agent cannot grow the context without limit.
 * Redefining a name replaces the function and does not use another slot.
 */
export class UdfRegistry {
  private readonly defined = new Map<string, ScriptUdfSignature>();

  constructor(readonly max: number) {}

  get size(): number {
    return this.defined.size;
  }

  /** Whether `name` can be registered now: it is already defined, or a slot is free. */
  canDefine(name: string): boolean {
    return this.defined.has(name) || this.defined.size < this.max;
  }

  record(signature: ScriptUdfSignature): void {
    this.defined.set(signature.name, signature);
  }

  list(): ScriptUdfSignature[] {
    return [...this.defined.values()];
  }
}
