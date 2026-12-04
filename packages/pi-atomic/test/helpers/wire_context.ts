import { runInNewContext } from "node:vm";

type Fn = (...args: any[]) => any;

/**
 * Evaluate a function from its source text in a fresh scope, the way a worker's JS runtime
 * does with a shipped closure: nothing the function captured on the driver is visible, and
 * the context object is available only as the extra argument it is passed.
 */
function ship(fn: Fn): Fn {
  return runInNewContext(`(${fn.toString()})`) as Fn;
}

function key(value: unknown): string {
  return JSON.stringify(value);
}

export class WireRdd {
  constructor(private readonly items: any[]) {}

  map(f: Fn): WireRdd {
    const g = ship(f);
    return new WireRdd(this.items.map((x) => g(x)));
  }

  flatMap(f: Fn): WireRdd {
    const g = ship(f);
    return new WireRdd(this.items.flatMap((x) => g(x)));
  }

  filter(f: Fn): WireRdd {
    const g = ship(f);
    return new WireRdd(this.items.filter((x) => g(x)));
  }

  mapWithContext(ctx: unknown, f: Fn): WireRdd {
    const g = ship(f);
    const c = JSON.parse(JSON.stringify(ctx));
    return new WireRdd(this.items.map((x) => g(x, c)));
  }

  reduceByKey(f: Fn): WireRdd {
    return this.reduceByKeyWithContext(null, f);
  }

  reduceByKeyWithContext(ctx: unknown, f: Fn): WireRdd {
    const g = ship(f);
    const c = JSON.parse(JSON.stringify(ctx));
    const acc = new Map<string, [unknown, unknown]>();
    for (const [k, v] of this.items) {
      const existing = acc.get(key(k));
      acc.set(key(k), existing === undefined ? [k, v] : [k, g(existing[1], v, c)]);
    }
    return new WireRdd([...acc.values()]);
  }

  join(other: WireRdd): WireRdd {
    const right = new Map<string, unknown[]>();
    for (const [k, v] of other.items) right.set(key(k), [...(right.get(key(k)) ?? []), v]);
    return new WireRdd(this.items.flatMap(([k, v]) => (right.get(key(k)) ?? []).map((r) => [k, [v, r]])));
  }

  leftOuterJoin(other: WireRdd): WireRdd {
    const right = new Map<string, unknown[]>();
    for (const [k, v] of other.items) right.set(key(k), [...(right.get(key(k)) ?? []), v]);
    return new WireRdd(
      this.items.flatMap(([k, v]) => {
        const matches = right.get(key(k));
        return matches === undefined ? [[k, [v, null]]] : matches.map((r) => [k, [v, r]]);
      }),
    );
  }

  collect(): any[] {
    return this.items;
  }
}

/** Stand-in for the binding's `Context` whose closures obey the distributed wire contract. */
export class WireContext {
  parallelize(data: unknown[]): WireRdd {
    return new WireRdd(JSON.parse(JSON.stringify(data)));
  }
}
