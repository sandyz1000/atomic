---
title: Graph Processing
description: Build graphs, run Pregel programs, and call built-in algorithms.
---

`atomic-graph` processes directed graphs with typed vertex and edge data. A
`Graph<VD, ED>` pairs a vertex RDD `(VertexId, VD)` with an edge RDD `Edge<ED>`,
held against an Atomic [`Context`](/guides/configuration/). Algorithms run as RDD jobs:
in local mode on the thread pool, in distributed mode with the per-edge message
function and the vertex program dispatched to workers. The driver coordinates every
superstep and holds the vertex set between supersteps, so graph size is bounded by
driver memory. The [Execution Matrix](/architecture/execution-matrix/#graph) lists
what runs where. The Pregel engine and `aggregate_messages` are the primitives the
built-in algorithms build on.

Algorithms return `GraphResult<T>`. A failed job stops the algorithm with a
`GraphError` (`Job` or `Superstep`); it is never read as "no messages, converged".

## Building a graph

```rust
use atomic_compute::context::Context;
use atomic_graph::graph::Graph;
use atomic_graph::topology::Edge;

let ctx = Context::local()?;
let g: Graph<i64, ()> = Graph::from_edges(
    ctx,
    vec![
        Edge { src: 0, dst: 1, attr: () },
        Edge { src: 1, dst: 2, attr: () },
    ],
    0,                // default vertex attribute
).map_vertices(|vid, _| vid);
```

`from_vertices_edges` builds from explicit vertex and edge lists; `from_edges`
creates missing vertices with a default attribute; `from_rdds` wraps existing
vertex and edge RDDs.

## Built-in algorithms

PageRank, connected components, label propagation and shortest path are Pregel
programs. Triangle count and strongly connected components start by collecting the
graph to the driver.

| Algorithm | Module | Method |
|---|---|---|
| PageRank | `algo::page_rank` | Pregel; out-degrees computed on the driver first; fixed-iteration or until convergence |
| Connected components | `algo::connected_component` | Weakly connected, min-label Pregel |
| Strongly connected components | `algo::strongly_connected_component` | Color propagation; the driver collects vertices and edges and runs the rounds |
| Label propagation | `algo::label_propagation` | Community detection (Pregel) |
| Triangle count | `algo::triangle_count` | Neighbor sets built on the driver, then a per-edge task counts common neighbors |
| Shortest path | `algo::shortest_path` | Multi-source to landmarks (Pregel) |

```rust
use atomic_graph::algo::page_rank;

let ranks = page_rank::run(&g, 20, 0.15)?;   // 20 iterations, 0.15 reset probability
```

## Pregel

`pregel::run` runs supersteps until no messages remain or a maximum is reached.
Each superstep sends messages along edges, merges messages destined for the same
vertex (a shuffle), and applies a vertex program. After each superstep the driver
collects the merged messages and the new vertex set, and re-parallelizes the vertices
for the next one.

Because distributed work dispatches by compile-time identifier, all three functions
are registered `#[task]`s, not closures:

| Argument | Trait | Role |
|---|---|---|
| `send` | `UnaryTask<EdgeTriplet<VD, ED>, Vec<(VertexId, A)>>` | Maps one edge triplet to messages |
| `merge` | `BinaryTask<A>` | Combines two messages for one vertex; associative and commutative |
| `vprog` | `UnaryTask<(VertexId, (VD, Option<A>)), (VertexId, VD)>` | Folds a vertex's merged message into its attribute |

A `#[task]` takes no captured state, so per-run parameters are baked into the vertex or
edge data on the driver before the loop (see how `page_rank` precomputes its constants
into a `PrVertex`). A distributed run also needs the shuffle value type registered
once in the binary; `atomic-graph` registers `(i64, i64)` itself.

```rust
use atomic_compute::task;
use atomic_graph::pregel;
use atomic_graph::topology::{EdgeTriplet, VertexId};

// Propagate the smaller endpoint label across each edge.
#[task]
fn min_send(t: EdgeTriplet<VertexId, ()>) -> Vec<(VertexId, VertexId)> {
    if t.src_attr < t.dst_attr {
        vec![(t.dst_id, t.src_attr)]
    } else {
        Vec::new()
    }
}

// Keep the smaller of two messages for the same vertex.
#[task]
fn min_merge(a: VertexId, b: VertexId) -> VertexId {
    a.min(b)
}

#[task]
fn min_vprog(input: (VertexId, (VertexId, Option<VertexId>))) -> (VertexId, VertexId) {
    let (vid, (label, msg)) = input;
    (vid, msg.map_or(label, |m| label.min(m)))
}

let result = pregel::run::<VertexId, (), VertexId, _, _, _>(
    &g,
    10,                          // max supersteps
    MinSend,                     // message task (generated from `min_send`)
    MinMerge,                    // merge task (generated from `min_merge`)
    MinVprog,                    // vertex task (generated from `min_vprog`)
)?;
```

The type parameters are the vertex attribute, the edge attribute and the message type.
`pregel::run_until_convergence` adds a closure that compares the vertex set before and
after a superstep and stops the loop when it returns `true`.

## Python and TypeScript

```python
import atomic_compute

g = atomic_compute.Graph(
    vertices=[(1, 1.0), (2, 1.0), (3, 1.0), (4, 1.0)],
    edges=[(1, 2, 1.0), (2, 3, 1.0), (3, 4, 1.0), (4, 1, 1.0)],
)

print(g.page_rank())              # rank per vertex
print(g.connected_components())   # component representative per vertex
print(g.shortest_path([1]))       # distances from source vertex 1
```

The same API is available in TypeScript as `new Graph(vertices, edges)` with
camelCase methods. Custom Pregel programs are exposed through `run_pregel`
(Python) and `runPregelF64` (TypeScript), with `f64` messages. The `Graph` class of both
bindings builds its own local `Context`, so every algorithm and the custom Pregel loop run in
the calling process and never reach workers. A failed job raises an exception.
