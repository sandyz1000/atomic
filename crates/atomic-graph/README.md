# atomic-graph

Graph processing for the Atomic distributed compute engine.

`atomic-graph` provides a directed graph type (`Graph<VD, ED>`) backed by a vertex RDD and
an edge RDD, a Pregel bulk-synchronous message-passing loop, and six built-in algorithms.
Every step runs as RDD jobs on the compute engine, in-process in local mode and dispatched
to workers in distributed mode.

Python (`atomic_compute.Graph`) and Node.js (`Graph` from `@atomic-compute/js`) bindings
expose the built-in algorithms and a driver-side custom Pregel loop.

## Errors

Actions return `GraphResult<T>`. A failed job stops the algorithm with a `GraphError`
(`Job` for a failed action, `Superstep` for a failed Pregel superstep). A failed job is never
read as "no messages, converged". The Python and Node.js bindings raise the error as an
exception.

## Quick start

```rust
use atomic_compute::context::Context;
use atomic_graph::algo::page_rank;
use atomic_graph::graph::Graph;
use atomic_graph::topology::Edge;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ctx = Context::local()?;
    let edges = vec![
        Edge { src: 1, dst: 2, attr: () },
        Edge { src: 2, dst: 3, attr: () },
        Edge { src: 3, dst: 1, attr: () },
        Edge { src: 4, dst: 1, attr: () },
    ];

    // Every edge endpoint becomes a vertex carrying the default attribute `()`.
    let graph: Graph<(), ()> = Graph::from_edges(ctx, edges, ());

    // PageRank: 20 iterations, reset probability 0.15.
    for (vid, rank) in page_rank::run(&graph, 20, 0.15)? {
        println!("vertex {vid}: {rank:.4}");
    }
    Ok(())
}
```

## `Graph<VD, ED>`

A pair of RDDs held against a `Context`: `vertices: TypedRdd<(VertexId, VD)>` and
`edges: TypedRdd<Edge<ED>>`. Transformations return a new `Graph` and stay lazy until an
action runs.

| Construction | Description |
| --- | --- |
| `Graph::from_vertices_edges(ctx, vertices, edges)` | From in-memory vertex and edge lists |
| `Graph::from_edges(ctx, edges, default_vd)` | From edges only; endpoints become vertices |
| `Graph::from_rdds(ctx, vertices, edges)` | From existing RDDs |

| Action | Returns |
| --- | --- |
| `num_vertices()`, `num_edges()` | `GraphResult<u64>` |
| `collect_vertices()`, `collect_edges()` | `GraphResult<Vec<..>>` |
| `pick_random_vertex()`, `find(src, dst)` | `GraphResult<Option<..>>` |

| Transformation | Description |
| --- | --- |
| `map_vertices(f)`, `map_edges(f)`, `map_triplets(f)` | Replace attributes |
| `reverse()` | Reverse every edge |
| `subgraph(vpred, epred)`, `mask(other)` | Restrict vertices and edges |
| `outer_join_vertices(table, f)`, `join_vertices(table, f)` | Join vertex attributes with a table |
| `group_edges(merge)` | Merge parallel edges |
| `triplets()`, `aggregate_messages(send, merge)` | The message-passing primitives |
| `out_degrees()`, `in_degrees()`, `degrees()` | Degree RDDs |

## Pregel

`pregel::run(graph, max_iterations, send, merge, vprog)` runs supersteps until a superstep
sends no messages or `max_iterations` is reached. `send` and `vprog` are registered `#[task]`
functions and `merge` is a commutative, associative combiner, so the per-element work
dispatches to workers. `pregel::run_until_convergence` adds a convergence test over the
vertex state before and after each superstep.

## Built-in algorithms

| Algorithm | Module | Output |
| --- | --- | --- |
| PageRank (fixed, until convergence, personalized) | `algo::page_rank` | `VertexMap<f64>` |
| Shortest path to landmarks | `algo::shortest_path` | `VertexMap<HashMap<VertexId, f64>>` |
| Strongly connected components | `algo::strongly_connected_component` | `VertexMap<VertexId>` |
| Label propagation | `algo::label_propagation` | `VertexMap<VertexId>` |
| Triangle count | `algo::triangle_count` | `VertexMap<usize>` |
| Connected components | `algo::connected_component` | `VertexMap<VertexId>` |

`shortest_path::run(&graph, &landmarks)` takes a `Graph<(), f64>` whose edge attribute is the
weight. For each vertex it returns the cheapest directed path **from that vertex to** each
landmark; a landmark the vertex cannot reach is absent from its map.

## Bindings

```python
import atomic_compute

g = atomic_compute.Graph(
    vertices=[(1, 1.0), (2, 2.0), (3, 3.0)],
    edges=[(1, 2, 1.0), (2, 3, 1.0)],   # edges naming an unknown vertex are dropped
)
ranks = g.page_rank(num_iter=20, reset_prob=0.15)   # dict[int, float]
dist = g.shortest_path([3])                         # {vertex: {landmark: distance}}
```

```typescript
import { Graph } from '@atomic-compute/js';

const g = new Graph([[1, 1], [2, 2], [3, 3]], [[1, 2, 1], [2, 3, 1]]);
const ranks = g.pageRank(20, 0.15);
```

## Tests

```bash
cargo test -p atomic-graph
```
