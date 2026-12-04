//! Engine-backed graph type.
//!
//! A [`Graph`] is a pair of RDDs — a vertex RDD `(VertexId, VD)` and an edge RDD
//! `Edge<ED>` — held against an Atomic [`Context`]. All graph computation runs as
//! RDD jobs on the compute engine: in local mode on the thread-pool scheduler, in
//! distributed mode dispatched to workers. [`aggregate_messages`](Graph::aggregate_messages)
//! is the primitive every built-in algorithm and [`pregel`](crate::pregel) build on.

use std::collections::BTreeMap;
use std::sync::Arc;

use atomic_compute::context::Context;
use atomic_compute::rdd::TypedRdd;
use atomic_data::distributed::WireSerde;

use crate::error::GraphResult;
use crate::topology::{Edge, EdgeTriplet, VertexId};

/// A directed graph with vertex data `VD` and edge data `ED`, backed by RDDs.
///
/// Transformation methods return a new [`Graph`]; the underlying RDDs are lazy, so
/// no computation runs until an action (`collect_vertices`, an algorithm, …) fires.
/// Actions return [`GraphResult`]: a failed job is an error, never an empty result.
#[derive(Clone)]
pub struct Graph<VD, ED> {
    ctx: Arc<Context>,
    /// Vertex RDD: one `(id, attribute)` pair per vertex.
    pub vertices: TypedRdd<(VertexId, VD)>,
    /// Edge RDD: one [`Edge`] per directed edge.
    pub edges: TypedRdd<Edge<ED>>,
}

impl<VD, ED> Graph<VD, ED>
where
    VD: Clone + std::fmt::Debug + Send + Sync + 'static + WireSerde,
    ED: Clone + std::fmt::Debug + Send + Sync + 'static + WireSerde,
{
    /// Build a graph directly from a vertex RDD and an edge RDD.
    pub fn from_rdds(
        ctx: Arc<Context>,
        vertices: TypedRdd<(VertexId, VD)>,
        edges: TypedRdd<Edge<ED>>,
    ) -> Self {
        Graph {
            ctx,
            vertices,
            edges,
        }
    }

    /// Build a graph from in-memory vertex and edge lists.
    ///
    /// Edges referencing a vertex id absent from `vertices` are kept; the join-based
    /// algorithms simply find no attribute for that endpoint.
    pub fn from_vertices_edges(
        ctx: Arc<Context>,
        vertices: Vec<(VertexId, VD)>,
        edges: Vec<Edge<ED>>,
    ) -> Self {
        let n = ctx.default_parallelism().max(1);
        let v_rdd = ctx.parallelize_typed(vertices, n);
        let e_rdd = ctx.parallelize_typed(edges, n);
        Graph::from_rdds(ctx, v_rdd, e_rdd)
    }

    /// Build a graph from edges only; every endpoint becomes a vertex carrying `default_vd`.
    pub fn from_edges(ctx: Arc<Context>, edges: Vec<Edge<ED>>, default_vd: VD) -> Self {
        // Derive the unique vertex set from edge endpoints on the driver.
        let mut ids: BTreeMap<VertexId, ()> = BTreeMap::new();
        for e in &edges {
            ids.insert(e.src, ());
            ids.insert(e.dst, ());
        }
        let vertices: Vec<(VertexId, VD)> =
            ids.into_keys().map(|id| (id, default_vd.clone())).collect();
        Graph::from_vertices_edges(ctx, vertices, edges)
    }

    /// The [`Context`] this graph runs on.
    pub fn context(&self) -> &Arc<Context> {
        &self.ctx
    }

    /// Number of vertices.
    ///
    /// # Errors
    /// Returns [`GraphError::Job`](crate::error::GraphError::Job) if the count job fails.
    pub fn num_vertices(&self) -> GraphResult<u64> {
        Ok(self.vertices.count()?)
    }

    /// Number of edges.
    ///
    /// # Errors
    /// Returns [`GraphError::Job`](crate::error::GraphError::Job) if the count job fails.
    pub fn num_edges(&self) -> GraphResult<u64> {
        Ok(self.edges.count()?)
    }

    /// Materialize the vertex set to the driver.
    ///
    /// # Errors
    /// Returns [`GraphError::Job`](crate::error::GraphError::Job) if the collect job fails.
    pub fn collect_vertices(&self) -> GraphResult<Vec<(VertexId, VD)>> {
        Ok(self.vertices.collect()?)
    }

    /// Materialize the edge set to the driver.
    ///
    /// # Errors
    /// Returns [`GraphError::Job`](crate::error::GraphError::Job) if the collect job fails.
    pub fn collect_edges(&self) -> GraphResult<Vec<Edge<ED>>> {
        Ok(self.edges.collect()?)
    }

    /// Return a randomly chosen vertex id, or `None` if the graph is empty.
    ///
    /// Samples one id uniformly. Only the ids cross the wire — vertex attributes are
    /// projected away before the driver-side sample.
    ///
    /// # Errors
    /// Returns [`GraphError::Job`](crate::error::GraphError::Job) if the sampling job fails.
    pub fn pick_random_vertex(&self) -> GraphResult<Option<VertexId>> {
        let ids = self.vertices.clone().map_partitions(|iter| {
            Box::new(iter.map(|(vid, _)| vid)) as Box<dyn Iterator<Item = VertexId>>
        });
        Ok(ids
            .take_sample(false, 1, rand::random::<u64>())?
            .into_iter()
            .next())
    }

    /// Return the edge attribute for `(src, dst)` if the edge exists.
    ///
    /// In local mode this filters the edge RDD on the driver; in distributed mode
    /// it dispatches the filter to workers.
    ///
    /// # Errors
    /// Returns [`GraphError::Job`](crate::error::GraphError::Job) if the lookup job fails.
    pub fn find(&self, src: VertexId, dst: VertexId) -> GraphResult<Option<ED>> {
        let filtered = self.edges.clone().map_partitions(move |iter| {
            Box::new(iter.filter(move |e| e.src == src && e.dst == dst))
                as Box<dyn Iterator<Item = Edge<ED>>>
        });
        Ok(filtered.take(1)?.into_iter().next().map(|e| e.attr))
    }

    /// Map each edge's attribute using the full edge triplet (source vertex + edge +
    /// destination vertex data), returning a new graph with transformed edge attributes.
    ///
    /// This is the composition `triplets().map(triplet → new_attr)` — a convenience
    /// over the separate [`triplets`](Self::triplets) call.
    pub fn map_triplets<ED2, F>(&self, f: F) -> Graph<VD, ED2>
    where
        ED2: Clone + std::fmt::Debug + Send + Sync + 'static + WireSerde,
        F: Fn(&EdgeTriplet<VD, ED>) -> ED2 + Clone + Send + Sync + 'static,
    {
        let new_edges = self.triplets().map_partitions(move |iter| {
            let f = f.clone();
            Box::new(iter.map(move |t| Edge {
                src: t.src_id,
                dst: t.dst_id,
                attr: f(&t),
            })) as Box<dyn Iterator<Item = Edge<ED2>>>
        });
        Graph::from_rdds(self.ctx.clone(), self.vertices.clone(), new_edges)
    }

    /// Replace every vertex attribute via `f`, keeping the edge RDD unchanged.
    ///
    /// `f` runs as a driver-side RDD map (`O(V)`); the distributed work in the
    /// built-in algorithms is the per-edge message pass, not this transform.
    pub fn map_vertices<VD2, F>(&self, f: F) -> Graph<VD2, ED>
    where
        VD2: Clone + std::fmt::Debug + Send + Sync + 'static + WireSerde,
        F: Fn(VertexId, &VD) -> VD2 + Clone + Send + Sync + 'static,
    {
        let mapped = self
            .vertices
            .clone()
            .map_partitions_to_pair(move |_idx, iter| {
                let f = f.clone();
                Box::new(iter.map(move |(vid, vd)| (vid, f(vid, &vd))))
            });
        Graph::from_rdds(self.ctx.clone(), mapped, self.edges.clone())
    }

    /// Replace every edge attribute via `f`, keeping the vertex RDD unchanged.
    ///
    /// Algorithms that ignore edge data normalize to `Graph<VD, ()>` with
    /// `map_edges(|_| ())` so the per-edge message task is a concrete type.
    pub fn map_edges<ED2, F>(&self, f: F) -> Graph<VD, ED2>
    where
        ED2: Clone + std::fmt::Debug + Send + Sync + 'static + WireSerde,
        F: Fn(&Edge<ED>) -> ED2 + Clone + Send + Sync + 'static,
    {
        let mapped = self.edges.clone().map_partitions(move |iter| {
            let f = f.clone();
            Box::new(iter.map(move |e| {
                let attr = f(&e);
                Edge {
                    src: e.src,
                    dst: e.dst,
                    attr,
                }
            })) as Box<dyn Iterator<Item = Edge<ED2>>>
        });
        Graph::from_rdds(self.ctx.clone(), self.vertices.clone(), mapped)
    }

    /// Build the edge triplets — each edge paired with both endpoint attributes.
    ///
    /// Two shuffle joins attach the source and destination vertex attributes to
    /// each edge. This is the input a message-sending task consumes.
    pub fn triplets(&self) -> TypedRdd<EdgeTriplet<VD, ED>> {
        // edges keyed by src: (src, (dst, edge_attr))
        let by_src: TypedRdd<(VertexId, (VertexId, ED))> = self
            .edges
            .clone()
            .map_partitions_to_pair(|_idx, iter| Box::new(iter.map(|e| (e.src, (e.dst, e.attr)))));
        // attach src attribute: (src, ((dst, edge_attr), src_attr))
        let with_src = by_src.join::<VD>(self.vertices.clone());
        // re-key by dst: (dst, (src, edge_attr, src_attr))
        let by_dst: TypedRdd<(VertexId, (VertexId, ED, VD))> =
            with_src.map_partitions_to_pair(|_idx, iter| {
                Box::new(iter.map(|(src, ((dst, attr), src_attr))| (dst, (src, attr, src_attr))))
            });
        // attach dst attribute: (dst, ((src, edge_attr, src_attr), dst_attr))
        let with_dst = by_dst.join::<VD>(self.vertices.clone());
        with_dst.map_partitions(|iter| {
            Box::new(
                iter.map(|(dst, ((src, attr, src_attr), dst_attr))| EdgeTriplet {
                    src_id: src,
                    dst_id: dst,
                    src_attr,
                    dst_attr,
                    attr,
                }),
            ) as Box<dyn Iterator<Item = EdgeTriplet<VD, ED>>>
        })
    }

    /// Send a message along every triplet, then combine messages per destination vertex.
    ///
    /// `send` and `merge` are both registered `#[task]`s — `send` maps a triplet to
    /// zero or more `(VertexId, message)` pairs (runs on workers in distributed mode),
    /// `merge` combines messages destined for the same vertex through the shuffle.
    ///
    /// Returns a vertex RDD of the merged message per vertex that received one.
    pub fn aggregate_messages<A, S, M>(&self, send: S, merge: M) -> TypedRdd<(VertexId, A)>
    where
        A: Clone + std::fmt::Debug + Send + Sync + 'static + WireSerde,
        S: atomic_compute::__macro_support::UnaryTask<EdgeTriplet<VD, ED>, Vec<(VertexId, A)>>,
        M: atomic_compute::__macro_support::BinaryTask<A>,
    {
        self.triplets()
            .flat_map_task::<(VertexId, A), S>(send)
            .reduce_by_key_task(merge)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn weighted(src: VertexId, dst: VertexId, w: i64) -> Edge<i64> {
        Edge { src, dst, attr: w }
    }

    // 0 → 1 (weight 5), 1 → 2 (weight 7); vertex attrs are labels.
    fn sample() -> Graph<i64, i64> {
        let ctx = Context::local().unwrap();
        Graph::from_vertices_edges(
            ctx,
            vec![(0, 100), (1, 200), (2, 300)],
            vec![weighted(0, 1, 5), weighted(1, 2, 7)],
        )
    }

    #[test]
    fn test_find_hit() {
        assert_eq!(sample().find(1, 2).unwrap(), Some(7));
    }

    #[test]
    fn test_find_miss() {
        assert_eq!(sample().find(2, 0).unwrap(), None);
    }

    #[test]
    fn test_pick_vertex() {
        let vid = sample().pick_random_vertex().unwrap().unwrap();
        assert!([0, 1, 2].contains(&vid));
    }

    #[test]
    fn test_pick_empty() {
        let ctx = Context::local().unwrap();
        let g: Graph<(), ()> = Graph::from_vertices_edges(ctx, vec![], vec![]);
        assert_eq!(g.pick_random_vertex().unwrap(), None);
    }

    #[test]
    fn test_map_triplets() {
        // New edge attr = src_label + dst_label + weight.
        let g = sample().map_triplets(|t| t.src_attr + t.dst_attr + t.attr);
        let mut edges = g.collect_edges().unwrap();
        edges.sort_by_key(|e| e.src);
        assert_eq!(edges[0].attr, 100 + 200 + 5);
        assert_eq!(edges[1].attr, 200 + 300 + 7);
    }
}
