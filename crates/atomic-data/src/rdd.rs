use crate::{
    data::Data, dependency::Dependency, error::DataResult, partitioner::Partitioner, split::Split,
};

use std::sync::Arc;

/// Base trait for all RDDs, providing structural metadata without type parameters.
///
/// Every RDD in Atomic implements this trait. It exposes the RDD's identity,
/// dependency graph edges, partitioning, and preferred placement for data-local
/// scheduling. Methods that compute data are on the typed [`Rdd`] trait.
pub trait RddBase: Send + Sync {
    fn get_rdd_id(&self) -> usize;

    fn get_op_name(&self) -> String {
        "unknown".to_owned()
    }

    fn register_op_name(&self, _name: &str) {
        log::debug!("couldn't register op name")
    }
    fn get_dependencies(&self) -> Vec<Dependency>;

    fn preferred_locations(&self, _split: Box<dyn Split>) -> Vec<std::net::Ipv4Addr> {
        Vec::new()
    }
    fn partitioner(&self) -> Option<Partitioner> {
        None
    }
    fn splits(&self) -> Vec<Box<dyn Split>>;

    fn number_of_splits(&self) -> usize {
        self.splits().len()
    }

    fn iterator_any(
        &self,
        split: Box<dyn Split>,
    ) -> DataResult<Box<dyn Iterator<Item = Box<dyn Data>>>>;

    fn cogroup_iterator_any(
        &self,
        split: Box<dyn Split>,
    ) -> DataResult<Box<dyn Iterator<Item = Box<dyn Data>>>> {
        self.iterator_any(split)
    }

    fn is_pinned(&self) -> bool {
        false
    }

    /// Extract a pre-built staged pipeline carried by this RDD, if any.
    ///
    /// `TypedRdd` overrides this to propagate its `StagedPipeline` through the
    /// streaming layer (which receives `Arc<dyn Rdd<Item=T>>`). All other RDDs
    /// return `None`.
    ///
    /// Returns `(source_partition_bytes, steps)` when present.
    fn extract_staged_pipeline(&self) -> Option<(Vec<Vec<u8>>, Vec<crate::distributed::Step>)> {
        None
    }

    /// The reduce stage that reads this RDD's shuffle on workers, if its reduce is expressed
    /// by registered tasks. `None` means the reduce is a driver-side closure, so the shuffle
    /// is read on the driver.
    fn shuffle_reduce_stage(&self) -> Option<ShuffleReduceStage> {
        None
    }
}

/// A shuffle read that runs as `ShuffleReduce` tasks: one task per reduce partition.
#[derive(Debug, Clone)]
pub struct ShuffleReduceStage {
    /// `TASK_REGISTRY` key of the registered reduce handler.
    pub reduce_key: String,
    pub kind: crate::distributed::ReduceKind,
    /// The shuffles one reduce task reads. The first is the primary input; a join has a
    /// second, its right side. Every input has the same number of reduce partitions.
    pub inputs: Vec<ShuffleReduceInput>,
}

/// One shuffle a [`ShuffleReduceStage`] reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShuffleReduceInput {
    pub shuffle_id: usize,
    /// Number of reduce partitions the map side wrote.
    pub num_reduce_partitions: usize,
}

impl ShuffleReduceStage {
    /// A stage that reads one shuffle.
    pub fn single(
        shuffle_id: usize,
        reduce_key: String,
        kind: crate::distributed::ReduceKind,
        num_reduce_partitions: usize,
    ) -> Self {
        Self {
            reduce_key,
            kind,
            inputs: vec![ShuffleReduceInput {
                shuffle_id,
                num_reduce_partitions,
            }],
        }
    }

    /// The pipeline step for this stage. The coalesced task count is read now, so build it
    /// after the map stage has finished. Locations are left empty: the scheduler fills them
    /// in when it dispatches each task.
    pub fn step(&self) -> DataResult<crate::distributed::Step> {
        let tracker = crate::env::get_map_output_tracker();
        let coalesced = |shuffle_id: usize| {
            tracker
                .as_ref()
                .and_then(|tracker| tracker.get_coalesced_partitions(shuffle_id))
        };
        let (primary, rest) = self
            .inputs
            .split_first()
            .ok_or_else(|| crate::error::DataError::Other("reduce stage without inputs".into()))?;
        crate::distributed::ShuffleReducePayload {
            kind: self.kind.clone(),
            num_reduce_partitions: primary.num_reduce_partitions,
            coalesced_partitions: coalesced(primary.shuffle_id),
            locations: Vec::new(),
            others: rest
                .iter()
                .map(|input| crate::distributed::ReduceInput {
                    shuffle_id: input.shuffle_id,
                    num_reduce_partitions: input.num_reduce_partitions,
                    coalesced_partitions: coalesced(input.shuffle_id),
                    locations: Vec::new(),
                })
                .collect(),
        }
        .into_step(primary.shuffle_id, &self.reduce_key)
    }
}

/// Typed RDD trait — the core compute primitive.
///
/// Implemented by every RDD node in the DAG. `compute` returns a lazy iterator
/// over one partition's elements; the scheduler calls it for each partition in
/// parallel, then aggregates results on the driver.
///
/// For most user code, work through the high-level [`TypedRdd`](atomic_compute::rdd::TypedRdd)
/// wrapper rather than implementing this trait directly.
pub trait Rdd: RddBase + 'static {
    type Item: Data;
    fn get_rdd(&self) -> Arc<dyn Rdd<Item = Self::Item>>;

    fn get_rdd_base(&self) -> Arc<dyn RddBase>;

    fn compute(&self, split: Box<dyn Split>) -> DataResult<Box<dyn Iterator<Item = Self::Item>>>;

    fn iterator(&self, split: Box<dyn Split>) -> DataResult<Box<dyn Iterator<Item = Self::Item>>> {
        self.compute(split)
    }
}
