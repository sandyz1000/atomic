use crate::rdd::cached::CachedRdd;
use crate::rdd::cartesian::CartesianRdd;
use crate::rdd::coalesced::CoalescedRdd;
use crate::rdd::failed::FailedRdd;
use crate::rdd::flatmapper::FlatMapperRdd;
use crate::rdd::map_partitions::{MapPartitionsPairRdd, MapPartitionsRdd};
use crate::rdd::mapper::MapperRdd;
use crate::rdd::partitionwise_sampled::PartitionwiseSampledRdd;
use crate::rdd::staged::{ShuffleSource, StagedPlan, StagedRdd};
use crate::rdd::worker_reduced::WorkerReducedRdd;
use crate::registry::{
    COUNT_KEYS_SUFFIX, KEY_UNIT_SUFFIX, KEYS_SUFFIX, PASSTHROUGH_SUFFIX, SAMPLE_SUFFIX,
    SORT_SUFFIX, TASK_REGISTRY,
};
use atomic_data::rdd::{ShuffleReduceInput, ShuffleReduceStage};

use crate::task_traits::{AggregateTask, BinaryTask, UnaryTask};
use atomic_data::cache::StorageLevel;
use atomic_data::dependency::Dependency;
use atomic_data::distributed::{
    EngineAction, JoinKind, ReduceKind, Step, StepKind, TaskAction, TaskRuntime, WireDecode,
    WireEncode, WireSerde,
};
use atomic_data::error::DataError;
use atomic_data::partitioner::Partitioner;

use crate::rdd::{Data, Rdd, RddBase};
use atomic_data::split::Split;
use std::marker::PhantomData;
use std::sync::Arc;

use crate::context::Context;
use crate::rdd::union_rdd::UnionRdd;
use crate::rdd::zip::ZippedPartitionsRdd;

mod actions;
mod joins;
mod pair_ops;
mod persist;
mod sort;
mod task_api;
mod transforms;

pub type RddRef<T> = Arc<dyn Rdd<Item = T>>;

/// Typed RDD wrapper that provides transformation and action methods.
///
/// This is the recommended way to work with RDDs in atomic. Unlike trait-based operations,
/// TypedRdd provides methods that can be chained naturally without type erasure issues.
///
/// In distributed mode, `_task` transformations accumulate steps lazily into a
/// [`StagedPlan`] and only dispatch them when an action (`collect`, `fold_task`, …)
/// is called — sending the full chain as a single `TaskEnvelope` per partition. The plan is
/// also a real RDD node ([`StagedRdd`]), so every other transform composes on it: the first
/// transform that cannot run on workers makes the driver run the plan and read the result.
///
/// # Example
/// ```ignore
/// let rdd = context.parallelize_typed(vec![1, 2, 3, 4, 5]);
/// let result = rdd
///     .map(|x| x * 2)
///     .filter(|x| x % 4 == 0)
///     .collect()?;
/// ```
pub struct TypedRdd<T> {
    rdd: RddRef<T>,
    context: Arc<Context>,
    /// Pipeline of `_task` steps (distributed mode only), dispatched as one job by actions.
    /// When `Some`, `rdd` is the [`StagedRdd`] for the same plan.
    staged: Option<StagedPlan>,
    _marker: PhantomData<T>,
}

impl<T: Clone> TypedRdd<T> {
    pub fn new(rdd: RddRef<T>, context: Arc<Context>) -> Self {
        Self {
            rdd,
            context,
            staged: None,
            _marker: PhantomData,
        }
    }

    pub fn inner(&self) -> &RddRef<T> {
        &self.rdd
    }

    pub fn into_rdd(self) -> RddRef<T> {
        self.rdd
    }

    pub fn num_partitions(&self) -> usize {
        self.rdd.number_of_splits()
    }

    /// Allocate a new RDD id, apply `rdd_fn(id, parent_rdd)` to produce a new concrete RDD,
    /// wrap it in `Arc`, and return a `TypedRdd<U>` sharing the same context.
    ///
    /// Eliminates the repetitive three-line pattern:
    /// ```text
    /// let id = self.context.new_rdd_id();
    /// let ctx = self.context.clone();
    /// TypedRdd::new(Arc::new(SomeRdd::new(id, self.rdd, …)), ctx)
    /// ```
    pub(crate) fn map_rdd<U, R, F>(self, rdd_fn: F) -> TypedRdd<U>
    where
        U: Data + Clone,
        R: Rdd<Item = U> + 'static,
        F: FnOnce(usize, RddRef<T>) -> R,
    {
        let id = self.context.new_rdd_id();
        let ctx = self.context.clone();
        TypedRdd::new(Arc::new(rdd_fn(id, self.rdd)), ctx)
    }
}

impl<T: Data + Clone> TypedRdd<T> {
    /// This RDD with `stage` as the reduce a distributed action runs on workers in place of
    /// computing its rows on the driver. The caller guarantees both yield the same rows.
    pub(crate) fn reduced_on_workers(self, stage: ShuffleReduceStage) -> Self {
        Self {
            rdd: Arc::new(WorkerReducedRdd::new(self.rdd, stage)),
            context: self.context,
            staged: None,
            _marker: PhantomData,
        }
    }
}

/// An RDD of `num_partitions` partitions whose first action fails with `error`, for
/// transforms that run a job while they are built but return an RDD, not a `Result`.
pub(crate) fn failed_rdd<U: Data + Clone>(
    context: &Arc<Context>,
    what: &str,
    error: &DataError,
    num_partitions: usize,
) -> TypedRdd<U> {
    let id = context.new_rdd_id();
    TypedRdd::new(
        Arc::new(FailedRdd::<U>::new(id, what, error, num_partitions)),
        context.clone(),
    )
}

impl<T> Clone for TypedRdd<T> {
    fn clone(&self) -> Self {
        TypedRdd {
            rdd: self.rdd.clone(),
            context: self.context.clone(),
            staged: self.staged.clone(),
            _marker: PhantomData,
        }
    }
}

impl<D: Data> RddBase for TypedRdd<D> {
    fn get_rdd_id(&self) -> usize {
        self.rdd.get_rdd_id()
    }

    fn get_op_name(&self) -> String {
        self.rdd.get_op_name()
    }

    fn register_op_name(&self, name: &str) {
        self.rdd.register_op_name(name)
    }

    fn get_dependencies(&self) -> Vec<Dependency> {
        self.rdd.get_dependencies()
    }

    fn preferred_locations(&self, split: Box<dyn Split>) -> Vec<std::net::Ipv4Addr> {
        self.rdd.preferred_locations(split)
    }

    fn partitioner(&self) -> Option<Partitioner> {
        self.rdd.partitioner()
    }

    fn splits(&self) -> Vec<Box<dyn Split>> {
        self.rdd.splits()
    }

    fn number_of_splits(&self) -> usize {
        self.rdd.number_of_splits()
    }

    fn iterator_any(
        &self,
        split: Box<dyn Split>,
    ) -> Result<Box<dyn Iterator<Item = Box<dyn Data>>>, DataError> {
        self.rdd.iterator_any(split)
    }

    fn cogroup_iterator_any(
        &self,
        split: Box<dyn Split>,
    ) -> Result<Box<dyn Iterator<Item = Box<dyn Data>>>, DataError> {
        self.rdd.cogroup_iterator_any(split)
    }

    fn is_pinned(&self) -> bool {
        self.rdd.is_pinned()
    }
}

impl<D> Rdd for TypedRdd<D>
where
    D: Data,
{
    type Item = D;

    fn get_rdd(&self) -> Arc<dyn Rdd<Item = Self::Item>> {
        self.rdd.clone()
    }

    fn get_rdd_base(&self) -> Arc<dyn RddBase> {
        self.rdd.get_rdd_base()
    }

    fn compute(
        &self,
        split: Box<dyn Split>,
    ) -> Result<Box<dyn Iterator<Item = Self::Item>>, DataError> {
        self.rdd.compute(split)
    }
}

// CONVERSION TRAIT - For easy Arc<dyn Rdd> -> TypedRdd conversion

/// Extension trait: `rdd.typed(ctx)` wraps any `Arc<dyn Rdd<Item=T>>` in a `TypedRdd<T>`.
pub trait RddExt<T: Data>: Rdd<Item = T> {
    fn typed(self: Arc<Self>, context: Arc<Context>) -> TypedRdd<T>;
}

impl<T: Data + Clone, R: Rdd<Item = T>> RddExt<T> for R {
    fn typed(self: Arc<Self>, context: Arc<Context>) -> TypedRdd<T> {
        TypedRdd::new(self, context)
    }
}
