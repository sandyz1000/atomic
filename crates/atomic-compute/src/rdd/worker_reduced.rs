//! An RDD whose rows a worker can produce from shuffle buckets alone.
//!
//! Sort, join, `partition_by` and the set operations are built on a shuffle plus a driver-side
//! step that turns the fetched buckets into rows. [`WorkerReducedRdd`] pairs that driver-side
//! RDD with the registered reduce that does the same on a worker. It behaves exactly like the
//! RDD it wraps (same lineage, same `compute`, same partitions), and adds the
//! [`ShuffleReduceStage`] a distributed action dispatches instead, so the rows never reach
//! the driver and a following stage can start from them on the same worker.

use std::sync::Arc;

use atomic_data::data::Data;
use atomic_data::dependency::Dependency;
use atomic_data::error::DataError;
use atomic_data::partitioner::Partitioner;
use atomic_data::rdd::ShuffleReduceStage;
use atomic_data::split::Split;

use crate::rdd::{Rdd, RddBase};

pub(crate) struct WorkerReducedRdd<T: Data> {
    inner: Arc<dyn Rdd<Item = T>>,
    stage: ShuffleReduceStage,
}

impl<T: Data> WorkerReducedRdd<T> {
    /// Wraps `inner`, whose rows `stage` reproduces on a worker. The caller guarantees that
    /// the registered reduce yields the same rows as `inner.compute`.
    pub(crate) fn new(inner: Arc<dyn Rdd<Item = T>>, stage: ShuffleReduceStage) -> Self {
        Self { inner, stage }
    }
}

impl<T: Data> Clone for WorkerReducedRdd<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            stage: self.stage.clone(),
        }
    }
}

impl<T: Data> RddBase for WorkerReducedRdd<T> {
    fn get_rdd_id(&self) -> usize {
        self.inner.get_rdd_id()
    }

    fn get_op_name(&self) -> String {
        self.inner.get_op_name()
    }

    fn register_op_name(&self, name: &str) {
        self.inner.register_op_name(name)
    }

    fn get_dependencies(&self) -> Vec<Dependency> {
        self.inner.get_dependencies()
    }

    fn preferred_locations(&self, split: Box<dyn Split>) -> Vec<std::net::Ipv4Addr> {
        self.inner.preferred_locations(split)
    }

    fn partitioner(&self) -> Option<Partitioner> {
        self.inner.partitioner()
    }

    fn splits(&self) -> Vec<Box<dyn Split>> {
        self.inner.splits()
    }

    fn number_of_splits(&self) -> usize {
        self.inner.number_of_splits()
    }

    fn iterator_any(
        &self,
        split: Box<dyn Split>,
    ) -> Result<Box<dyn Iterator<Item = Box<dyn Data>>>, DataError> {
        self.inner.iterator_any(split)
    }

    fn cogroup_iterator_any(
        &self,
        split: Box<dyn Split>,
    ) -> Result<Box<dyn Iterator<Item = Box<dyn Data>>>, DataError> {
        self.inner.cogroup_iterator_any(split)
    }

    fn is_pinned(&self) -> bool {
        self.inner.is_pinned()
    }

    fn shuffle_reduce_stage(&self) -> Option<ShuffleReduceStage> {
        Some(self.stage.clone())
    }
}

impl<T: Data> Rdd for WorkerReducedRdd<T> {
    type Item = T;

    fn get_rdd(&self) -> Arc<dyn Rdd<Item = T>> {
        Arc::new(self.clone())
    }

    fn get_rdd_base(&self) -> Arc<dyn RddBase> {
        Arc::new(self.clone())
    }

    fn compute(&self, split: Box<dyn Split>) -> Result<Box<dyn Iterator<Item = T>>, DataError> {
        self.inner.compute(split)
    }

    fn iterator(&self, split: Box<dyn Split>) -> Result<Box<dyn Iterator<Item = T>>, DataError> {
        self.inner.iterator(split)
    }
}
