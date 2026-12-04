//! An RDD that reports a construction-time failure when an action reaches it.
//!
//! Some transforms need to run a job while they are built (sampling for a range partitioner,
//! collecting the small side of a join). Their signatures return an RDD, not a `Result`, so
//! when that job fails they return a [`FailedRdd`] instead of substituting empty data. The
//! first action over it fails with the original error.

use std::marker::PhantomData;
use std::sync::Arc;

use atomic_data::data::Data;
use atomic_data::dependency::Dependency;
use atomic_data::error::DataError;
use atomic_data::split::{Split, SplitStruct};

use crate::rdd::{Rdd, RddBase};

pub(crate) struct FailedRdd<T> {
    id: usize,
    reason: Arc<str>,
    num_partitions: usize,
    _marker: PhantomData<T>,
}

impl<T> FailedRdd<T> {
    pub(crate) fn new(id: usize, context: &str, error: &DataError, num_partitions: usize) -> Self {
        Self {
            id,
            reason: Arc::from(format!("{context}: {error}")),
            num_partitions: num_partitions.max(1),
            _marker: PhantomData,
        }
    }

    fn error(&self) -> DataError {
        DataError::Other(self.reason.to_string())
    }
}

impl<T> Clone for FailedRdd<T> {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            reason: self.reason.clone(),
            num_partitions: self.num_partitions,
            _marker: PhantomData,
        }
    }
}

impl<T: Data> RddBase for FailedRdd<T> {
    fn get_rdd_id(&self) -> usize {
        self.id
    }

    fn get_op_name(&self) -> String {
        "failed".to_string()
    }

    fn get_dependencies(&self) -> Vec<Dependency> {
        Vec::new()
    }

    fn splits(&self) -> Vec<Box<dyn Split>> {
        (0..self.num_partitions)
            .map(|index| Box::new(SplitStruct { index }) as Box<dyn Split>)
            .collect()
    }

    fn number_of_splits(&self) -> usize {
        self.num_partitions
    }

    fn iterator_any(
        &self,
        _split: Box<dyn Split>,
    ) -> Result<Box<dyn Iterator<Item = Box<dyn Data>>>, DataError> {
        Err(self.error())
    }
}

impl<T: Data> Rdd for FailedRdd<T> {
    type Item = T;

    fn get_rdd(&self) -> Arc<dyn Rdd<Item = T>> {
        Arc::new(self.clone())
    }

    fn get_rdd_base(&self) -> Arc<dyn RddBase> {
        Arc::new(self.clone())
    }

    fn compute(&self, _split: Box<dyn Split>) -> Result<Box<dyn Iterator<Item = T>>, DataError> {
        Err(self.error())
    }
}
