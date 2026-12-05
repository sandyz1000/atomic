//! The worker-side [`TableSource`]: table scans read the partitions this worker stores.
//!
//! RDD partitions sit in the worker's partition cache as Arrow IPC bytes. Persisted query
//! results sit in its shuffle store, one map output per partition, bucket 0, in the framed
//! layout stage tasks write. A partition the worker does not hold, or cannot decode, is a
//! typed [`TableMissError`]; the scheduler rebuilds the partition and retries the scan.

use std::sync::Arc;

use atomic_data::cache::worker_partition_cache;
use atomic_data::distributed::wire_arrow::decode_batches;
use atomic_data::distributed::{TableMiss, TableStore};
use atomic_data::shuffle::cache::{ShuffleCache, get_consolidated_or_bucket};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use futures::stream;

use super::frames::unpack_frames;
use crate::stages::{BatchStream, TableRef, TableSource, TableSourceKind, decode_ipc_blob};

/// A table partition this worker was asked for and does not hold.
#[derive(Debug, thiserror::Error)]
#[error("{}", .0.into_failure().to_line())]
pub struct TableMissError(pub TableMiss);

/// Reads table partitions from this process's partition cache and shuffle store.
#[derive(Debug)]
pub struct WorkerTables {
    shuffle: Arc<dyn ShuffleCache>,
}

impl WorkerTables {
    pub fn new(shuffle: Arc<dyn ShuffleCache>) -> Self {
        Self { shuffle }
    }

    fn read_cached(&self, rdd_id: usize, partition: usize) -> Option<Vec<RecordBatch>> {
        let bytes = worker_partition_cache().get(rdd_id, partition)?;
        decode_batches(&bytes)
            .map_err(|e| log::error!("cached partition {rdd_id}/{partition} is unreadable: {e}"))
            .ok()
    }

    fn read_output(&self, shuffle_id: usize, partition: usize) -> Option<Vec<RecordBatch>> {
        let bytes = get_consolidated_or_bucket(self.shuffle.as_ref(), shuffle_id, partition, 0)?;
        let decoded = unpack_frames(&bytes)
            .map_err(|e| e.to_string())
            .and_then(|blobs| {
                let mut batches = Vec::new();
                for blob in blobs {
                    batches.extend(decode_ipc_blob(blob).map_err(|e| e.to_string())?);
                }
                Ok(batches)
            });
        decoded
            .map_err(|e| log::error!("table output {shuffle_id}/{partition} is unreadable: {e}"))
            .ok()
    }
}

impl TableSource for WorkerTables {
    fn read(&self, table: &TableRef, partition: usize) -> Result<BatchStream> {
        let (store, id, batches) = match table.kind {
            TableSourceKind::RddCache { rdd_id } => (
                TableStore::Cache,
                rdd_id,
                self.read_cached(rdd_id, partition),
            ),
            TableSourceKind::StageOutput { shuffle_id } => (
                TableStore::Output,
                shuffle_id,
                self.read_output(shuffle_id, partition),
            ),
        };
        let batches = batches.ok_or_else(|| {
            DataFusionError::External(Box::new(TableMissError(TableMiss {
                store,
                id,
                partition,
            })))
        })?;
        Ok(Box::pin(stream::iter(batches.into_iter().map(Ok))))
    }
}

#[cfg(test)]
mod tests {
    use atomic_data::distributed::wire_arrow::encode_batches;
    use atomic_data::shuffle::cache::{DashMapShuffleCache, write_consolidated};
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use futures::TryStreamExt;

    use super::*;
    use crate::distributed::frames::pack_frames;

    fn batch(values: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values.to_vec()))])
            .expect("batch")
    }

    fn ipc(batch: &RecordBatch) -> Vec<u8> {
        encode_batches(std::slice::from_ref(batch)).expect("encode")
    }

    async fn rows(stream: BatchStream) -> usize {
        let batches: Vec<RecordBatch> = stream.try_collect().await.expect("collect");
        batches.iter().map(RecordBatch::num_rows).sum()
    }

    fn miss_of(error: &DataFusionError) -> TableMiss {
        TableMiss::find_in(&error.to_string()).expect("a table miss")
    }

    #[tokio::test]
    async fn cache_partition_read() {
        let rdd_id = 880_001;
        worker_partition_cache().put(rdd_id, 2, ipc(&batch(&[1, 2, 3])));
        let tables = WorkerTables::new(Arc::new(DashMapShuffleCache::default()));
        let table = TableRef {
            table_id: 1,
            kind: TableSourceKind::RddCache { rdd_id },
        };
        assert_eq!(rows(tables.read(&table, 2).expect("read")).await, 3);
        let miss = miss_of(&tables.read(&table, 0).err().expect("miss"));
        assert_eq!(
            miss,
            TableMiss {
                store: TableStore::Cache,
                id: rdd_id,
                partition: 0
            }
        );
    }

    #[tokio::test]
    async fn output_partition_read() {
        let shuffle = Arc::new(DashMapShuffleCache::default());
        let frames = pack_frames([
            ipc(&batch(&[1, 2])).as_slice(),
            ipc(&batch(&[3])).as_slice(),
        ]);
        write_consolidated(shuffle.as_ref(), 55, 1, &[frames]).expect("store");
        let tables = WorkerTables::new(shuffle);
        let table = TableRef {
            table_id: 2,
            kind: TableSourceKind::StageOutput { shuffle_id: 55 },
        };
        assert_eq!(rows(tables.read(&table, 1).expect("read")).await, 3);
        let miss = miss_of(&tables.read(&table, 0).err().expect("miss"));
        assert_eq!(miss.store, TableStore::Output);
    }

    #[test]
    fn corrupt_bytes_miss() {
        let shuffle = Arc::new(DashMapShuffleCache::default());
        write_consolidated(shuffle.as_ref(), 56, 0, &[vec![1, 2, 3]]).expect("store");
        let tables = WorkerTables::new(shuffle);
        let table = TableRef {
            table_id: 3,
            kind: TableSourceKind::StageOutput { shuffle_id: 56 },
        };
        assert!(tables.read(&table, 0).is_err());
    }
}
