//! Small worker tasks that keep table partitions: store, then release.
//!
//! Persisting an RDD partition is the engine's own `Cache` step, which keeps the bytes in the
//! worker's partition cache and echoes them back. [`TableOp::Discard`] follows it, so the echo
//! does not travel to the driver. Releasing a table is one task per holder.

use atomic_compute::registry::TaskEntry;
use atomic_data::cache::worker_partition_cache;
use atomic_data::distributed::{Step, StepKind, TaskAction, TaskRuntime};
use atomic_data::shuffle::cache::{SHUFFLE_DATA_KEY, SHUFFLE_INDEX_KEY};

/// `TASK_REGISTRY` key of the table maintenance handler.
pub const TABLE_OP_KEY: &str = "atomic-sql::table_op";

const OP_DISCARD: u8 = 0;
const OP_RELEASE_CACHE: u8 = 1;
const OP_RELEASE_OUTPUT: u8 = 2;

/// One maintenance operation on a worker's table storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableOp {
    /// Return nothing, whatever the task carried.
    Discard,
    /// Drop every cached partition of an RDD.
    ReleaseCache { rdd_id: usize },
    /// Drop the result partitions `0..partitions` of a table that this worker holds.
    ReleaseOutput {
        shuffle_id: usize,
        partitions: usize,
    },
}

impl TableOp {
    /// The pipeline step that runs this operation.
    pub fn into_step(self) -> Step {
        Step {
            task_name: TABLE_OP_KEY.to_string(),
            kind: StepKind::Task(TaskAction::Map),
            runtime: TaskRuntime::Native,
            payload: self.encode(),
        }
    }

    fn encode(self) -> Vec<u8> {
        let (op, a, b) = match self {
            Self::Discard => (OP_DISCARD, 0, 0),
            Self::ReleaseCache { rdd_id } => (OP_RELEASE_CACHE, rdd_id as u64, 0),
            Self::ReleaseOutput {
                shuffle_id,
                partitions,
            } => (OP_RELEASE_OUTPUT, shuffle_id as u64, partitions as u64),
        };
        let mut bytes = vec![op];
        bytes.extend_from_slice(&a.to_le_bytes());
        bytes.extend_from_slice(&b.to_le_bytes());
        bytes
    }

    fn decode(bytes: &[u8]) -> Result<Self, String> {
        let malformed = || "malformed table operation".to_string();
        let (op, rest) = bytes.split_first().ok_or_else(malformed)?;
        let (a, rest) = rest.split_first_chunk::<8>().ok_or_else(malformed)?;
        let (b, _) = rest.split_first_chunk::<8>().ok_or_else(malformed)?;
        let a = usize::try_from(u64::from_le_bytes(*a)).map_err(|_| malformed())?;
        let b = usize::try_from(u64::from_le_bytes(*b)).map_err(|_| malformed())?;
        match *op {
            OP_DISCARD => Ok(Self::Discard),
            OP_RELEASE_CACHE => Ok(Self::ReleaseCache { rdd_id: a }),
            OP_RELEASE_OUTPUT => Ok(Self::ReleaseOutput {
                shuffle_id: a,
                partitions: b,
            }),
            other => Err(format!("unknown table operation {other}")),
        }
    }

    /// Run the operation against this process's stores.
    fn apply(self) -> Result<(), String> {
        match self {
            Self::Discard => {}
            Self::ReleaseCache { rdd_id } => worker_partition_cache().remove_rdd(rdd_id),
            Self::ReleaseOutput {
                shuffle_id,
                partitions,
            } => {
                let cache = atomic_data::env::get_shuffle_cache()
                    .ok_or("this process has no shuffle store; it is not a worker")?;
                for partition in 0..partitions {
                    cache.remove(&(shuffle_id, partition, SHUFFLE_DATA_KEY));
                    cache.remove(&(shuffle_id, partition, SHUFFLE_INDEX_KEY));
                }
            }
        }
        Ok(())
    }
}

fn table_op_handler(_action: &TaskAction, payload: &[u8], _data: &[u8]) -> Result<Vec<u8>, String> {
    TableOp::decode(payload)?.apply()?;
    Ok(Vec::new())
}

inventory::submit! {
    TaskEntry {
        task_name: TABLE_OP_KEY,
        body_hash: 0,
        handler: table_op_handler,
    }
}

/// Referenced by the table code so the linker keeps this module, and with it the handler
/// registration above, in every binary that can register tables.
pub(crate) fn registered_key() -> &'static str {
    TABLE_OP_KEY
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payload_roundtrip() {
        for op in [
            TableOp::Discard,
            TableOp::ReleaseCache { rdd_id: 12 },
            TableOp::ReleaseOutput {
                shuffle_id: 1 << 33,
                partitions: 7,
            },
        ] {
            assert_eq!(TableOp::decode(&op.encode()), Ok(op));
        }
    }

    #[test]
    fn malformed_rejected() {
        assert!(TableOp::decode(&[]).is_err());
        assert!(TableOp::decode(&[1, 0, 0]).is_err());
        assert!(TableOp::decode(&[9; 17]).is_err());
    }

    #[test]
    fn release_cache_drops() {
        worker_partition_cache().put(990_001, 0, vec![1]);
        worker_partition_cache().put(990_001, 1, vec![2]);
        TableOp::ReleaseCache { rdd_id: 990_001 }
            .apply()
            .expect("apply");
        assert!(!worker_partition_cache().contains(990_001, 0));
        assert!(!worker_partition_cache().contains(990_001, 1));
    }
}
