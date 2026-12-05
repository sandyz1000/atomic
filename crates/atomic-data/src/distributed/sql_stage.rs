//! Wire types of [`EngineAction::SqlStage`](super::EngineAction::SqlStage): one task of a
//! distributed SQL stage.
//!
//! The step's `payload` is a [`SqlStagePayload`]; the task's `data` is the stage task index as
//! eight little-endian bytes. The plan itself (`plan_bytes`) is a `datafusion-proto` protobuf
//! the transport never looks inside: it is the one payload on the wire that is not rkyv.

use rkyv::with::Map;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use super::{Step, StepKind, TaskRuntime, WireEncode, WireUsize};
use crate::distributed::EngineAction;

/// `TASK_REGISTRY` key of the worker-side SQL stage handler.
///
/// The handler lives in `atomic-sql` and registers itself under this name, so a binary that
/// does not link `atomic-sql` has a different registry fingerprint and is refused before it
/// receives a plan.
pub const SQL_STAGE_KEY: &str = "atomic-sql::sql_stage";

/// Where one upstream stage's output lives, as bound by the scheduler at dispatch time.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct SqlStageInputRef {
    /// Stage id the plan's reader nodes name.
    pub stage_id: u32,
    /// Shuffle id under which the upstream tasks stored their output buckets.
    #[rkyv(with = WireUsize)]
    pub shuffle_id: usize,
    /// Shuffle-server URI of each upstream task's output, indexed by task; `None` is a lost
    /// output. Never part of the plan: it is rewritten for every dispatch, so a rerun of a
    /// lost upstream task is picked up without rebuilding the plan.
    pub locations: Vec<Option<String>>,
}

/// Limits one stage task enforces on the worker. A zero means unlimited.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct SqlTaskLimits {
    /// Memory pool of the task. Operators spill past their share; a task that cannot make
    /// progress inside the pool fails with [`SqlFailureKind::MemoryExceeded`].
    pub memory_bytes: u64,
    /// Disk the task may use for spill files.
    pub spill_bytes: u64,
    /// Wall-clock budget of the task.
    pub timeout_ms: u64,
    /// Rows a result-stage task may return; more fails with [`SqlFailureKind::RowLimit`].
    pub max_result_rows: u64,
}

/// Payload of one [`EngineAction::SqlStage`] step. One payload serves every task of the stage;
/// the task index selects the partition. `inputs[..].locations` is the only part the scheduler
/// rewrites per dispatch.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct SqlStagePayload {
    pub stage_id: u32,
    /// `datafusion-proto` bytes of the stage plan, rooted at a stage writer.
    pub plan_bytes: Vec<u8>,
    /// Shuffle id the task stores its buckets under, keyed `(shuffle_id, task, bucket)`.
    /// `None` for the result stage, whose task returns its batches in the result `data`.
    #[rkyv(with = Map<WireUsize>)]
    pub output_shuffle_id: Option<usize>,
    pub inputs: Vec<SqlStageInputRef>,
    pub limits: SqlTaskLimits,
}

impl SqlStagePayload {
    /// The pipeline step that runs this payload on a worker.
    pub fn into_step(self) -> crate::error::DataResult<Step> {
        Ok(Step {
            task_name: format!("sql-stage-{}", self.stage_id),
            kind: StepKind::Engine(EngineAction::SqlStage),
            runtime: TaskRuntime::Native,
            payload: self.encode_wire()?,
        })
    }
}

/// How a stage task failed, as far as the driver needs to tell failures apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlFailureKind {
    /// The plan bytes did not decode into a plan this worker can run.
    Decode,
    /// The plan holds a node a worker will not run (a write sink, a driver-only scan).
    Unsupported,
    /// The plan failed while running.
    Execution,
    /// The task could not make progress inside its memory pool.
    MemoryExceeded,
    /// The task ran past its wall-clock budget.
    Timeout,
    /// A result-stage task produced more rows than its limit.
    RowLimit,
    /// A shuffle input could not be read for a reason other than a lost output.
    Input,
    /// The driver closed the connection, so the task stopped early.
    Cancelled,
    /// A table partition the task scans is not in this worker's store. The message is a
    /// [`TableMiss`] line; the scheduler rebuilds the partition and retries the task.
    TableMiss,
}

impl SqlFailureKind {
    const fn tag(self) -> &'static str {
        match self {
            Self::Decode => "decode",
            Self::Unsupported => "unsupported",
            Self::Execution => "execution",
            Self::MemoryExceeded => "memory_exceeded",
            Self::Timeout => "timeout",
            Self::RowLimit => "row_limit",
            Self::Input => "input",
            Self::Cancelled => "cancelled",
            Self::TableMiss => "table_miss",
        }
    }

    fn from_tag(tag: &str) -> Option<Self> {
        [
            Self::Decode,
            Self::Unsupported,
            Self::Execution,
            Self::MemoryExceeded,
            Self::Timeout,
            Self::RowLimit,
            Self::Input,
            Self::Cancelled,
            Self::TableMiss,
        ]
        .into_iter()
        .find(|kind| kind.tag() == tag)
    }
}

/// A typed stage task failure.
///
/// Travels as one text line in a failed result's `error`, because the registered handler ABI
/// returns `Result<_, String>`; [`find_in`](Self::find_in) recovers it from a message that
/// wraps the line in further context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlFailure {
    pub kind: SqlFailureKind,
    pub message: String,
}

impl SqlFailure {
    const MARKER: &'static str = "atomic-sql-failure";

    pub fn new(kind: SqlFailureKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub fn to_line(&self) -> String {
        let message = self.message.replace(['\n', '\r'], " ");
        format!("{} kind={} {message}", Self::MARKER, self.kind.tag())
    }

    pub fn find_in(text: &str) -> Option<Self> {
        let rest = &text[text.find(Self::MARKER)? + Self::MARKER.len()..];
        let rest = rest.trim_start();
        let (kind, message) = rest.strip_prefix("kind=")?.split_once(' ')?;
        let message = message.lines().next().unwrap_or_default();
        Some(Self {
            kind: SqlFailureKind::from_tag(kind)?,
            message: message.to_string(),
        })
    }
}

/// Where a persisted table partition lives on a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableStore {
    /// An RDD partition in the worker's partition cache, keyed `(rdd_id, partition)`.
    Cache,
    /// A query-result partition in the worker's shuffle store, keyed `(shuffle_id, partition, 0)`.
    Output,
}

impl TableStore {
    const fn tag(self) -> &'static str {
        match self {
            Self::Cache => "cache",
            Self::Output => "output",
        }
    }

    fn from_tag(tag: &str) -> Option<Self> {
        [Self::Cache, Self::Output]
            .into_iter()
            .find(|store| store.tag() == tag)
    }
}

/// One table partition a scan needed and the worker did not hold.
///
/// It is the message of a [`SqlFailureKind::TableMiss`] failure, so the scheduler learns which
/// partition to rebuild from the failed result alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableMiss {
    pub store: TableStore,
    pub id: usize,
    pub partition: usize,
}

impl TableMiss {
    const MARKER: &'static str = "table-miss";

    /// The failure a worker reports for this miss.
    pub fn into_failure(self) -> SqlFailure {
        SqlFailure::new(
            SqlFailureKind::TableMiss,
            format!(
                "{} store={} id={} partition={}",
                Self::MARKER,
                self.store.tag(),
                self.id,
                self.partition
            ),
        )
    }

    /// Recover the miss from a failure message, however much context wraps it.
    pub fn find_in(text: &str) -> Option<Self> {
        let rest = &text[text.find(Self::MARKER)? + Self::MARKER.len()..];
        let mut fields = rest.split_whitespace();
        let store = TableStore::from_tag(fields.next()?.strip_prefix("store=")?)?;
        let id = fields.next()?.strip_prefix("id=")?.parse().ok()?;
        let partition = fields.next()?.strip_prefix("partition=")?.parse().ok()?;
        Some(Self {
            store,
            id,
            partition,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::distributed::{TaskEnvelope, WireDecode};

    #[test]
    fn table_miss_roundtrip() {
        let miss = TableMiss {
            store: TableStore::Output,
            id: 41,
            partition: 3,
        };
        let line = miss.into_failure().to_line();
        let failure = SqlFailure::find_in(&format!("stage 2: {line}")).unwrap();
        assert_eq!(failure.kind, SqlFailureKind::TableMiss);
        assert_eq!(TableMiss::find_in(&failure.message), Some(miss));
    }

    fn payload() -> SqlStagePayload {
        SqlStagePayload {
            stage_id: 3,
            plan_bytes: vec![1, 2, 3, 4],
            output_shuffle_id: Some((1_usize << 32) + 9),
            inputs: vec![SqlStageInputRef {
                stage_id: 2,
                shuffle_id: 41,
                locations: vec![Some("http://10.0.0.1:9000".into()), None],
            }],
            limits: SqlTaskLimits {
                memory_bytes: 1 << 20,
                spill_bytes: 1 << 24,
                timeout_ms: 30_000,
                max_result_rows: 100,
            },
        }
    }

    #[test]
    fn payload_roundtrip() {
        let bytes = payload().encode_wire().unwrap();
        assert_eq!(SqlStagePayload::decode_wire(&bytes).unwrap(), payload());
    }

    #[test]
    fn result_stage_roundtrip() {
        let mut result = payload();
        result.output_shuffle_id = None;
        let bytes = result.encode_wire().unwrap();
        assert_eq!(SqlStagePayload::decode_wire(&bytes).unwrap(), result);
    }

    #[test]
    fn step_in_envelope() {
        let step = payload().into_step().unwrap();
        assert_eq!(step.task_name, "sql-stage-3");
        let task = TaskEnvelope::new(1, 2, 3, 0, 5, "t".into(), vec![step], vec![]);
        let decoded = TaskEnvelope::decode_wire(&task.encode_wire().unwrap()).unwrap();
        assert!(matches!(
            decoded.steps[0].kind,
            StepKind::Engine(EngineAction::SqlStage)
        ));
        assert_eq!(
            SqlStagePayload::decode_wire(&decoded.steps[0].payload).unwrap(),
            payload()
        );
    }

    #[test]
    fn truncated_payload_rejected() {
        let bytes = payload().encode_wire().unwrap();
        assert!(SqlStagePayload::decode_wire(&bytes[..bytes.len() / 2]).is_err());
    }

    #[test]
    fn failure_line_roundtrip() {
        let failure = SqlFailure::new(SqlFailureKind::MemoryExceeded, "pool of 1024 bytes\nfull");
        let line = failure.to_line();
        assert!(!line.contains('\n'));
        let found = SqlFailure::find_in(&format!("task failed: {line}")).unwrap();
        assert_eq!(found.kind, SqlFailureKind::MemoryExceeded);
        assert_eq!(found.message, "pool of 1024 bytes full");
    }

    #[test]
    fn failure_absent() {
        assert_eq!(SqlFailure::find_in("plain failure"), None);
        assert_eq!(SqlFailure::find_in("atomic-sql-failure kind=nope x"), None);
    }
}
