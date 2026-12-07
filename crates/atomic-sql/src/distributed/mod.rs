//! Distributed SQL: stage tasks on workers, stage outputs in the workers' shuffle stores.
//!
//! ```text
//! driver:  plan -> StageSplitter -> build_job (encode each stage plan) -> scheduler
//! worker:  SqlStage task -> decode plan -> run partition -> buckets into the shuffle store
//! reader:  ShuffleStageInput -> ShuffleFetcher -> buckets of every upstream task
//! ```

mod blob;
mod driver;
mod frames;
mod shuffle_input;
mod table_ops;
mod task;
mod worker;
mod worker_tables;

pub use blob::{BlobError, StageBlob};
pub use driver::{DistributedQuery, JobExtras, Placement, build_job, build_job_with};
pub(crate) use driver::{ensure_no_driver_scan, map_compute_error, map_run_error, run};
pub use frames::{FrameError, pack_frames, unpack_frames};
pub use shuffle_input::{BucketFetchError, BucketSource, ShuffleStageInput};
pub use table_ops::{TABLE_OP_KEY, TableOp};
pub use task::{
    RuntimeHook, StageOutput, StageOutputStore, StageRuntime, StageTaskError, decode_result_rows,
    run_stage_task,
};
pub use worker::{SPILL_DIR_ENV, set_runtime_hook};
pub use worker_tables::{TableMissError, WorkerTables};
