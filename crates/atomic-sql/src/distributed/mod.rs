//! Distributed SQL: stage tasks on workers, stage outputs in the workers' shuffle stores.
//!
//! ```text
//! driver:  plan -> StageSplitter -> build_job (encode each stage plan) -> scheduler
//! worker:  SqlStage task -> decode plan -> run partition -> buckets into the shuffle store
//! reader:  ShuffleStageInput -> ShuffleFetcher -> buckets of every upstream task
//! ```

mod driver;
mod frames;
mod shuffle_input;
mod task;
mod worker;

pub(crate) use driver::run;
pub use driver::{DistributedQuery, Placement, build_job};
pub use frames::{FrameError, pack_frames, unpack_frames};
pub use shuffle_input::{BucketFetchError, BucketSource, ShuffleStageInput};
pub use task::{
    RuntimeHook, StageOutput, StageOutputStore, StageRuntime, StageTaskError, decode_result_rows,
    run_stage_task,
};
pub use worker::{SPILL_DIR_ENV, set_runtime_hook};
