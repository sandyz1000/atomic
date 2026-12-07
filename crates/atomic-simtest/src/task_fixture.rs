//! Minimal task envelopes for exercising the transport without a real pipeline.

use atomic_data::distributed::{Step, StepKind, TaskAction, TaskEnvelope, TaskRuntime};

/// A single `no.op` map step. The fake worker never executes it; it only needs to decode.
pub fn noop_steps() -> Vec<Step> {
    vec![Step {
        task_name: "no.op".to_string(),
        kind: StepKind::Task(TaskAction::Map),
        runtime: TaskRuntime::Native,
        payload: vec![],
    }]
}

/// A task for `partition_id` in run 1, stage 2, carrying [`noop_steps`] and no data.
///
/// ```
/// let task = atomic_simtest::noop_task(3);
/// assert_eq!(task.partition_id, 3);
/// ```
pub fn noop_task(partition_id: usize) -> TaskEnvelope {
    TaskEnvelope::new(
        1,
        2,
        partition_id,
        0,
        partition_id,
        format!("sim-trace-{partition_id}"),
        noop_steps(),
        vec![],
    )
}
