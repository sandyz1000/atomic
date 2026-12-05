//! A `_task` pipeline as a real RDD node.
//!
//! In distributed mode `map_task`, `filter_task`, `flat_map_task` and `map_partitions_task`
//! do not run anything; they append a [`Step`] to a [`StagedPlan`]. The plan is dispatched
//! to workers as one `TaskEnvelope` per partition when an action fires. [`StagedRdd`] is the
//! RDD node that carries that plan, so every other transform composes on it like on any
//! parent: its driver-side `compute` runs the plan through the normal dispatch path and
//! caches the decoded partitions. A transform that cannot run on workers therefore forces a
//! stage boundary instead of reading an empty placeholder.
//!
//! Dispatching a plan starts a scheduler job, and a job cannot start inside another job's
//! executor. `compute` is reached from inside one when the driver encodes a shuffle's map
//! input. Callers that are about to run shuffle stages therefore call
//! [`materialize_upstream`] first, which runs every plan in the lineage from the top level.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Weak};

use parking_lot::Mutex;

use atomic_data::data::Data;
use atomic_data::dependency::{
    DeferredInput, Dependency, ResolvedInput, ShuffleDependency, reduce_side_shuffles,
};
use atomic_data::distributed::{Step, WireDecode, WireSerde};
use atomic_data::error::{DataError, DataResult};
use atomic_data::split::{Split, SplitStruct};

use crate::context::Context;
use crate::error::ComputeResult;
use crate::rdd::{Rdd, RddBase};

/// The un-staged RDD a plan starts from, with its element type erased.
trait PipelineSource: Send + Sync {
    fn base(&self) -> Arc<dyn RddBase>;

    /// Encodes every partition and returns the steps that must run before the plan's own: a
    /// shuffle read on workers leads with its `ShuffleReduce`. Runs any pending shuffle-map
    /// stage in the lineage first so a `ShuffledRdd` upstream has registered output to fetch.
    fn encode(&self, context: &Arc<Context>) -> ComputeResult<(Vec<Vec<u8>>, Vec<Step>)>;

    /// Runs `steps` over `partitions` through the scheduler.
    fn dispatch(
        &self,
        context: &Context,
        partitions: Vec<Vec<u8>>,
        steps: Vec<Step>,
    ) -> ComputeResult<Vec<Vec<u8>>>;

    fn has_upstream_shuffle(&self) -> bool {
        !reduce_side_shuffles(&self.base()).is_empty()
    }

    /// Whether the source is the reduce side of a shuffle that workers read.
    fn reads_on_workers(&self) -> bool;

    /// The source partitions and the leading `ShuffleReduce` step of a source that
    /// [`reads_on_workers`](Self::reads_on_workers), without running any stage.
    fn reduce_lead(&self) -> DataResult<PipelineInput>;
}

/// The source partitions of a pipeline and the steps that run before the plan's own.
pub(crate) type PipelineInput = (Vec<Vec<u8>>, Vec<Step>);

/// The partitions and leading step of a shuffle read that workers run, or `None` when the
/// reduce of `rdd` happens on the driver. Nothing runs here: the caller dispatches the map
/// stage first.
pub(crate) fn reduce_lead(rdd: &dyn RddBase) -> Option<DataResult<PipelineInput>> {
    let stage = rdd.shuffle_reduce_stage()?;
    let sources = (0..rdd.number_of_splits() as u64)
        .map(|partition| partition.to_le_bytes().to_vec())
        .collect();
    Some(stage.step().map(|step| (sources, vec![step])))
}

struct RddSource<S: Data> {
    rdd: Arc<dyn Rdd<Item = S>>,
    /// Encoded partitions, kept only when the lineage has no shuffle: those bytes cannot go
    /// stale, while a shuffle-backed source must be re-fetched after a map-output loss.
    encoded: Mutex<Option<Arc<Vec<Vec<u8>>>>>,
}

impl<S: Data + Clone + WireSerde> PipelineSource for RddSource<S> {
    fn base(&self) -> Arc<dyn RddBase> {
        self.rdd.get_rdd_base()
    }

    fn encode(&self, context: &Arc<Context>) -> ComputeResult<(Vec<Vec<u8>>, Vec<Step>)> {
        materialize_upstream(&self.base())?;
        let cacheable = !self.has_upstream_shuffle();
        if cacheable && let Some(parts) = self.encoded.lock().as_ref() {
            return Ok((parts.as_ref().clone(), Vec::new()));
        }
        if !cacheable {
            context.run_pending_shuffle_stages(&self.base(), vec![])?;
        }
        let (parts, leading) = context.pipeline_source(self.rdd.clone())?;
        if cacheable {
            *self.encoded.lock() = Some(Arc::new(parts.clone()));
        }
        Ok((parts, leading))
    }

    fn dispatch(
        &self,
        context: &Context,
        partitions: Vec<Vec<u8>>,
        steps: Vec<Step>,
    ) -> ComputeResult<Vec<Vec<u8>>> {
        context.dispatch_pipeline(self.rdd.clone(), partitions, steps)
    }

    fn reads_on_workers(&self) -> bool {
        self.rdd.shuffle_reduce_stage().is_some()
    }

    fn reduce_lead(&self) -> DataResult<PipelineInput> {
        reduce_lead(&*self.rdd).unwrap_or_else(|| {
            Err(DataError::Other(
                "the source of this plan does not read a shuffle on workers".to_string(),
            ))
        })
    }
}

/// Source RDD plus the steps to run over each of its partitions.
#[derive(Clone)]
pub(crate) struct StagedPlan {
    source: Arc<dyn PipelineSource>,
    steps: Vec<Step>,
}

/// Source partitions and steps, ready for `Context::dispatch_pipeline`.
pub(crate) struct ResolvedPlan {
    pub source_partitions: Vec<Vec<u8>>,
    pub steps: Vec<Step>,
}

impl StagedPlan {
    pub(crate) fn start<S>(source: Arc<dyn Rdd<Item = S>>, first: Step) -> Self
    where
        S: Data + Clone + WireSerde,
    {
        Self {
            source: Arc::new(RddSource {
                rdd: source,
                encoded: Mutex::new(None),
            }),
            steps: vec![first],
        }
    }

    /// A plan with no step of its own over `source`: it forwards the source's partitions.
    pub(crate) fn bare<S>(source: Arc<dyn Rdd<Item = S>>) -> Self
    where
        S: Data + Clone + WireSerde,
    {
        Self {
            source: Arc::new(RddSource {
                rdd: source,
                encoded: Mutex::new(None),
            }),
            steps: Vec::new(),
        }
    }

    /// A new plan with `step` appended; `self` is unchanged.
    pub(crate) fn then(&self, step: Step) -> Self {
        let mut steps = self.steps.clone();
        steps.push(step);
        Self {
            source: self.source.clone(),
            steps,
        }
    }

    /// Encodes the source and returns it with the steps. This is where a source that cannot
    /// be encoded surfaces, from the action that needs it.
    pub(crate) fn resolve(&self, context: &Arc<Context>) -> ComputeResult<ResolvedPlan> {
        let (source_partitions, mut steps) = self.source.encode(context)?;
        steps.extend(self.steps.iter().cloned());
        Ok(ResolvedPlan {
            source_partitions,
            steps,
        })
    }

    /// The input of a shuffle whose map stage runs this plan on workers, or `None` when the
    /// plan has to run on the driver first.
    ///
    /// A plan over a source with no shuffle upstream is resolved now and its encoded
    /// partitions ship with the steps. A plan over the reduce side of another shuffle that
    /// workers read stays deferred: the scheduler resolves it once that shuffle's stage has
    /// finished, and each map task reads its reduce partition on the worker itself. A plan
    /// behind a shuffle the driver reduces, or one that cannot be encoded, has no worker-side
    /// input; the shuffle then reads its parent [`StagedRdd`] and the action reports any
    /// failure.
    pub(crate) fn shuffle_source(&self, context: &Arc<Context>) -> Option<ShuffleSource> {
        if self.source.reads_on_workers() {
            return Some(ShuffleSource::Deferred(self.clone()));
        }
        if self.source.has_upstream_shuffle() {
            return None;
        }
        match self.resolve(context) {
            Ok(resolved) => Some(ShuffleSource::Encoded {
                partitions: resolved.source_partitions,
                steps: resolved.steps,
            }),
            Err(e) => {
                log::debug!("staged source not encoded ahead of the shuffle: {e}");
                None
            }
        }
    }
}

/// What feeds the map stage of a shuffle whose input steps run on workers.
pub(crate) enum ShuffleSource {
    /// Source rows the driver encoded already, with the steps that run on them.
    Encoded {
        partitions: Vec<Vec<u8>>,
        steps: Vec<Step>,
    },
    /// A plan over the reduce side of another shuffle, resolved when the stage dispatches.
    Deferred(StagedPlan),
}

impl ShuffleSource {
    /// This source with `step` appended to the steps that run before the shuffle write.
    pub(crate) fn then(self, step: Step) -> Self {
        match self {
            Self::Encoded {
                partitions,
                mut steps,
            } => {
                steps.push(step);
                Self::Encoded { partitions, steps }
            }
            Self::Deferred(plan) => Self::Deferred(plan.then(step)),
        }
    }

    /// `dep` fed by this source.
    pub(crate) fn feed(self, dep: ShuffleDependency) -> ShuffleDependency {
        match self {
            Self::Encoded { partitions, steps } => dep.with_staged_pipeline(partitions, steps),
            Self::Deferred(plan) => dep.with_deferred_input(Arc::new(DeferredPlan { plan })),
        }
    }
}

/// A plan resolved when its shuffle's map stage dispatches.
struct DeferredPlan {
    plan: StagedPlan,
}

impl DeferredInput for DeferredPlan {
    fn num_partitions(&self) -> usize {
        self.plan.source.base().number_of_splits()
    }

    fn resolve(&self) -> DataResult<ResolvedInput> {
        let (partitions, mut steps) = self.plan.source.reduce_lead()?;
        steps.extend(self.plan.steps.iter().cloned());
        Ok(ResolvedInput {
            partitions: Arc::new(partitions),
            steps,
        })
    }
}

/// Runs a plan and keeps its result, whatever the element type.
trait Materialize: Send + Sync {
    fn materialize(&self) -> Result<(), DataError>;
}

/// Plans that may still need to run, by RDD id; an entry leaves with its RDD.
static LIVE_PLANS: LazyLock<Mutex<HashMap<usize, Weak<dyn Materialize>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Runs every staged plan in `root`'s lineage (shuffle map inputs included), innermost
/// first, so a later `compute` finds the result instead of starting a job.
///
/// Call it from the top level, before running shuffle stages or encoding partitions.
pub(crate) fn materialize_upstream(root: &Arc<dyn RddBase>) -> Result<(), DataError> {
    let mut order = Vec::new();
    collect_post_order(root, &mut HashSet::new(), &mut order);
    for id in order {
        let plan = LIVE_PLANS.lock().get(&id).and_then(Weak::upgrade);
        if let Some(plan) = plan {
            plan.materialize()?;
        }
    }
    Ok(())
}

fn collect_post_order(rdd: &Arc<dyn RddBase>, seen: &mut HashSet<usize>, out: &mut Vec<usize>) {
    if !seen.insert(rdd.get_rdd_id()) {
        return;
    }
    for dependency in rdd.get_dependencies() {
        collect_dependency(&dependency, seen, out);
    }
    out.push(rdd.get_rdd_id());
}

fn collect_dependency(dependency: &Dependency, seen: &mut HashSet<usize>, out: &mut Vec<usize>) {
    match dependency {
        Dependency::OneToOne { rdd_base } | Dependency::Range { rdd_base, .. } => {
            collect_post_order(rdd_base, seen, out)
        }
        Dependency::CoalescedSplitDep { prev, .. } => collect_post_order(prev, seen, out),
        // Workers compute a deferred input. Running its plan here would pull the rows of an
        // intermediate stage through the driver, so only what lies behind the plan runs.
        Dependency::Shuffle(shuffle) if shuffle.is_deferred() => {
            for upstream in shuffle.get_rdd_base().get_dependencies() {
                collect_dependency(&upstream, seen, out);
            }
        }
        Dependency::Shuffle(shuffle) => collect_post_order(&shuffle.get_rdd_base(), seen, out),
    }
}

/// RDD node for a staged pipeline; `T` is the element type after the last step.
pub(crate) struct StagedRdd<T: Data> {
    core: Arc<StagedCore<T>>,
}

struct StagedCore<T: Data> {
    id: usize,
    context: Arc<Context>,
    plan: StagedPlan,
    dependencies: Vec<Dependency>,
    /// One decoded `Vec<T>` per partition, filled by the first run of the plan.
    materialized: Mutex<Option<Vec<Arc<Vec<T>>>>>,
}

impl<T: Data + Clone + WireSerde> StagedRdd<T> {
    pub(crate) fn new(id: usize, context: Arc<Context>, plan: StagedPlan) -> Self {
        let dependencies = vec![Dependency::OneToOne {
            rdd_base: plan.source.base(),
        }];
        let core = Arc::new(StagedCore {
            id,
            context,
            plan,
            dependencies,
            materialized: Mutex::new(None),
        });
        let live: Weak<dyn Materialize> = Arc::downgrade(&core) as Weak<StagedCore<T>>;
        LIVE_PLANS.lock().insert(id, live);
        Self { core }
    }
}

impl<T: Data> Drop for StagedCore<T> {
    fn drop(&mut self) {
        LIVE_PLANS.lock().remove(&self.id);
    }
}

impl<T: Data + Clone + WireSerde> StagedCore<T> {
    /// Runs the plan on the workers and decodes every partition, once.
    fn partitions(&self) -> Result<Vec<Arc<Vec<T>>>, DataError> {
        let mut slot = self.materialized.lock();
        if let Some(parts) = slot.as_ref() {
            return Ok(parts.clone());
        }
        let resolved = self.plan.resolve(&self.context)?;
        let raw =
            self.plan
                .source
                .dispatch(&self.context, resolved.source_partitions, resolved.steps)?;
        if self.plan.source.has_upstream_shuffle() {
            atomic_data::shuffle::traffic::record_decoded(raw.iter().map(Vec::len).sum());
        }
        let parts = raw
            .iter()
            .map(|bytes| Ok(Arc::new(Vec::<T>::decode_wire(bytes)?)))
            .collect::<Result<Vec<_>, DataError>>()?;
        *slot = Some(parts.clone());
        Ok(parts)
    }
}

impl<T: Data + Clone + WireSerde> Materialize for StagedCore<T> {
    fn materialize(&self) -> Result<(), DataError> {
        self.partitions().map(|_| ())
    }
}

impl<T: Data> Clone for StagedRdd<T> {
    fn clone(&self) -> Self {
        Self {
            core: self.core.clone(),
        }
    }
}

impl<T: Data + Clone + WireSerde> RddBase for StagedRdd<T> {
    fn get_rdd_id(&self) -> usize {
        self.core.id
    }

    fn get_op_name(&self) -> String {
        "staged".to_string()
    }

    fn get_dependencies(&self) -> Vec<Dependency> {
        self.core.dependencies.clone()
    }

    fn splits(&self) -> Vec<Box<dyn Split>> {
        (0..self.number_of_splits())
            .map(|index| Box::new(SplitStruct { index }) as Box<dyn Split>)
            .collect()
    }

    fn number_of_splits(&self) -> usize {
        self.core.plan.source.base().number_of_splits()
    }

    fn iterator_any(
        &self,
        split: Box<dyn Split>,
    ) -> Result<Box<dyn Iterator<Item = Box<dyn Data>>>, DataError> {
        Ok(Box::new(
            self.compute(split)?.map(|x| Box::new(x) as Box<dyn Data>),
        ))
    }
}

impl<T: Data + Clone + WireSerde> Rdd for StagedRdd<T> {
    type Item = T;

    fn get_rdd(&self) -> Arc<dyn Rdd<Item = T>> {
        Arc::new(self.clone())
    }

    fn get_rdd_base(&self) -> Arc<dyn RddBase> {
        Arc::new(self.clone())
    }

    fn compute(&self, split: Box<dyn Split>) -> Result<Box<dyn Iterator<Item = T>>, DataError> {
        let index = split.get_index();
        let parts = self.core.partitions()?;
        let part = parts.get(index).cloned().ok_or_else(|| {
            DataError::Other(format!(
                "staged partition {index} out of range ({} partitions)",
                parts.len()
            ))
        })?;
        Ok(Box::new(SharedVecIter {
            data: part,
            next: 0,
        }))
    }
}

/// Iterates a shared partition without copying it up front.
struct SharedVecIter<T> {
    data: Arc<Vec<T>>,
    next: usize,
}

impl<T: Clone> Iterator for SharedVecIter<T> {
    type Item = T;

    fn next(&mut self) -> Option<T> {
        let item = self.data.get(self.next)?.clone();
        self.next += 1;
        Some(item)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use atomic_data::distributed::{StepKind, TaskAction, TaskRuntime};

    fn step() -> Step {
        Step {
            task_name: "unused".to_string(),
            kind: StepKind::Task(TaskAction::Map),
            runtime: TaskRuntime::Native,
            payload: vec![],
        }
    }

    fn plan(context: &Arc<Context>) -> StagedPlan {
        let source = context.parallelize_typed(vec![1i32, 2, 3, 4], 2).into_rdd();
        StagedPlan::start(source, step())
    }

    #[test]
    fn test_then_keeps_original() {
        let context = Context::local().unwrap();
        let first = plan(&context);
        let longer = first.then(step());
        assert_eq!((first.steps.len(), longer.steps.len()), (1, 2));
    }

    #[test]
    fn test_resolve_lazy() {
        let context = Context::local().unwrap();
        let resolved = plan(&context).resolve(&context).unwrap();
        assert_eq!(resolved.source_partitions.len(), 2);
        assert_eq!(resolved.steps.len(), 1);
    }

    #[test]
    fn test_registry_cleanup() {
        let context = Context::local().unwrap();
        let id = context.new_rdd_id();
        let node = StagedRdd::<i32>::new(id, context.clone(), plan(&context));
        assert!(LIVE_PLANS.lock().contains_key(&id));
        std::mem::drop(node);
        assert!(!LIVE_PLANS.lock().contains_key(&id));
    }

    #[test]
    fn test_split_count() {
        let context = Context::local().unwrap();
        let node = StagedRdd::<i32>::new(context.new_rdd_id(), context.clone(), plan(&context));
        assert_eq!(node.number_of_splits(), 2);
        assert_eq!(node.splits().len(), 2);
    }

    #[test]
    fn test_shared_iter() {
        let rows = SharedVecIter {
            data: Arc::new(vec![7, 8, 9]),
            next: 1,
        };
        assert_eq!(rows.collect::<Vec<_>>(), vec![8, 9]);
    }
}
