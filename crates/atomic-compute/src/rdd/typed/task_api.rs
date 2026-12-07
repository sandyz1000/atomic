use super::*;

impl<T> TypedRdd<T>
where
    T: Data + Clone + WireSerde,
{
    /// Apply a `#[task]`-registered unary function element-wise.
    ///
    /// In **distributed** mode this is lazy — the op is accumulated into the
    /// `StagedPipeline` and only dispatched when an action (`collect`, `fold_task`) fires.
    /// In **local** mode it falls back to an in-process `MapperRdd`.
    ///
    /// # Example
    /// ```ignore
    /// let doubled = ctx.parallelize_typed(data, 2).map_task(Double).collect()?;
    /// ```
    pub fn map_task<U, F>(self, task: F) -> TypedRdd<U>
    where
        U: Data + Clone + WireSerde,
        F: UnaryTask<T, U>,
    {
        let context = self.context.clone();
        if !context.is_distributed() {
            let id = context.new_rdd_id();
            return TypedRdd::new(
                Arc::new(MapperRdd::new(id, self.rdd, move |x| task.call(x))),
                context,
            );
        }

        let payload = match task.encode_params() {
            Ok(payload) => payload,
            Err(e) => {
                let num_partitions = self.rdd.number_of_splits();
                return failed_rdd(
                    &self.context,
                    "encoding task parameters",
                    &e,
                    num_partitions,
                );
            }
        };
        let op = Step {
            task_name: F::NAME.to_string(),
            kind: StepKind::Task(TaskAction::Map),
            runtime: TaskRuntime::Native,
            payload,
        };
        self.stage(op)
    }

    /// Filter using a `#[task]`-registered predicate (return type `bool`).
    ///
    /// Lazy in distributed mode; eager (in-process `MapPartitionsRdd`) in local mode.
    ///
    /// # Example
    /// ```ignore
    /// let positives = ctx.parallelize_typed(data, 2).filter_task(IsPositive).collect()?;
    /// ```
    pub fn filter_task<F>(self, task: F) -> TypedRdd<T>
    where
        F: UnaryTask<T, bool>,
    {
        let context = self.context.clone();
        if !context.is_distributed() {
            let id = context.new_rdd_id();
            let filter_fn = move |_idx: usize, iter: Box<dyn Iterator<Item = T>>| {
                let task = task.clone();
                Box::new(iter.filter(move |x| task.call(x.clone()))) as Box<dyn Iterator<Item = T>>
            };
            return TypedRdd::new(
                Arc::new(MapPartitionsRdd::new(id, self.rdd, filter_fn)),
                context,
            );
        }

        let payload = match task.encode_params() {
            Ok(payload) => payload,
            Err(e) => {
                let num_partitions = self.rdd.number_of_splits();
                return failed_rdd(
                    &self.context,
                    "encoding task parameters",
                    &e,
                    num_partitions,
                );
            }
        };
        let op = Step {
            task_name: F::NAME.to_string(),
            kind: StepKind::Task(TaskAction::Filter),
            runtime: TaskRuntime::Native,
            payload,
        };
        self.stage(op)
    }

    /// FlatMap using a `#[task]`-registered function returning `Vec<U>`.
    ///
    /// Lazy in distributed mode; eager (in-process `FlatMapperRdd`) in local mode.
    ///
    /// # Example
    /// ```ignore
    /// let mirrored = ctx.parallelize_typed(data, 2).flat_map_task(Mirror).collect()?;
    /// ```
    pub fn flat_map_task<U, F>(self, task: F) -> TypedRdd<U>
    where
        U: Data + Clone + WireSerde,
        F: UnaryTask<T, Vec<U>>,
    {
        let context = self.context.clone();
        if !context.is_distributed() {
            let id = context.new_rdd_id();
            return TypedRdd::new(
                Arc::new(FlatMapperRdd::new(id, self.rdd, move |x| {
                    Box::new(task.call(x).into_iter())
                })),
                context,
            );
        }

        let payload = match task.encode_params() {
            Ok(payload) => payload,
            Err(e) => {
                let num_partitions = self.rdd.number_of_splits();
                return failed_rdd(
                    &self.context,
                    "encoding task parameters",
                    &e,
                    num_partitions,
                );
            }
        };
        let op = Step {
            task_name: F::NAME.to_string(),
            kind: StepKind::Task(TaskAction::FlatMap),
            runtime: TaskRuntime::Native,
            payload,
        };
        self.stage(op)
    }

    /// Apply a `#[task]`-registered `Vec<T> -> Vec<U>` function to each whole partition.
    ///
    /// The task is a `UnaryTask<Vec<T>, Vec<U>>` — the "element" is the entire partition.
    /// Unlike [`map_partitions`](Self::map_partitions) (closure, driver-only), this dispatches
    /// to the worker holding the partition in distributed mode.
    ///
    /// # Example
    /// ```ignore
    /// #[task] fn top2(mut items: Vec<i32>) -> Vec<i32> { items.sort(); items.into_iter().rev().take(2).collect() }
    /// let out = ctx.parallelize_typed(data, 2).map_partitions_task(Top2).collect()?;
    /// ```
    pub fn map_partitions_task<U, F>(self, task: F) -> TypedRdd<U>
    where
        U: Data + Clone + WireSerde,
        F: UnaryTask<Vec<T>, Vec<U>>,
    {
        let context = self.context.clone();
        if !context.is_distributed() {
            let id = context.new_rdd_id();
            let f = move |_idx: usize, iter: Box<dyn Iterator<Item = T>>| {
                let items: Vec<T> = iter.collect();
                Box::new(task.call(items).into_iter()) as Box<dyn Iterator<Item = U>>
            };
            return TypedRdd::new(Arc::new(MapPartitionsRdd::new(id, self.rdd, f)), context);
        }

        let payload = match task.encode_params() {
            Ok(payload) => payload,
            Err(e) => {
                let num_partitions = self.rdd.number_of_splits();
                return failed_rdd(
                    &self.context,
                    "encoding task parameters",
                    &e,
                    num_partitions,
                );
            }
        };
        let op = Step {
            task_name: F::NAME.to_string(),
            kind: StepKind::Task(TaskAction::MapPartitions),
            runtime: TaskRuntime::Native,
            payload,
        };
        self.stage(op)
    }

    /// Fold all elements using a `#[task]`-registered binary function.
    ///
    /// This is an **action** — it triggers computation and returns a single value.
    /// Dispatches the full staged pipeline (if any) plus the fold op as one round-trip,
    /// then combines per-partition fold results on the driver via a Reduce step.
    ///
    /// # Example
    /// ```ignore
    /// let total = ctx.parallelize_typed(data, 2).fold_task(0i32, Add)?;
    /// ```
    pub fn fold_task<F>(&self, init: T, task: F) -> Result<T, DataError>
    where
        F: BinaryTask<T>,
    {
        // Build pipeline: existing staged steps (if any) + fold op.
        let fold_payload = init
            .encode_wire()
            .map_err(|e| DataError::DowncastFailure(e.to_string()))?;
        let fold_op = Step {
            task_name: F::NAME.to_string(),
            kind: StepKind::Task(TaskAction::Fold),
            runtime: TaskRuntime::Native,
            payload: fold_payload,
        };

        let (source_partitions, mut steps) = self.resolve_pipeline()?;
        steps.push(fold_op);

        let raw_partition_outputs = self
            .context
            .dispatch_pipeline(self.rdd.clone(), source_partitions, steps)
            .map_err(|e| DataError::DowncastFailure(e.to_string()))?;

        let mut part_values: Vec<T> = raw_partition_outputs
            .into_iter()
            .map(|bytes| {
                T::decode_wire(&bytes).map_err(|e| DataError::DowncastFailure(e.to_string()))
            })
            .collect::<Result<_, _>>()?;

        if part_values.is_empty() {
            return Ok(init);
        }
        if part_values.len() == 1 {
            return Ok(part_values.remove(0));
        }

        Ok(part_values
            .into_iter()
            .reduce(|a, b| task.call(a, b))
            .unwrap_or(init))
    }

    /// Reduce all elements using a `#[task]`-registered binary function.
    ///
    /// Returns `None` if the RDD is empty. Prefer [`fold_task`] when a known identity
    /// value exists.
    ///
    /// Dispatches the full staged pipeline (if any) plus a `Reduce` op; each partition
    /// is reduced to a single element. The driver then combines the per-partition
    /// results with a second local Reduce.
    ///
    /// # Example
    /// ```ignore
    /// let total = ctx.parallelize_typed(data, 2).reduce_task(task_fn!(|a: i32, b: i32| a + b))?;
    /// ```
    pub fn reduce_task<F>(&self, task: F) -> Result<Option<T>, DataError>
    where
        F: BinaryTask<T>,
    {
        let reduce_op = Step {
            task_name: F::NAME.to_string(),
            kind: StepKind::Task(TaskAction::Reduce),
            runtime: TaskRuntime::Native,
            payload: vec![],
        };

        let (source_partitions, mut steps) = self.resolve_pipeline()?;
        steps.push(reduce_op);

        let partition_results_raw = self
            .context
            .dispatch_pipeline(self.rdd.clone(), source_partitions, steps)
            .map_err(|e| DataError::DowncastFailure(e.to_string()))?;

        // An empty partition reduces to no bytes at all: it has no value to contribute.
        let values: Vec<T> = partition_results_raw
            .into_iter()
            .filter(|b| !b.is_empty())
            .map(|b| T::decode_wire(&b).map_err(|e| DataError::DowncastFailure(e.to_string())))
            .collect::<Result<_, _>>()?;

        Ok(values.into_iter().reduce(|a, b| task.call(a, b)))
    }

    /// Aggregate with a distinct accumulator type using an
    /// [`AggregateTask<Acc, T>`](crate::task_traits::AggregateTask).
    ///
    /// This is an **action**. Each partition folds its elements into one `Acc` via `seq`
    /// (on workers in distributed mode, starting from the wire-encoded `zero`); the driver
    /// merges the per-partition accumulators with `comb`. This is the general reduction
    /// (`Acc != T`) that `fold_task`/`reduce_task` (`BinaryTask`, `Acc == T`) cannot express.
    ///
    /// The task type must be registered with
    /// [`register_aggregate_task!`](crate::register_aggregate_task) so the worker carries its
    /// handler.
    ///
    /// # Example
    /// ```ignore
    /// // mean via (sum, count)
    /// let (sum, n) = rdd.aggregate_task((0.0f64, 0u64), MeanTask::<i32>::default())?;
    /// ```
    pub fn aggregate_task<Acc, F>(&self, zero: Acc, task: F) -> Result<Acc, DataError>
    where
        Acc: Data + Clone + WireSerde,
        F: AggregateTask<Acc, T>,
    {
        let payload = zero
            .encode_wire()
            .map_err(|e| DataError::DowncastFailure(e.to_string()))?;
        let agg_op = Step {
            task_name: F::NAME.to_string(),
            kind: StepKind::Task(TaskAction::Aggregate),
            runtime: TaskRuntime::Native,
            payload,
        };

        let (source_partitions, mut steps) = self.resolve_pipeline()?;
        steps.push(agg_op);

        let raw = self
            .context
            .dispatch_pipeline(self.rdd.clone(), source_partitions, steps)
            .map_err(|e| DataError::DowncastFailure(e.to_string()))?;

        let partials: Vec<Acc> = raw
            .into_iter()
            .map(|b| Acc::decode_wire(&b).map_err(|e| DataError::DowncastFailure(e.to_string())))
            .collect::<Result<_, _>>()?;

        Ok(partials.into_iter().fold(zero, |a, b| task.comb(a, b)))
    }

    /// Arithmetic mean of the elements as `f64`.
    ///
    /// Uses the built-in [`MeanTask`](crate::builtin_tasks::mean::MeanTask) — each partition
    /// accumulates `(sum, count)` on the worker; the driver merges and divides. Returns an
    /// error on an empty RDD rather than `NaN`.
    ///
    /// Distributed `f64`/`f32` sums fold in partition-arrival order, so the result is not
    /// bit-identical to local mode.
    pub fn mean(&self) -> Result<f64, DataError>
    where
        crate::builtin_tasks::mean::MeanTask<T>: AggregateTask<(f64, u64), T> + Default,
    {
        let (sum, count) = self.aggregate_task(
            (0.0f64, 0u64),
            crate::builtin_tasks::mean::MeanTask::<T>::default(),
        )?;
        if count == 0 {
            return Err(DataError::DowncastFailure(
                "mean of empty collection".to_string(),
            ));
        }
        Ok(sum / count as f64)
    }

    /// Population variance of the elements as `f64`. Returns an error on an empty RDD.
    ///
    /// Delegates to [`stats`](Self::stats) — same single-pass `StatCounterTask` worker
    /// accumulator underlies both.
    ///
    /// Distributed float accumulation folds in partition-arrival order, so the result is not
    /// bit-identical to local mode.
    pub fn variance(&self) -> Result<f64, DataError>
    where
        crate::builtin_tasks::stats::StatCounterTask<T>:
            AggregateTask<(u64, f64, f64, f64, f64), T> + Default,
    {
        let stats = self.stats()?;
        if stats.count() == 0 {
            return Err(DataError::DowncastFailure(
                "variance of empty collection".to_string(),
            ));
        }
        Ok(stats.variance())
    }

    /// Population standard deviation of the elements as `f64` — `sqrt(variance())`.
    pub fn stdev(&self) -> Result<f64, DataError>
    where
        crate::builtin_tasks::stats::StatCounterTask<T>:
            AggregateTask<(u64, f64, f64, f64, f64), T> + Default,
    {
        Ok(self.variance()?.sqrt())
    }

    /// Single-pass summary statistics (count, mean, sum, min, max, variance, stdev).
    ///
    /// Uses the built-in [`StatCounterTask`](crate::builtin_tasks::stats::StatCounterTask) —
    /// each worker folds its partition into one accumulator; the driver merges them. Unlike
    /// calling `mean`/`variance`/`min`/`max` separately, this makes one pass over the data.
    pub fn stats(&self) -> Result<crate::builtin_tasks::stats::StatCounter, DataError>
    where
        crate::builtin_tasks::stats::StatCounterTask<T>:
            AggregateTask<(u64, f64, f64, f64, f64), T> + Default,
    {
        let acc = self.aggregate_task(
            crate::builtin_tasks::stats::STAT_ZERO,
            crate::builtin_tasks::stats::StatCounterTask::<T>::default(),
        )?;
        Ok(crate::builtin_tasks::stats::StatCounter::from_tuple(acc))
    }

    /// Approximate number of distinct elements via HyperLogLog (~1.6% standard error).
    ///
    /// Uses the built-in [`HllTask`](crate::builtin_tasks::hll::HllTask) — each worker folds its
    /// partition into a register vector; the driver merges them register-wise and estimates the
    /// cardinality. Far cheaper in memory than an exact `distinct().count()` on large datasets.
    pub fn count_approx_distinct(&self) -> Result<u64, DataError>
    where
        crate::builtin_tasks::hll::HllTask<T>: AggregateTask<Vec<u8>, T> + Default,
    {
        let regs = self.aggregate_task(
            crate::builtin_tasks::hll::hll_zero(),
            crate::builtin_tasks::hll::HllTask::<T>::default(),
        )?;
        Ok(crate::builtin_tasks::hll::hll_estimate(&regs))
    }

    /// Approximate distinct count at a caller-chosen accuracy. `relative_sd` is the target
    /// relative standard error (e.g. `0.05` for ~5%); smaller values use more registers and more
    /// memory. The precision travels in the accumulator, so no new task registration is needed.
    pub fn count_approx_distinct_sd(&self, relative_sd: f64) -> Result<u64, DataError>
    where
        crate::builtin_tasks::hll::HllTask<T>: AggregateTask<Vec<u8>, T> + Default,
    {
        let p = crate::builtin_tasks::hll::precision_for(relative_sd);
        let regs = self.aggregate_task(
            crate::builtin_tasks::hll::hll_zero_p(p),
            crate::builtin_tasks::hll::HllTask::<T>::default(),
        )?;
        Ok(crate::builtin_tasks::hll::hll_estimate(&regs))
    }

    /// Appends `op` to this RDD's pipeline, starting one over the current RDD if none is
    /// staged, and returns the RDD that carries the extended pipeline.
    ///
    /// Nothing is encoded here: the source is encoded when an action dispatches the plan,
    /// or when another transform first reads the result through the [`StagedRdd`] node.
    pub(super) fn stage<U>(self, op: Step) -> TypedRdd<U>
    where
        U: Data + Clone + WireSerde,
    {
        let plan = match &self.staged {
            Some(plan) => plan.then(op),
            None => StagedPlan::start(self.rdd.clone(), op),
        };
        let id = self.context.new_rdd_id();
        let node = StagedRdd::<U>::new(id, self.context.clone(), plan.clone());
        TypedRdd {
            rdd: Arc::new(node),
            context: self.context,
            staged: Some(plan),
            _marker: PhantomData,
        }
    }
}
