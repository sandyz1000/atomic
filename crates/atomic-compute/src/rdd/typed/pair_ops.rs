use std::any::TypeId;

use atomic_data::partitioner::{CustomPartitioner, NamedPartitioner};

use crate::builtin_tasks::{max::MaxTask, min::MinTask, sum::SumTask};

use super::*;

/// Wiring for a map-side `CombineByKey` pre-combine step: the step to append to the staged
/// pipeline, plus whether it pre-combines the shuffle input into `(K, C)` pairs (`C != V`).
struct CombineWiring {
    step: Step,
    map_side_combined: bool,
}

/// Build the `CombineByKey` engine step. `task_name` is empty — the op is framework-handled
/// and requires no worker capability lookup; `combine_key` selects the worker handler.
fn combine_step(combine_key: &str, lift_task_name: Option<&str>, merge_task_name: &str) -> Step {
    Step {
        task_name: String::new(),
        kind: StepKind::Engine(EngineAction::CombineByKey {
            combine_key: combine_key.to_string(),
            lift_task_name: lift_task_name.map(str::to_string),
            merge_task_name: merge_task_name.to_string(),
        }),
        runtime: TaskRuntime::Native,
        payload: vec![],
    }
}

/// The worker-side form of a per-key merge by the registered binary task `task`.
///
/// `None` when the task carries bound parameters: the reduce handler calls the task by name
/// and cannot rebuild them, so the merge stays on the driver.
fn merge_reduce<V, B: BinaryTask<V>>(task: &B, zero: Option<Vec<u8>>) -> Option<ReduceKind> {
    task.encode_params()
        .is_ok_and(|params| params.is_empty())
        .then(|| ReduceKind::Merge {
            merge_task: B::NAME.to_string(),
            zero,
        })
}

impl<K, V> TypedRdd<(K, V)>
where
    K: Data + Eq + std::hash::Hash + Clone,
    V: Data + Clone,
{
    pub fn keys(self) -> TypedRdd<K> {
        self.map_rdd(|id, rdd| MapperRdd::new(id, rdd, |(k, _v)| k))
    }

    pub fn values(self) -> TypedRdd<V> {
        self.map_rdd(|id, rdd| MapperRdd::new(id, rdd, |(_k, v)| v))
    }

    /// Combine values for each key using three aggregation functions.
    ///
    /// - `create_combiner(V) -> C`: starts a combiner for the first value of a key.
    /// - `merge_value(C, V) -> C`: merges a new value into an existing combiner.
    /// - `merge_combiners(C, C) -> C`: merges two combiners (for cross-partition merging).
    ///
    /// This is the generalisation of `reduce_by_key` (`C = V`) and `group_by_key` (`C = Vec<V>`).
    pub fn combine_by_key<C, CC, MV, MC>(
        self,
        create_combiner: CC,
        merge_value: MV,
        merge_combiners: MC,
        num_partitions: usize,
    ) -> TypedRdd<(K, C)>
    where
        C: Data + Clone + WireSerde,
        CC: Fn(V) -> C + Clone + Send + Sync + 'static,
        MV: Fn(C, V) -> C + Clone + Send + Sync + 'static,
        MC: Fn(C, C) -> C + Clone + Send + Sync + 'static,
        K: WireSerde,
        V: WireSerde,
    {
        self.combine_by_key_with(
            create_combiner,
            merge_value,
            merge_combiners,
            num_partitions,
            None,
        )
    }

    /// [`combine_by_key`](Self::combine_by_key) whose reduce also runs on workers when
    /// `reduce` names its registered equivalent.
    pub(crate) fn combine_by_key_with<C, CC, MV, MC>(
        self,
        create_combiner: CC,
        merge_value: MV,
        merge_combiners: MC,
        num_partitions: usize,
        reduce: Option<ReduceKind>,
    ) -> TypedRdd<(K, C)>
    where
        C: Data + Clone + WireSerde,
        CC: Fn(V) -> C + Clone + Send + Sync + 'static,
        MV: Fn(C, V) -> C + Clone + Send + Sync + 'static,
        MC: Fn(C, C) -> C + Clone + Send + Sync + 'static,
        K: WireSerde,
        V: WireSerde,
    {
        use crate::rdd::shuffled::ShuffledRdd;
        use atomic_data::aggregator::Aggregator;
        use atomic_data::shuffle::fetcher::ShuffleFetcher;

        let mv2 = merge_value.clone();
        let mc2 = merge_combiners.clone();
        let aggregator = Arc::new(Aggregator::<K, V, C>::new(
            Arc::new(move |v: V| create_combiner(v)),
            Arc::new(move |c: &mut C, v: V| *c = mv2(c.clone(), v)),
            Arc::new(move |c1: &mut C, c2: C| *c1 = mc2(c1.clone(), c2)),
        ));

        let partitioner = Partitioner::hash::<K>(num_partitions.max(1));
        let shuffle_id = self.context.new_shuffle_id();
        let rdd_id = self.context.new_rdd_id();
        let tracker = atomic_data::env::get_map_output_tracker()
            .unwrap_or_else(|| Arc::new(atomic_data::shuffle::MapOutputTracker::default()));
        let fetcher = Arc::new(ShuffleFetcher::new(tracker));

        let staged_info = self.staged_shuffle_input();

        let shuffled = ShuffledRdd::<K, V, C>::new_with_staged(
            rdd_id,
            shuffle_id,
            self.rdd,
            aggregator,
            partitioner,
            fetcher,
            staged_info,
            None,
        );
        let shuffled = match reduce {
            Some(kind) => shuffled.with_reduce(kind),
            None => shuffled,
        };
        TypedRdd::new(Arc::new(shuffled), self.context)
    }

    /// Re-partition this pair RDD using a user-defined `CustomPartitioner`.
    ///
    /// All existing `(K, V)` pairs are preserved; only the partition assignment changes.
    /// Triggers a shuffle.
    pub fn partition_by<P>(self, partitioner: P) -> TypedRdd<(K, V)>
    where
        P: CustomPartitioner + 'static,
        V: WireSerde,
        K: WireSerde,
    {
        let p = Partitioner::from_custom(partitioner);
        let (rows, _) = self.repartitioned(p);
        rows
    }

    /// Re-partition using a registered [`NamedPartitioner`] — the distributed-capable
    /// counterpart to [`partition_by`](Self::partition_by).
    ///
    /// Because the partitioner is shipped to workers by name (it must be registered
    /// with `atomic_compute::register_partitioner!(P)`), the custom partitioning is
    /// applied on the workers rather than degrading to hash. `partitioner`'s only
    /// shipped state is its partition count; the worker rebuilds it via `P::create`.
    ///
    /// The reduce runs on workers too: each reduce task fetches its bucket and returns the
    /// rows as they are, and a following stage starts from them on the same worker.
    pub fn partition_by_named<P>(self, partitioner: P) -> TypedRdd<(K, V)>
    where
        P: NamedPartitioner,
        V: WireSerde,
        K: WireSerde,
    {
        let p = Partitioner::from_named::<P>(partitioner.num_partitions());
        let (rows, shuffled) = self.repartitioned(p);
        match shuffled {
            Some(stage) => rows.reduced_on_workers(stage),
            None => rows,
        }
    }

    /// Every row of this RDD in the partition `partitioner` picks for its key, and the
    /// stage that reads those rows back on workers when the binary registered a handler.
    fn repartitioned(
        self,
        partitioner: Partitioner,
    ) -> (TypedRdd<(K, V)>, Option<ShuffleReduceStage>)
    where
        K: WireSerde,
        V: WireSerde,
    {
        use atomic_data::aggregator::Aggregator;
        let (shuffled, context) = self.shuffle_by(
            Arc::new(Aggregator::<K, V, Vec<V>>::default()),
            partitioner,
            None,
        );
        let stage = shuffled.worker_stage(PASSTHROUGH_SUFFIX, ReduceKind::Passthrough);
        let rows = TypedRdd::new(Arc::new(shuffled), context).map_partitions(|iter| {
            Box::new(iter.flat_map(|(k, vs): (K, Vec<V>)| {
                vs.into_iter()
                    .map(move |v| (k.clone(), v))
                    .collect::<Vec<_>>()
            })) as Box<dyn Iterator<Item = (K, V)>>
        });
        (rows, stage)
    }

    /// Internal: `combine_by_key` with an explicit `Partitioner` instead of hash.
    pub(crate) fn combine_by_key_partitioned<C, CC, MV, MC>(
        self,
        create_combiner: CC,
        merge_value: MV,
        merge_combiners: MC,
        partitioner: Partitioner,
        comparator: Option<atomic_data::dependency::KeyComparator<K>>,
    ) -> TypedRdd<(K, C)>
    where
        C: Data + Clone + WireSerde,
        CC: Fn(V) -> C + Clone + Send + Sync + 'static,
        MV: Fn(C, V) -> C + Clone + Send + Sync + 'static,
        MC: Fn(C, C) -> C + Clone + Send + Sync + 'static,
        K: WireSerde,
        V: WireSerde,
    {
        use atomic_data::aggregator::Aggregator;

        let mv2 = merge_value.clone();
        let mc2 = merge_combiners.clone();
        let aggregator = Arc::new(Aggregator::<K, V, C>::new(
            Arc::new(move |v: V| create_combiner(v)),
            Arc::new(move |c: &mut C, v: V| *c = mv2(c.clone(), v)),
            Arc::new(move |c1: &mut C, c2: C| *c1 = mc2(c1.clone(), c2)),
        ));
        let (shuffled, context) = self.shuffle_by(aggregator, partitioner, comparator);
        TypedRdd::new(Arc::new(shuffled), context)
    }

    /// The shuffle of this RDD by `partitioner`, reduced on the driver with `aggregator`.
    /// The map stage runs on workers, fed by the staged pipeline or the earlier shuffle this
    /// RDD reads, when there is one.
    pub(crate) fn shuffle_by<C>(
        self,
        aggregator: Arc<atomic_data::aggregator::Aggregator<K, V, C>>,
        partitioner: Partitioner,
        comparator: Option<atomic_data::dependency::KeyComparator<K>>,
    ) -> (crate::rdd::shuffled::ShuffledRdd<K, V, C>, Arc<Context>)
    where
        C: Data + Clone + WireSerde,
        K: WireSerde,
        V: WireSerde,
    {
        use crate::rdd::shuffled::ShuffledRdd;
        use atomic_data::shuffle::fetcher::ShuffleFetcher;

        let shuffle_id = self.context.new_shuffle_id();
        let rdd_id = self.context.new_rdd_id();
        let tracker = atomic_data::env::get_map_output_tracker()
            .unwrap_or_else(|| Arc::new(atomic_data::shuffle::MapOutputTracker::default()));
        let fetcher = Arc::new(ShuffleFetcher::new(tracker));

        let staged_info = self.staged_shuffle_input();

        let shuffled = ShuffledRdd::<K, V, C>::new_with_staged(
            rdd_id,
            shuffle_id,
            self.rdd,
            aggregator,
            partitioner,
            fetcher,
            staged_info,
            comparator,
        );
        (shuffled, self.context)
    }

    /// Fold values for each key with an initial zero value.
    ///
    /// Equivalent to `combine_by_key` where the combiner type equals the value type.
    /// `zero` must be a neutral element: `f(zero.clone(), v) == v`.
    pub(crate) fn fold_by_key<F>(
        self,
        zero: V,
        f: F,
        num_partitions: usize,
        reduce: Option<ReduceKind>,
    ) -> TypedRdd<(K, V)>
    where
        F: Fn(V, V) -> V + Clone + Send + Sync + 'static,
        V: WireSerde,
        K: WireSerde,
    {
        let f1 = f.clone();
        let f2 = f.clone();
        let f3 = f;
        let z1 = zero.clone();
        self.combine_by_key_with(move |v| f1(z1.clone(), v), f2, f3, num_partitions, reduce)
    }

    /// What feeds a shuffle's map stage when its input steps run on workers: the staged
    /// pipeline resolved to encoded source rows or, over the reduce side of an earlier
    /// shuffle, a plan that workers resolve themselves once that shuffle has finished.
    ///
    /// `None` outside distributed mode, for a source that has to be computed on the driver,
    /// or when it cannot be encoded yet: the shuffle then takes its parent as input and the
    /// action that runs it reports any failure.
    pub(super) fn staged_shuffle_input(&self) -> Option<ShuffleSource>
    where
        K: WireSerde,
        V: WireSerde,
    {
        if !self.context.is_distributed() {
            return None;
        }
        match &self.staged {
            Some(plan) => plan.shuffle_source(&self.context),
            None if self.rdd.shuffle_reduce_stage().is_some() => {
                Some(ShuffleSource::Deferred(StagedPlan::bare(self.rdd.clone())))
            }
            None => None,
        }
    }

    /// Wiring for an opt-in map-side `CombineByKey` step: the step appended to the staged
    /// pipeline, plus whether it pre-combines into `(K, C)` (`map_side_combined`, `C != V`).
    fn combine_wiring_cv(&self, merge_task_name: &str) -> Option<CombineWiring>
    where
        K: WireSerde + 'static,
        V: WireSerde + 'static,
    {
        self.staged_shuffle_input()?;
        let key = crate::registry::combine_handler_registered(TypeId::of::<(K, V)>())?;
        Some(CombineWiring {
            step: combine_step(key, None, merge_task_name),
            map_side_combined: false,
        })
    }

    /// Wiring for the `C != V` lift case (`aggregate_by_key_task`): the pre-combine ships
    /// `(K, C)` pairs, so `map_side_combined` is set and the reduce side fetches `(K, C)`.
    fn combine_wiring_lift<C>(
        &self,
        lift_task_name: &str,
        merge_task_name: &str,
    ) -> Option<CombineWiring>
    where
        K: WireSerde + 'static,
        V: WireSerde + 'static,
        C: 'static,
    {
        self.staged_shuffle_input()?;
        let key = crate::registry::combine_handler_registered(TypeId::of::<(K, V, C)>())?;
        Some(CombineWiring {
            step: combine_step(key, Some(lift_task_name), merge_task_name),
            map_side_combined: true,
        })
    }

    /// Shared combine-shuffle builder for the `_task` reductions, used only when the gate
    /// held (distributed, a staged pipeline precedes the shuffle, and a combine handler is
    /// registered). Builds the same `Aggregator`/`ShuffledRdd` the closure substrate does,
    /// then appends `combine.step` to the staged pipeline so the workers pre-combine before
    /// the shuffle write.
    fn build_shuffle_combine<C, CC, MV, MC>(
        self,
        create_combiner: CC,
        merge_value: MV,
        merge_combiners: MC,
        partitioner: Partitioner,
        combine: CombineWiring,
        reduce: Option<ReduceKind>,
    ) -> TypedRdd<(K, C)>
    where
        C: Data + Clone + WireSerde,
        CC: Fn(V) -> C + Clone + Send + Sync + 'static,
        MV: Fn(C, V) -> C + Clone + Send + Sync + 'static,
        MC: Fn(C, C) -> C + Clone + Send + Sync + 'static,
        K: WireSerde,
        V: WireSerde,
    {
        use crate::rdd::shuffled::ShuffledRdd;
        use atomic_data::aggregator::Aggregator;
        use atomic_data::shuffle::fetcher::ShuffleFetcher;

        let mv2 = merge_value.clone();
        let mc2 = merge_combiners.clone();
        let aggregator = Arc::new(Aggregator::<K, V, C>::new(
            Arc::new(move |v: V| create_combiner(v)),
            Arc::new(move |c: &mut C, v: V| *c = mv2(c.clone(), v)),
            Arc::new(move |c1: &mut C, c2: C| *c1 = mc2(c1.clone(), c2)),
        ));

        let shuffle_id = self.context.new_shuffle_id();
        let rdd_id = self.context.new_rdd_id();
        let tracker = atomic_data::env::get_map_output_tracker()
            .unwrap_or_else(|| Arc::new(atomic_data::shuffle::MapOutputTracker::default()));
        let fetcher = Arc::new(ShuffleFetcher::new(tracker));

        let map_side_combined = combine.map_side_combined;
        // The gate guarantees the staged input resolves; append the combine step to it.
        let staged_info = self
            .staged_shuffle_input()
            .map(|source| source.then(combine.step.clone()));

        let shuffled = if map_side_combined {
            ShuffledRdd::<K, V, C>::new_with_staged_combined(
                rdd_id,
                shuffle_id,
                self.rdd,
                aggregator,
                partitioner,
                fetcher,
                staged_info,
            )
        } else {
            ShuffledRdd::<K, V, C>::new_with_staged(
                rdd_id,
                shuffle_id,
                self.rdd,
                aggregator,
                partitioner,
                fetcher,
                staged_info,
                None,
            )
        };
        let shuffled = match reduce {
            Some(kind) => shuffled.with_reduce(kind),
            None => shuffled,
        };
        TypedRdd::new(Arc::new(shuffled), self.context)
    }

    /// Reduce values per key using a registered binary task — the content-addressed
    /// form of [`reduce_by_key`](Self::reduce_by_key).
    ///
    /// Runs the same shuffle; the merge is a `#[task]`, so it is part of the registry
    /// fingerprint and the job uses one task-based API for local and distributed runs.
    /// When `register_combine!(K, V)` is present and a `_task` pipeline precedes
    /// this op in distributed mode, values are pre-combined per key on the map side.
    ///
    /// # Example
    /// ```ignore
    /// #[task] fn add(a: u32, b: u32) -> u32 { a + b }
    /// let sums = pair_rdd.reduce_by_key_task(Add);
    /// ```
    pub fn reduce_by_key_task<B>(self, task: B) -> TypedRdd<(K, V)>
    where
        B: BinaryTask<V>,
        K: WireSerde,
        V: WireSerde,
    {
        // No combine handler registered (or no staged pipeline / local mode): fall back to the
        // unchanged closure substrate — byte-identical to today's behaviour.
        let reduce = merge_reduce(&task, None);
        match self.combine_wiring_cv(B::NAME) {
            None => self.reduce_by_key_with(move |a, b| task.call(a, b), reduce),
            Some(combine) => {
                let partitioner = Partitioner::hash::<K>(self.context.default_parallelism().max(1));
                let f = move |a: V, b: V| task.call(a, b);
                let f2 = f.clone();
                self.build_shuffle_combine(
                    |v| v,
                    move |c: V, v: V| f(c, v),
                    move |c1: V, c2: V| f2(c1, c2),
                    partitioner,
                    combine,
                    reduce,
                )
            }
        }
    }

    /// Fold values per key from `zero` using a registered binary task — the
    /// content-addressed form of [`fold_by_key`](Self::fold_by_key). Supports the same
    /// opt-in map-side pre-combine as [`reduce_by_key_task`](Self::reduce_by_key_task).
    pub fn fold_by_key_task<B>(self, zero: V, task: B, num_partitions: usize) -> TypedRdd<(K, V)>
    where
        B: BinaryTask<V>,
        V: WireSerde,
        K: WireSerde,
    {
        let reduce = merge_reduce(&task, zero.encode_wire().ok());
        match self.combine_wiring_cv(B::NAME) {
            None => self.fold_by_key(zero, move |a, b| task.call(a, b), num_partitions, reduce),
            Some(combine) => {
                let partitioner = Partitioner::hash::<K>(num_partitions.max(1));
                let f = move |a: V, b: V| task.call(a, b);
                let f1 = f.clone();
                let f2 = f.clone();
                let z1 = zero.clone();
                self.build_shuffle_combine(
                    move |v: V| f1(z1.clone(), v),
                    move |c: V, v: V| f(c, v),
                    move |c1: V, c2: V| f2(c1, c2),
                    partitioner,
                    combine,
                    reduce,
                )
            }
        }
    }

    /// Aggregate values per key into a different accumulator type `C`, using two
    /// registered tasks — the `C != V` generalisation of
    /// [`reduce_by_key_task`](Self::reduce_by_key_task).
    ///
    /// - `lift: UnaryTask<V, C>` turns one value into a single-element accumulator.
    /// - `merge: BinaryTask<C>` combines two accumulators. It must be associative and
    ///   commutative: it runs both per-partition (map side) and across partitions
    ///   (reduce side) after the shuffle.
    ///
    /// This expresses the canonical "lift each value into a monoid, then sum in the
    /// monoid" shape — averages, min/max-by, set union, histograms, top-k — the cases
    /// where the accumulator is not the value type and so `reduce_by_key_task` cannot
    /// apply. Both functions are `#[task]`s, so the merge is part of the registry
    /// fingerprint and the job runs identically in local and distributed mode.
    ///
    /// Register the shuffle handler for the *value* wire type, as with any keyed
    /// reduction: `register_shuffle_map!(K, V)`.
    ///
    /// # Example
    /// ```ignore
    /// // Mean rating per movie: lift each rating into (sum, count), merge component-wise.
    /// #[task] fn to_sum_count(r: f64) -> (f64, u64) { (r, 1) }
    /// #[task] fn add_sum_count(a: (f64, u64), b: (f64, u64)) -> (f64, u64) {
    ///     (a.0 + b.0, a.1 + b.1)
    /// }
    /// let means = ratings // TypedRdd<(MovieId, f64)>
    ///     .aggregate_by_key_task(ToSumCount, AddSumCount, 8)
    ///     .map_task(task_fn!(|kv: (MovieId, (f64, u64))| -> (MovieId, f64) {
    ///         (kv.0, kv.1.0 / kv.1.1 as f64)
    ///     }));
    /// ```
    pub fn aggregate_by_key_task<C, L, M>(
        self,
        lift: L,
        merge: M,
        num_partitions: usize,
    ) -> TypedRdd<(K, C)>
    where
        C: Data + Clone + WireSerde,
        L: UnaryTask<V, C>,
        M: BinaryTask<C>,
        K: WireSerde,
        V: WireSerde,
    {
        match self.combine_wiring_lift::<C>(L::NAME, M::NAME) {
            None => {
                // No lift-combine handler registered: unchanged closure substrate.
                let lift_mv = lift.clone();
                let merge_mv = merge.clone();
                self.combine_by_key(
                    move |v| lift.call(v),
                    move |c, v| merge_mv.call(c, lift_mv.call(v)),
                    move |c1, c2| merge.call(c1, c2),
                    num_partitions,
                )
            }
            Some(combine) => {
                let partitioner = Partitioner::hash::<K>(num_partitions.max(1));
                let lift_cc = lift.clone();
                let lift_mv = lift;
                let merge_mv = merge.clone();
                let reduce = merge_reduce(&merge, None);
                let merge_mc = merge;
                self.build_shuffle_combine(
                    move |v| lift_cc.call(v),
                    move |c, v| merge_mv.call(c, lift_mv.call(v)),
                    move |c1, c2| merge_mc.call(c1, c2),
                    partitioner,
                    combine,
                    reduce,
                )
            }
        }
    }

    /// Transform each value with a registered unary task, keeping the key — the
    /// content-addressed, key-preserving form of a value map.
    pub fn map_values_task<W, B>(self, task: B) -> TypedRdd<(K, W)>
    where
        W: Data + Clone,
        B: UnaryTask<V, W>,
    {
        self.map_rdd(move |id, rdd| MapperRdd::new(id, rdd, move |(k, v)| (k, task.call(v))))
    }

    /// Flat-map each value with a registered task returning `Vec<W>`, pairing every produced
    /// element with the original key.
    pub fn flat_map_values_task<W, B>(self, task: B) -> TypedRdd<(K, W)>
    where
        W: Data + Clone,
        B: UnaryTask<V, Vec<W>>,
    {
        self.map_rdd(move |id, rdd| {
            FlatMapperRdd::new(id, rdd, move |(k, v)| {
                Box::new(task.call(v).into_iter().map(move |w| (k.clone(), w)))
                    as Box<dyn Iterator<Item = (K, W)>>
            })
        })
    }

    /// Sum the values for each key using the built-in `SumTask<V>` (numeric `V`).
    ///
    /// Shorthand for [`reduce_by_key_task`](Self::reduce_by_key_task) with the sum monoid.
    pub fn sum_values(self) -> TypedRdd<(K, V)>
    where
        SumTask<V>: BinaryTask<V> + Default,
        K: WireSerde,
        V: WireSerde,
    {
        self.reduce_by_key_task(SumTask::<V>::default())
    }

    /// Maximum value for each key using the built-in `MaxTask<V>` (`V: Ord`).
    pub fn max_values(self) -> TypedRdd<(K, V)>
    where
        MaxTask<V>: BinaryTask<V> + Default,
        K: WireSerde,
        V: WireSerde,
    {
        self.reduce_by_key_task(MaxTask::<V>::default())
    }

    /// Minimum value for each key using the built-in `MinTask<V>` (`V: Ord`).
    pub fn min_values(self) -> TypedRdd<(K, V)>
    where
        MinTask<V>: BinaryTask<V> + Default,
        K: WireSerde,
        V: WireSerde,
    {
        self.reduce_by_key_task(MinTask::<V>::default())
    }

    /// Count the values for each key, producing `(K, u64)`.
    ///
    /// A `combine_by_key` with `C = u64` — value-agnostic, so it works for any `V`.
    pub fn count_values(self, num_partitions: usize) -> TypedRdd<(K, u64)>
    where
        K: WireSerde,
        V: WireSerde,
    {
        self.combine_by_key(|_v| 1u64, |c, _v| c + 1, |a, b| a + b, num_partitions)
    }

    /// Return elements whose key is NOT present in `other`.
    ///
    /// When the binary registered `register_join!(K, V, U)`, both sides shuffle and each
    /// reduce task keeps the rows whose key the other side lacks, on a worker. Otherwise the
    /// keys of `other` are collected to the driver, which filters `self` to exclude them.
    pub fn subtract_by_key<U>(self, other: TypedRdd<(K, U)>) -> TypedRdd<(K, V)>
    where
        U: Data + Clone + WireSerde,
        K: std::hash::Hash + Eq + WireSerde,
        V: WireSerde,
    {
        use std::collections::HashSet;
        if let Some(rows) = self.clone().subtract_by_key_shuffle(other.clone()) {
            return rows;
        }
        let ctx = self.context.clone();
        let id = ctx.new_rdd_id();

        // Materialise the other side's keys via the pipeline dispatch path.
        let excluded: Arc<HashSet<K>> = match other.collect() {
            Ok(rows) => Arc::new(rows.into_iter().map(|(k, _)| k).collect()),
            Err(e) => {
                let parts = self.rdd.number_of_splits();
                return failed_rdd(&ctx, "subtract_by_key: reading the other side", &e, parts);
            }
        };

        let rdd = Arc::new(MapPartitionsRdd::new(id, self.rdd, move |_idx, iter| {
            let excl = excluded.clone();
            Box::new(iter.filter(move |(k, _)| !excl.contains(k)))
                as Box<dyn Iterator<Item = (K, V)>>
        }));
        TypedRdd::new(rdd, ctx)
    }

    /// Reduce values for each key using an associative function.
    ///
    /// Produces a globally correct result by creating a shuffle dependency.
    /// The shuffle stage repartitions data by key; each output partition is independently
    /// reduced. `collect()` triggers the full map → shuffle → reduce pipeline.
    ///
    /// Internal substrate for [`reduce_by_key_task`](Self::reduce_by_key_task) — the
    /// public API takes a registered binary task, not a closure.
    pub fn reduce_by_key<F>(self, f: F) -> TypedRdd<(K, V)>
    where
        F: Fn(V, V) -> V + Clone + Send + Sync + 'static,
        K: WireSerde,
        V: WireSerde,
    {
        self.reduce_by_key_with(f, None)
    }

    /// [`reduce_by_key`](Self::reduce_by_key) whose reduce also runs on workers when
    /// `reduce` names its registered equivalent.
    fn reduce_by_key_with<F>(self, f: F, reduce: Option<ReduceKind>) -> TypedRdd<(K, V)>
    where
        F: Fn(V, V) -> V + Clone + Send + Sync + 'static,
        K: WireSerde,
        V: WireSerde,
    {
        use crate::rdd::shuffled::ShuffledRdd;
        use atomic_data::aggregator::Aggregator;
        use atomic_data::shuffle::fetcher::ShuffleFetcher;

        let f2 = f.clone();
        let _f3 = f.clone();
        let aggregator = Arc::new(Aggregator::<K, V, V>::new(
            Arc::new(|v: V| v),
            Arc::new(move |c: &mut V, v: V| *c = f(c.clone(), v)),
            Arc::new(move |c1: &mut V, c2: V| *c1 = f2(c1.clone(), c2)),
        ));

        let num_output_partitions = self.context.default_parallelism().max(1);
        let partitioner = Partitioner::hash::<K>(num_output_partitions);
        let shuffle_id = self.context.new_shuffle_id();
        let rdd_id = self.context.new_rdd_id();

        let tracker = atomic_data::env::get_map_output_tracker()
            .unwrap_or_else(|| Arc::new(atomic_data::shuffle::MapOutputTracker::default()));
        let fetcher = Arc::new(ShuffleFetcher::new(tracker));

        // In distributed mode, if a staged pipeline precedes the shuffle, carry its
        // source partitions + steps into the ShuffleDependency so the workers run the
        // steps before writing shuffle buckets.
        let staged_info = self.staged_shuffle_input();

        let shuffled = ShuffledRdd::<K, V, V>::new_with_staged(
            rdd_id,
            shuffle_id,
            self.rdd,
            aggregator,
            partitioner,
            fetcher,
            staged_info,
            None,
        );
        let shuffled = match reduce {
            Some(kind) => shuffled.with_reduce(kind),
            None => shuffled,
        };
        TypedRdd::new(Arc::new(shuffled), self.context)
    }

    /// Group values for each key.
    ///
    /// Produces a globally correct result by creating a shuffle dependency.
    /// All values for a key are gathered from across partitions into a single `Vec<V>`
    /// per key after the shuffle stage completes.
    ///
    /// # Example
    /// ```ignore
    /// let grouped = pair_rdd.group_by_key();
    /// ```
    pub fn group_by_key(self) -> TypedRdd<(K, Vec<V>)>
    where
        K: WireSerde,
        V: WireSerde,
    {
        let n = self.context.default_parallelism().max(1);
        self.group_by_key_n(n)
    }

    /// Like `group_by_key` but shuffles into exactly `num_partitions` output partitions.
    /// Used internally by `cogroup_shuffle` to guarantee both sides use the same partitioner.
    pub fn group_by_key_n(self, num_partitions: usize) -> TypedRdd<(K, Vec<V>)>
    where
        K: WireSerde,
        V: WireSerde,
    {
        use crate::rdd::shuffled::ShuffledRdd;
        use atomic_data::aggregator::Aggregator;
        use atomic_data::shuffle::fetcher::ShuffleFetcher;

        let aggregator = Arc::new(Aggregator::<K, V, Vec<V>>::default());
        let partitioner = Partitioner::hash::<K>(num_partitions);
        let shuffle_id = self.context.new_shuffle_id();
        let rdd_id = self.context.new_rdd_id();
        let tracker = atomic_data::env::get_map_output_tracker()
            .unwrap_or_else(|| Arc::new(atomic_data::shuffle::MapOutputTracker::default()));
        let fetcher = Arc::new(ShuffleFetcher::new(tracker));
        let staged_info = self.staged_shuffle_input();
        let shuffled = ShuffledRdd::<K, V, Vec<V>>::new_with_staged(
            rdd_id,
            shuffle_id,
            self.rdd,
            aggregator,
            partitioner,
            fetcher,
            staged_info,
            None,
        )
        .with_reduce(ReduceKind::Group);
        TypedRdd::new(Arc::new(shuffled), self.context)
    }

    pub fn count_by_key(&self) -> Result<std::collections::HashMap<K, u64>, DataError>
    where
        K: WireSerde,
        V: WireSerde,
    {
        use std::collections::HashMap;

        self.reduce_partitions(HashMap::new(), |mut acc: HashMap<K, u64>, part| {
            for (k, _v) in part {
                *acc.entry(k).or_insert(0) += 1;
            }
            acc
        })
    }

    pub fn lookup(&self, key: &K) -> Result<Vec<V>, DataError>
    where
        K: Clone + WireSerde,
        V: WireSerde,
    {
        Ok(self
            .collect()?
            .into_iter()
            .filter(|(k, _)| k == key)
            .map(|(_, v)| v)
            .collect())
    }

    /// Collect a pair RDD into a `HashMap<K, V>`.
    ///
    /// When a key appears multiple times, the last value encountered wins.
    /// Collects every pair into a single map on the driver.
    pub fn collect_as_map(&self) -> Result<std::collections::HashMap<K, V>, DataError>
    where
        K: std::hash::Hash + Eq + WireSerde,
        V: WireSerde,
    {
        let mut map = std::collections::HashMap::new();
        for (k, v) in self.collect()? {
            map.insert(k, v);
        }
        Ok(map)
    }

    /// Reduce values per key with a registered binary task and return the result
    /// as a `HashMap` on the driver — **no shuffle**.
    ///
    /// Each partition combines its own keys first (map-side combine), then the
    /// per-partition maps are merged on the driver. This is the cheap counterpart
    /// to [`reduce_by_key_task`](Self::reduce_by_key_task) when the reduced key set
    /// is small enough to hold on the driver: it avoids the shuffle entirely. For a
    /// distributed result that stays partitioned, use `reduce_by_key_task`.
    ///
    /// `merge` must be associative and commutative — it runs both per-partition and
    /// across partitions.
    ///
    /// # Example
    /// ```ignore
    /// #[task] fn add(a: i32, b: i32) -> i32 { a + b }
    /// let totals: HashMap<String, i32> = pairs.reduce_by_key_local(Add)?;
    /// ```
    pub fn reduce_by_key_local<B>(
        &self,
        merge: B,
    ) -> Result<std::collections::HashMap<K, V>, DataError>
    where
        B: BinaryTask<V>,
        K: std::hash::Hash + Eq + WireSerde,
        V: WireSerde,
    {
        use std::collections::HashMap;

        // Map-side combine: each partition reduces its own keys independently, then
        // the per-partition maps are merged into the accumulator one at a time.
        self.reduce_partitions(HashMap::<K, V>::new(), move |mut result, part| {
            let mut acc: HashMap<K, V> = HashMap::new();
            for (k, v) in part {
                let merged = match acc.remove(&k) {
                    Some(existing) => merge.call(existing, v),
                    None => v,
                };
                acc.insert(k, merged);
            }
            for (k, v) in acc {
                let merged = match result.remove(&k) {
                    Some(existing) => merge.call(existing, v),
                    None => v,
                };
                result.insert(k, merged);
            }
            result
        })
    }
}
