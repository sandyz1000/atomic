use super::*;

impl<K, V> TypedRdd<(K, V)>
where
    K: Data + Ord + Clone,
    V: Data + Clone,
{
    /// Sort pair RDD elements by key (ascending or descending).
    ///
    /// Uses sampling + range-partition shuffle + per-partition sort:
    /// 1. Sample ~20 keys per partition to estimate the key distribution. A distributed RDD
    ///    that a `_task` pipeline or an earlier shuffle feeds is sampled on the workers; only
    ///    the sampled keys reach the driver.
    /// 2. Build a `RangePartitioner` from the sampled boundaries.
    /// 3. Shuffle via `combine_by_key_partitioned` into range-ordered buckets
    ///    (each partition holds all pairs for one key range).
    /// 4. Sort within each partition — O(partition_size) memory per worker.
    ///
    /// Result: globally sorted pair RDD where partition 0 has the smallest keys and
    /// partition N has the largest. No full-dataset collect on the driver. When the binary
    /// registered the pair with `register_sort_shuffle_map!`, the reduce runs on workers
    /// too, so a following stage starts from the sorted rows on the same worker.
    pub fn sort_by_key(self, ascending: bool) -> Self
    where
        K: WireSerde + Clone + std::hash::Hash + Eq,
        V: WireSerde + Clone,
    {
        let (rows, stage) = self.sort_shuffle(ascending);
        match stage {
            Some(stage) => rows.reduced_on_workers(stage),
            None => rows,
        }
    }

    /// The sorted rows and, when workers can read the sort shuffle back, the stage doing so
    /// (with `values_only` unset; a caller that drops the keys sets it).
    pub(crate) fn sort_shuffle(
        self,
        ascending: bool,
    ) -> (TypedRdd<(K, V)>, Option<ShuffleReduceStage>)
    where
        K: WireSerde + Clone + std::hash::Hash + Eq,
        V: WireSerde + Clone,
    {
        use atomic_data::aggregator::Aggregator;

        let num_partitions = self.rdd.number_of_splits();
        let ctx = self.context.clone();
        let on_workers = self.samples_on_workers();

        let sample_keys = match self.sample_keys(on_workers) {
            Ok(keys) => keys,
            Err(e) => {
                return (
                    failed_rdd(&ctx, "sort_by_key: sampling keys", &e, num_partitions),
                    None,
                );
            }
        };

        if !on_workers && (sample_keys.is_empty() || num_partitions <= 1) {
            let mut data = match self.collect() {
                Ok(rows) => rows,
                Err(e) => {
                    return (
                        failed_rdd(&ctx, "sort_by_key: collecting rows", &e, num_partitions),
                        None,
                    );
                }
            };
            if ascending {
                data.sort_by(|(a, _), (b, _)| a.cmp(b));
            } else {
                data.sort_by(|(a, _), (b, _)| b.cmp(a));
            }
            return (ctx.parallelize_typed(data, num_partitions), None);
        }

        let mut sorted_sample = sample_keys;
        if ascending {
            sorted_sample.sort();
        } else {
            sorted_sample.sort_by(|a, b| b.cmp(a));
        }
        let step = (sorted_sample.len() / num_partitions.max(1)).max(1);
        let bounds: Vec<K> = (1..num_partitions)
            .filter_map(|i| sorted_sample.get(i * step).cloned())
            .collect();

        let partitioner = match Partitioner::try_range(bounds, ascending) {
            Ok(partitioner) => partitioner,
            Err(e) => {
                return (
                    failed_rdd(&ctx, "sort_by_key: range bounds", &e, num_partitions),
                    None,
                );
            }
        };

        // Sort-shuffle: the comparator makes the shuffle write sorted runs and the reduce
        // k-way sort-merge them, so each range partition is already key-ordered — no
        // post-shuffle re-sort needed, just flatten the grouped values back to pairs.
        let cmp: atomic_data::dependency::KeyComparator<K> = if ascending {
            Arc::new(|a: &K, b: &K| a.cmp(b))
        } else {
            Arc::new(|a: &K, b: &K| b.cmp(a))
        };
        let (shuffled, context) = self.shuffle_by(
            Arc::new(Aggregator::<K, V, Vec<V>>::default()),
            partitioner,
            Some(cmp),
        );
        let stage = shuffled.worker_stage(
            SORT_SUFFIX,
            ReduceKind::Sort {
                ascending,
                values_only: false,
            },
        );
        let rows = TypedRdd::new(Arc::new(shuffled), context).map_partitions(move |iter| {
            Box::new(iter.flat_map(|(k, vs): (K, Vec<V>)| {
                vs.into_iter()
                    .map(move |v| (k.clone(), v))
                    .collect::<Vec<_>>()
            })) as Box<dyn Iterator<Item = (K, V)>>
        });
        (rows, stage)
    }

    /// Whether the keys of this RDD can be sampled on workers: it is distributed, a `_task`
    /// pipeline or an earlier shuffle feeds it, and the binary registered the sampling step
    /// with `register_sort_shuffle_map!`.
    fn samples_on_workers(&self) -> bool
    where
        K: WireSerde + std::hash::Hash + Eq,
        V: WireSerde,
    {
        self.sample_step().is_some() && self.staged_shuffle_input().is_some()
    }

    /// The pipeline step that samples keys on a worker, when the pair is registered.
    fn sample_step(&self) -> Option<Step>
    where
        K: 'static,
        V: 'static,
    {
        let key = crate::registry::SHUFFLE_KEY_REGISTRY.get(&std::any::TypeId::of::<(K, V)>())?;
        let name = format!("{key}{SAMPLE_SUFFIX}");
        TASK_REGISTRY.contains_key(name.as_str()).then(|| Step {
            task_name: name,
            kind: StepKind::Task(TaskAction::MapPartitions),
            runtime: TaskRuntime::Native,
            payload: Vec::new(),
        })
    }

    /// Up to 20 keys from every partition. Workers pick them when `on_workers`; otherwise the
    /// driver reads the head of each partition itself.
    fn sample_keys(&self, on_workers: bool) -> Result<Vec<K>, DataError>
    where
        K: WireSerde,
        V: WireSerde,
    {
        if let Some(step) = self.sample_step().filter(|_| on_workers) {
            let (source, mut steps) = self.resolve_pipeline()?;
            steps.push(step);
            let raw = self
                .context
                .dispatch_pipeline(self.rdd.clone(), source, steps)
                .map_err(|e| DataError::DowncastFailure(e.to_string()))?;
            atomic_data::shuffle::traffic::record_sampled(raw.iter().map(Vec::len).sum());
            let mut keys = Vec::new();
            for bytes in raw {
                keys.extend(
                    Vec::<K>::decode_wire(&bytes)
                        .map_err(|e| DataError::DowncastFailure(e.to_string()))?,
                );
            }
            return Ok(keys);
        }
        let sample_rdd = TypedRdd::<(K, V)>::new(self.rdd.clone(), self.context.clone());
        sample_rdd
            .map_partitions_with_index(move |_idx, iter| {
                Box::new(iter.take(20).map(|(k, _)| k)) as Box<dyn Iterator<Item = K>>
            })
            .collect()
    }

    /// Sort pair RDD elements by key using range-based partitioning.
    ///
    /// Samples the input RDD to estimate the key distribution, derives
    /// `num_partitions - 1` split-point bounds via a `RangePartitioner`, collects
    /// and sorts all data, then distributes it so partition `i` contains only keys
    /// in the i-th range.  The result is globally sorted across partitions.
    ///
    /// Returns a `TypedRdd<(K,V)>` with `num_partitions` partitions where each
    /// partition covers a contiguous, non-overlapping key range.
    pub fn sort_by_key_range(self, num_partitions: usize, ascending: bool) -> Self
    where
        K: WireSerde,
        V: WireSerde,
    {
        use atomic_data::partitioner::Partitioner;
        let ctx = self.context.clone();

        let mut data = match self.collect() {
            Ok(rows) => rows,
            Err(e) => {
                return failed_rdd(
                    &ctx,
                    "sort_by_key_range: collecting rows",
                    &e,
                    num_partitions,
                );
            }
        };
        if ascending {
            data.sort_by(|(a, _), (b, _)| a.cmp(b));
        } else {
            data.sort_by(|(a, _), (b, _)| b.cmp(a));
        }

        if num_partitions == 0 {
            let e = DataError::Other("sort_by_key_range needs at least one partition".into());
            return failed_rdd(&ctx, "sort_by_key_range", &e, num_partitions);
        }
        let step = (data.len() / num_partitions).max(1);
        let bounds: Vec<K> = (1..num_partitions)
            .filter_map(|i| data.get(i * step).map(|(k, _)| k.clone()))
            .collect();

        let partitioner = match Partitioner::try_range(bounds, ascending) {
            Ok(partitioner) => partitioner,
            Err(e) => {
                return failed_rdd(&ctx, "sort_by_key_range: range bounds", &e, num_partitions);
            }
        };
        let mut partitions: Vec<Vec<(K, V)>> = vec![vec![]; num_partitions];
        for item in data {
            let slot = partitioner
                .try_get_partition(&item.0 as &dyn std::any::Any)
                .and_then(|p| {
                    partitions
                        .get_mut(p)
                        .ok_or_else(|| DataError::Other(format!("partition {p} is out of range")))
                });
            match slot {
                Ok(slot) => slot.push(item),
                Err(e) => {
                    return failed_rdd(&ctx, "sort_by_key_range: bucketing", &e, num_partitions);
                }
            }
        }

        // Flatten in partition order → globally sorted vec → re-parallelize.
        let sorted: Vec<(K, V)> = partitions.into_iter().flatten().collect();
        ctx.parallelize_typed(sorted, num_partitions)
    }

    /// Repartition by a registered [`NamedPartitioner`] **and** sort by key within
    /// each resulting partition — in a single shuffle.
    ///
    /// Unlike [`sort_by_key`](Self::sort_by_key) (global order via a range partitioner),
    /// this uses *your* partitioner to place keys and only orders within each bucket.
    /// It is the "secondary sort" primitive: partition by the primary part of a
    /// composite key, then iterate each partition in key order. Doing it as one
    /// shuffle is cheaper than `partition_by_named(...).sort_by_key(...)` (two shuffles)
    /// and, unlike a per-partition re-sort, the ordering is produced by the shuffle's
    /// sort-merge itself.
    ///
    /// The partitioner ships to workers by name (register it with
    /// `atomic_compute::register_partitioner!(P)`); for the distributed sorted result,
    /// register the value wire type with `register_sort_shuffle_map!(K, V)`, which also lets
    /// workers run the reduce.
    ///
    /// # Example
    /// ```ignore
    /// // Partition by `key % 4`, key-sorted within each partition.
    /// let secondary = pairs.repartition_and_sort(ModPartitioner { n: 4 }, true);
    /// ```
    pub fn repartition_and_sort<P>(self, partitioner: P, ascending: bool) -> TypedRdd<(K, V)>
    where
        P: atomic_data::partitioner::NamedPartitioner,
        K: WireSerde + std::hash::Hash + Eq,
        V: WireSerde,
    {
        use atomic_data::aggregator::Aggregator;

        let p = Partitioner::from_named::<P>(partitioner.num_partitions());

        // Sort-shuffle: the comparator makes each partition's bucket key-ordered via
        // the reduce-side k-way merge — no post-shuffle re-sort. Grouped values are
        // then flattened back to pairs in key order.
        let cmp: atomic_data::dependency::KeyComparator<K> = if ascending {
            Arc::new(|a: &K, b: &K| a.cmp(b))
        } else {
            Arc::new(|a: &K, b: &K| b.cmp(a))
        };
        let (shuffled, context) = self.shuffle_by(
            Arc::new(Aggregator::<K, V, Vec<V>>::default()),
            p,
            Some(cmp),
        );
        let stage = shuffled.worker_stage(
            SORT_SUFFIX,
            ReduceKind::Sort {
                ascending,
                values_only: false,
            },
        );
        let rows = TypedRdd::new(Arc::new(shuffled), context).map_partitions(move |iter| {
            let flattened_vals = iter.flat_map(|(k, vs): (K, Vec<V>)| {
                vs.into_iter()
                    .map(move |v| (k.clone(), v))
                    .collect::<Vec<_>>()
            });
            Box::new(flattened_vals) as Box<dyn Iterator<Item = (K, V)>>
        });
        match stage {
            Some(stage) => rows.reduced_on_workers(stage),
            None => rows,
        }
    }
}

impl<T> TypedRdd<T>
where
    T: Data + Clone + WireSerde,
{
    /// Distributed sort of a non-pair RDD by a **registered** key-value task.
    ///
    /// The closure-based [`sort_by`](TypedRdd::sort_by) must collect to the driver
    /// because a `Fn(&T) -> K` cannot be shipped. `sort_by_task` instead takes a
    /// `#[task]`-registered function that pairs each element with its sort key
    /// (`T -> (K, T)`); that op ships by id, so the sort runs as a range-partitioned
    /// shuffle with no full-dataset driver collect — the same path as
    /// [`sort_by_key`](TypedRdd::sort_by_key).
    ///
    /// Register the `(K, T)` shuffle with `register_sort_shuffle_map!(K, T)` for a
    /// globally-ordered distributed result; with it the reduce also runs on workers, which
    /// drop the keys themselves.
    ///
    /// ```ignore
    /// #[task] fn by_len(s: String) -> (usize, String) { (s.len(), s) }
    /// atomic_compute::register_sort_shuffle_map!(usize, String);
    /// let sorted = rdd.sort_by_task(ByLen, true).collect()?;
    /// ```
    pub fn sort_by_task<F, K>(self, key_value_task: F, ascending: bool) -> TypedRdd<T>
    where
        F: UnaryTask<T, (K, T)>,
        K: Data + Ord + Eq + std::hash::Hash + Clone + WireSerde,
    {
        let (rows, stage) = self.map_task(key_value_task).sort_shuffle(ascending);
        let values = rows.values();
        match stage {
            Some(mut stage) => {
                stage.kind = ReduceKind::Sort {
                    ascending,
                    values_only: true,
                };
                values.reduced_on_workers(stage)
            }
            None => values,
        }
    }
}
