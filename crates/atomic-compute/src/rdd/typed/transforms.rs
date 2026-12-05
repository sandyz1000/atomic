use rand::RngExt;

use super::*;

impl<T: Data> TypedRdd<T> {
    /// Build a pair RDD keyed by a closure applied to each element. Produces
    /// `(f(x), x)`. For distributed workloads use [`key_by_task`](Self::key_by_task)
    /// which dispatches via a registered `#[task]`.
    pub fn key_by<K, F>(self, f: F) -> TypedRdd<(K, T)>
    where
        K: Data + Clone,
        T: Clone,
        F: Fn(&T) -> K + Clone + Send + Sync + 'static,
    {
        self.map_rdd(move |id, rdd| MapperRdd::new(id, rdd, move |x| (f(&x), x.clone())))
    }

    /// Build a pair RDD keyed by a registered unary task applied to each element — the
    /// content-addressed form of `key_by`. Produces `(task(x), x)`.
    pub fn key_by_task<K, B>(self, task: B) -> TypedRdd<(K, T)>
    where
        K: Data + Clone,
        T: Clone,
        B: UnaryTask<T, K>,
    {
        self.map_rdd(move |id, rdd| MapperRdd::new(id, rdd, move |x| (task.call(x.clone()), x)))
    }

    /// Union with another RDD - combine elements from both.
    ///
    /// # Example
    /// ```ignore
    /// let rdd1 = ctx.parallelize_typed(vec![1, 2, 3]);
    /// let rdd2 = ctx.parallelize_typed(vec![4, 5, 6]);
    /// let combined = rdd1.union(rdd2);
    /// ```
    pub fn union(self, other: TypedRdd<T>) -> TypedRdd<T>
    where
        T: Clone,
    {
        let id = self.context.new_rdd_id();
        let num_partitions = self.rdd.number_of_splits() + other.rdd.number_of_splits();
        let rdds = vec![self.rdd, other.rdd];
        match UnionRdd::new(id, &rdds) {
            Ok(union_rdd) => TypedRdd::new(Arc::new(union_rdd), self.context),
            Err(e) => failed_rdd(
                &self.context,
                "union",
                &DataError::Other(e.to_string()),
                num_partitions,
            ),
        }
    }

    /// Cartesian product with another RDD - all pairs (a, b).
    ///
    /// # Example
    /// ```ignore
    /// let rdd1 = ctx.parallelize_typed(vec![1, 2]);
    /// let rdd2 = ctx.parallelize_typed(vec!['a', 'b']);
    /// let pairs = rdd1.cartesian(rdd2); // [(1,'a'), (1,'b'), (2,'a'), (2,'b')]
    /// ```
    pub fn cartesian<U: Data + Clone>(self, other: TypedRdd<U>) -> TypedRdd<(T, U)>
    where
        T: Clone,
    {
        let id = self.context.new_rdd_id();
        let cart_rdd = CartesianRdd::new(id, self.rdd, other.rdd);
        TypedRdd::new(Arc::new(cart_rdd), self.context)
    }

    /// Zip this RDD with another element-wise.
    ///
    /// Both RDDs must have the same number of partitions and elements.
    ///
    /// # Example
    /// ```ignore
    /// let rdd1 = ctx.parallelize_typed(vec![1, 2, 3]);
    /// let rdd2 = ctx.parallelize_typed(vec!['a', 'b', 'c']);
    /// let zipped = rdd1.zip(rdd2); // [(1,'a'), (2,'b'), (3,'c')]
    /// ```
    pub fn zip<U: Data + Clone>(self, other: TypedRdd<U>) -> TypedRdd<(T, U)>
    where
        T: Clone,
    {
        let id = self.context.new_rdd_id();
        let zipped_rdd = ZippedPartitionsRdd::new(id, self.rdd, other.rdd);
        TypedRdd::new(Arc::new(zipped_rdd), self.context)
    }

    /// Return the globally-distinct elements.
    ///
    /// Implemented as `map(x => (x, ())).reduce_by_key(keep).map(key)`: each
    /// element is keyed by itself and shuffled, so every equal element lands in the same
    /// reduce partition and collapses to one — duplicates across *different* input
    /// partitions are removed, not just within a partition. Like any shuffle op, the
    /// element wire type must be registered once in the binary: `register_shuffle_map!(T, ())`.
    /// That registration also lets workers pair each element with `()` and read the shuffle
    /// back, so a `_task` pipeline or an earlier shuffle feeds `distinct` and a later stage
    /// reads it without the rows passing through the driver.
    pub fn distinct(self) -> TypedRdd<T>
    where
        T: Eq + std::hash::Hash + Clone + WireSerde,
    {
        use atomic_data::aggregator::Aggregator;

        let num_partitions = self.rdd.number_of_splits().max(1);
        let (shuffled, context) = self.keyed_unit().shuffle_by(
            Arc::new(Aggregator::<T, (), ()>::new(
                Arc::new(|_v: ()| ()),
                Arc::new(|_c: &mut (), _v: ()| ()),
                Arc::new(|_c1: &mut (), _c2: ()| ()),
            )),
            Partitioner::hash::<T>(num_partitions),
            None,
        );
        let stage = shuffled.worker_stage(KEYS_SUFFIX, ReduceKind::Keys);
        let keys = TypedRdd::new(Arc::new(shuffled), context).keys();
        match stage {
            Some(stage) => keys.reduced_on_workers(stage),
            None => keys,
        }
    }

    /// Every element paired with `()`. Workers do the pairing when the binary registered the
    /// `(T, ())` shuffle and a `_task` pipeline or an earlier shuffle feeds this RDD; the
    /// driver otherwise.
    fn keyed_unit(self) -> TypedRdd<(T, ())>
    where
        T: Eq + std::hash::Hash + Clone + WireSerde,
    {
        if let Some(step) = self.set_step(KEY_UNIT_SUFFIX) {
            return self.stage(step);
        }
        self.map_partitions_to_pair(|_idx, iter| {
            Box::new(iter.map(|x| (x, ()))) as Box<dyn Iterator<Item = (T, ())>>
        })
    }

    /// The whole-partition step registered for `(T, ())` under `suffix`, when this RDD is
    /// distributed and a worker-side pipeline can carry it.
    fn set_step(&self, suffix: &str) -> Option<Step>
    where
        T: Eq + std::hash::Hash + Clone + WireSerde,
    {
        if !self.context.is_distributed() {
            return None;
        }
        Self::registered_set_step(suffix)
    }

    /// The whole-partition step the binary registered for `(T, ())` under `suffix`.
    pub(super) fn registered_set_step(suffix: &str) -> Option<Step>
    where
        T: Eq + std::hash::Hash + Clone + WireSerde,
    {
        let key = crate::registry::SHUFFLE_KEY_REGISTRY.get(&std::any::TypeId::of::<(T, ())>())?;
        let name = format!("{key}{suffix}");
        TASK_REGISTRY.contains_key(name.as_str()).then(|| Step {
            task_name: name,
            kind: StepKind::Task(TaskAction::MapPartitions),
            runtime: TaskRuntime::Native,
            payload: Vec::new(),
        })
    }

    /// `rows` of this RDD whose element a cogroup with `other` keeps or drops, computed on
    /// workers: `kind` is [`JoinKind::SubtractKeys`] or [`JoinKind::IntersectKeys`].
    /// `None` when the binary has not registered `register_shuffle_map!(T, ())`, which
    /// registers the keying step and the join reduce this needs.
    fn set_operation(self, other: TypedRdd<T>, kind: JoinKind) -> Option<TypedRdd<T>>
    where
        T: Eq + std::hash::Hash + Clone + WireSerde,
    {
        crate::registry::join_handler_registered(std::any::TypeId::of::<(T, (), ())>())?;
        let n = self.rdd.number_of_splits().max(1);
        let (grouped, join) = self.keyed_unit().cogroup_sides(other.keyed_unit(), n);
        let keep_matching = kind == JoinKind::IntersectKeys;
        Some(
            grouped
                .map_partitions(move |iter| {
                    Box::new(
                        iter.filter(move |(_, _, ws)| ws.is_empty() == !keep_matching)
                            .flat_map(|(k, vs, _)| vs.into_iter().map(move |_| k.clone())),
                    ) as Box<dyn Iterator<Item = T>>
                })
                .joined_on_workers(join, kind),
        )
    }

    /// Return a new RDD containing elements only in this RDD but not in `other`.
    /// Materialise the other side of a binary set operation into a hash set.
    fn materialize_other_set(
        &self,
        other: &TypedRdd<T>,
    ) -> Result<Arc<std::collections::HashSet<T>>, DataError>
    where
        T: Eq + std::hash::Hash + Clone + WireSerde,
    {
        let items: Vec<T> = other.collect()?;
        Ok(Arc::new(items.into_iter().collect()))
    }

    pub fn subtract(self, other: TypedRdd<T>) -> Result<TypedRdd<T>, DataError>
    where
        T: Eq + std::hash::Hash + Clone + WireSerde,
    {
        if let Some(rows) = self
            .clone()
            .set_operation(other.clone(), JoinKind::SubtractKeys)
        {
            return Ok(rows);
        }
        let other_set = self.materialize_other_set(&other)?;
        let filter_fn =
            move |_idx: usize, iter: Box<dyn Iterator<Item = T>>| -> Box<dyn Iterator<Item = T>> {
                let set = Arc::clone(&other_set);
                Box::new(
                    iter.filter(move |x| !set.contains(x))
                        .collect::<Vec<_>>()
                        .into_iter(),
                )
            };
        let id = self.context.new_rdd_id();
        Ok(TypedRdd::new(
            Arc::new(MapPartitionsRdd::new(id, self.rdd, filter_fn)),
            self.context,
        ))
    }

    pub fn intersection(self, other: TypedRdd<T>) -> Result<TypedRdd<T>, DataError>
    where
        T: Eq + std::hash::Hash + Clone + WireSerde,
    {
        if let Some(rows) = self
            .clone()
            .set_operation(other.clone(), JoinKind::IntersectKeys)
        {
            return Ok(rows);
        }
        let other_set = self.materialize_other_set(&other)?;
        let filter_fn =
            move |_idx: usize, iter: Box<dyn Iterator<Item = T>>| -> Box<dyn Iterator<Item = T>> {
                let set = Arc::clone(&other_set);
                Box::new(
                    iter.filter(move |x| set.contains(x))
                        .collect::<Vec<_>>()
                        .into_iter(),
                )
            };
        let id = self.context.new_rdd_id();
        Ok(TypedRdd::new(
            Arc::new(MapPartitionsRdd::new(id, self.rdd, filter_fn)),
            self.context,
        ))
    }
}

impl<T: Data + Clone> TypedRdd<T> {
    /// Reduce the number of partitions by coalescing.
    ///
    /// This is a narrow transformation if reducing partitions.
    ///
    /// # Example
    /// ```ignore
    /// let coalesced = rdd.coalesce(2, false);
    /// ```
    /// `shuffle=true` reassigns whole partitions only (no element-level redistribution).
    /// For element-level redistribution use [`repartition_shuffle`].
    pub fn coalesce(self, num_partitions: usize, _shuffle: bool) -> TypedRdd<T>
    where
        T: Clone,
    {
        // Both shuffle=true and shuffle=false use CoalescedRdd (whole-partition reassignment).
        // Use repartition_shuffle for element-level redistribution.
        self.map_rdd(|id, rdd| CoalescedRdd::new(id, rdd, num_partitions))
    }

    pub fn repartition(self, num_partitions: usize) -> TypedRdd<T> {
        self.coalesce(num_partitions, true)
    }

    /// Repartition by shuffling individual elements across `num_partitions` partitions,
    /// eliminating data skew. Unlike `repartition`, elements are redistributed evenly rather
    /// than whole partitions being reassigned.
    ///
    /// Requires T to be wire-serializable (needed for the shuffle wire format).
    /// The call site must also have `register_shuffle_map!(usize, T)` in scope so the shuffle
    /// type registry is populated.
    pub fn repartition_shuffle(self, num_partitions: usize) -> TypedRdd<T>
    where
        T: Data + Clone + WireSerde,
    {
        use atomic_data::partitioner::CustomPartitioner;

        // Identity partitioner: bucket i → partition i (bypasses hash skew on small integers).
        struct BucketPartitioner(usize);
        impl CustomPartitioner for BucketPartitioner {
            fn num_partitions(&self) -> usize {
                self.0
            }
            fn try_partition_for_key(
                &self,
                key: &dyn std::any::Any,
            ) -> Result<usize, atomic_data::error::DataError> {
                let bucket = key.downcast_ref::<usize>().ok_or_else(|| {
                    atomic_data::error::DataError::DowncastFailure(
                        "bucket partitioner expects a usize key".into(),
                    )
                })?;
                Ok(bucket % self.0.max(1))
            }
        }

        let np = num_partitions;
        let partitioner = Partitioner::from_custom(BucketPartitioner(np));

        self.map_partitions_to_pair(move |idx, iter| {
            Box::new(iter.enumerate().map(move |(i, elem)| {
                let bucket = (idx * np + i) % np;
                (bucket, elem)
            })) as Box<dyn Iterator<Item = (usize, T)>>
        })
        .combine_by_key_partitioned(
            |v| vec![v],
            |mut buf, v| {
                buf.push(v);
                buf
            },
            |mut a, mut b| {
                a.append(&mut b);
                a
            },
            partitioner,
            None,
        )
        .map_partitions(|iter| {
            Box::new(iter.flat_map(|(_, vs)| vs.into_iter())) as Box<dyn Iterator<Item = T>>
        })
    }

    /// Apply a function to each partition.
    ///
    /// # Example
    /// ```ignore
    /// let processed = rdd.map_partitions(|iter| {
    ///     Box::new(iter.map(|x| x * 2))
    /// });
    /// ```
    pub fn map_partitions<U, F>(self, f: F) -> TypedRdd<U>
    where
        U: Data + Clone,
        F: Fn(Box<dyn Iterator<Item = T>>) -> Box<dyn Iterator<Item = U>>
            + Send
            + Sync
            + Clone
            + 'static,
    {
        let ignore_idx = move |_index: usize, items: Box<dyn Iterator<Item = T>>| f(items);
        self.map_rdd(|id, rdd| MapPartitionsRdd::new(id, rdd, ignore_idx))
    }

    /// Apply a function to each partition with partition index.
    ///
    /// # Example
    /// ```ignore
    /// let indexed = rdd.map_partitions_with_index(|idx, iter| {
    ///     Box::new(iter.map(move |x| (idx, x)))
    /// });
    /// ```
    pub fn map_partitions_with_index<U, F>(self, f: F) -> TypedRdd<U>
    where
        U: Data + Clone,
        F: Fn(usize, Box<dyn Iterator<Item = T>>) -> Box<dyn Iterator<Item = U>>
            + Send
            + Sync
            + Clone
            + 'static,
    {
        self.map_rdd(|id, rdd| MapPartitionsRdd::new(id, rdd, f))
    }

    /// Apply a function to each partition, producing `(K, V)` pair items.
    ///
    /// Unlike `map_partitions`, the result correctly participates in `reduce_by_key`, `join`,
    /// and `cogroup` operations because the pair-aware `cogroup_iterator_any` protocol is
    /// implemented.
    pub fn map_partitions_to_pair<K, V, F>(self, f: F) -> TypedRdd<(K, V)>
    where
        K: Data + Clone,
        V: Data + Clone,
        F: Fn(usize, Box<dyn Iterator<Item = T>>) -> Box<dyn Iterator<Item = (K, V)>>
            + Send
            + Sync
            + Clone
            + 'static,
    {
        self.map_rdd(|id, rdd| MapPartitionsPairRdd::new(id, rdd, f))
    }

    /// Apply a partial function to each element, keeping only the elements it maps to `Some`.
    /// A fused filter + map. The closure runs on the
    /// driver; for worker-side dispatch use `flat_map_task` with a `#[task]` returning `Vec<U>`.
    pub fn collect_with<U, F>(self, f: F) -> TypedRdd<U>
    where
        U: Data + Clone,
        F: Fn(T) -> Option<U> + Send + Sync + Clone + 'static,
    {
        self.map_partitions(move |iter| {
            Box::new(iter.filter_map(f.clone())) as Box<dyn Iterator<Item = U>>
        })
    }

    /// Collect each partition into a `Vec<T>`, yielding one `Vec` per partition.
    pub fn glom(self) -> TypedRdd<Vec<T>>
    where
        T: Clone,
    {
        let func = |_index: usize, iter: Box<dyn Iterator<Item = T>>| {
            Box::new(std::iter::once(iter.collect::<Vec<_>>())) as Box<dyn Iterator<Item = Vec<T>>>
        };
        self.map_rdd(|id, rdd| MapPartitionsRdd::new(id, rdd, func))
    }

    /// Zip the elements with their index in the RDD, producing `(element, index)`.
    ///
    /// Indices are assigned in partition order: partition `p` starts at the sum of the
    /// sizes of all lower-numbered partitions. This runs a job to count each partition
    /// first, so it is eager in that one pass; the returned RDD is otherwise lazy.
    pub fn zip_with_index(self) -> Result<TypedRdd<(T, u64)>, DataError>
    where
        T: Clone,
    {
        // One count per partition, in partition order (collect preserves that order).
        let counts: Vec<u64> = self
            .clone()
            .map_partitions(|iter| {
                Box::new(std::iter::once(iter.count() as u64)) as Box<dyn Iterator<Item = u64>>
            })
            .collect()?;
        // Exclusive prefix sum → the starting index of each partition.
        let mut offsets = Vec::with_capacity(counts.len());
        let mut acc = 0u64;
        for c in counts {
            offsets.push(acc);
            acc += c;
        }
        let offsets = Arc::new(offsets);
        Ok(self.map_partitions_with_index(move |idx, iter| {
            let base = offsets.get(idx).copied().unwrap_or(0);
            Box::new(iter.enumerate().map(move |(i, x)| (x, base + i as u64)))
        }))
    }

    /// Zip the elements with a unique (but not contiguous) id, producing `(element, id)`.
    ///
    /// Element `i` of partition `p` gets id `p + i * numPartitions`. Unlike
    /// [`zip_with_index`](Self::zip_with_index) this needs no count pass, so it is fully lazy,
    /// at the cost of gaps in the id sequence.
    pub fn zip_with_unique_id(self) -> TypedRdd<(T, u64)>
    where
        T: Clone,
    {
        let n = self.rdd.number_of_splits().max(1) as u64;
        self.map_partitions_with_index(move |idx, iter| {
            let p = idx as u64;
            Box::new(iter.enumerate().map(move |(i, x)| (x, p + (i as u64) * n)))
        })
    }

    /// Split the RDD into several RDDs by `weights`, assigning each element to exactly one
    /// output. Weights are normalised to sum to 1; `seed` makes the split reproducible and
    /// guarantees the parts are disjoint (each element draws one value, placed by cumulative
    /// weight band).
    pub fn random_split(self, weights: &[f64], seed: u64) -> Vec<TypedRdd<T>>
    where
        T: Clone,
    {
        let total: f64 = weights.iter().copied().filter(|w| *w > 0.0).sum();
        if total <= 0.0 {
            return Vec::new();
        }
        // Cumulative acceptance bands over [0, 1).
        let mut bounds = Vec::with_capacity(weights.len() + 1);
        let mut acc = 0.0f64;
        bounds.push(0.0f64);
        for w in weights {
            acc += w.max(0.0) / total;
            bounds.push(acc);
        }
        (0..weights.len())
            .map(|k| {
                let lb = bounds[k];
                let ub = if k + 1 == weights.len() {
                    1.0
                } else {
                    bounds[k + 1]
                };
                self.clone().map_partitions_with_index(move |idx, iter| {
                    // Per-partition deterministic stream; identical across every band, so a
                    // given element lands in exactly one band → disjoint parts.
                    let mut rng = atomic_utils::random::rng_from_seed(seed ^ (idx as u64));
                    Box::new(iter.filter(move |_| {
                        let x = rng.random::<f64>();
                        x >= lb && x < ub
                    }))
                })
            })
            .collect()
    }

    /// Pipe each partition through an external shell command, one element per input line
    /// (`Display`), collecting the command's stdout lines as the output elements.
    ///
    /// The command runs once per partition via `sh -c`. A partition whose command fails to
    /// spawn or exits non-zero yields no output for that partition.
    ///
    /// Subprocess-hygiene exception: spawning a per-partition process *is* the defining
    /// behavior of `pipe` (it exists to shell out to an arbitrary user command), so there is
    /// no Rust-crate substitute. This is not a general dispatch-path spawn.
    pub fn pipe(self, command: &str) -> TypedRdd<String>
    where
        T: std::fmt::Display + Clone,
    {
        let command = command.to_string();
        self.map_partitions(move |iter| {
            let lines = run_pipe(&command, iter);
            Box::new(lines.into_iter()) as Box<dyn Iterator<Item = String>>
        })
    }
}

/// Run one partition's elements through `sh -c command`, feeding each element as a stdin
/// line and returning the command's stdout split into lines. Errors collapse to no output.
fn run_pipe<T: std::fmt::Display>(command: &str, iter: Box<dyn Iterator<Item = T>>) -> Vec<String> {
    use std::io::Write;
    use std::process::{Command, Stdio};

    let mut child = match Command::new("sh")
        .arg("-c")
        .arg(command)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
    {
        Ok(c) => c,
        Err(_) => return Vec::new(),
    };
    if let Some(mut stdin) = child.stdin.take() {
        for item in iter {
            if writeln!(stdin, "{item}").is_err() {
                break;
            }
        }
        // Drop stdin to signal EOF before waiting on output.
    }
    match child.wait_with_output() {
        Ok(out) if out.status.success() => String::from_utf8_lossy(&out.stdout)
            .lines()
            .map(str::to_string)
            .collect(),
        _ => Vec::new(),
    }
}

impl<T: Data> TypedRdd<T> {
    /// Write each partition as a text file.
    ///
    /// URI schemes:
    /// - `s3://bucket/prefix` — uploads `part-N` objects to that prefix.
    /// - Local path — creates the directory and writes `part-N` files inside it.
    ///
    /// Each element is converted to a string via `Display` and written as one line.
    pub fn save_as_text_file(&self, uri: &str) -> Result<(), DataError>
    where
        T: std::fmt::Display + Clone + WireSerde,
    {
        if uri.starts_with("s3://") {
            return self.write_s3(uri);
        }

        let path = std::path::Path::new(uri.strip_prefix("file://").unwrap_or(uri));
        std::fs::create_dir_all(path).map_err(|e| {
            DataError::Other(format!(
                "save_as_text_file: cannot create dir {}: {e}",
                path.display()
            ))
        })?;
        for (idx, partition) in self.collect_partitions()?.into_iter().enumerate() {
            use std::io::Write;
            let file_path = path.join(format!("part-{idx}"));
            let mut f = std::fs::File::create(&file_path).map_err(|e| {
                DataError::Other(format!("save_as_text_file: {}: {e}", file_path.display()))
            })?;
            for item in partition {
                writeln!(f, "{item}")?;
            }
        }
        Ok(())
    }

    fn write_s3(&self, uri: &str) -> Result<(), DataError>
    where
        T: std::fmt::Display + Clone + WireSerde,
    {
        use crate::io::s3::{S3Uri, write_text};
        let s3uri = S3Uri::parse(uri)
            .ok_or_else(|| DataError::Other(format!("save_as_text_file: invalid S3 URI: {uri}")))?;
        for (idx, partition) in self.collect_partitions()?.into_iter().enumerate() {
            let key = format!("{}/part-{idx}", s3uri.key.trim_end_matches('/'));
            let content: String = partition
                .into_iter()
                .map(|item| format!("{item}\n"))
                .collect();
            write_text(&s3uri.bucket, &key, content)
                .map_err(|e| DataError::Other(e.to_string()))?;
        }
        Ok(())
    }
}

impl<T: Data> TypedRdd<T> {
    /// Return a multi-line string describing the RDD's lineage (DAG).
    ///
    /// Each line shows one RDD node in the dependency chain, indented by depth.
    /// Shuffle boundaries are annotated with `[Shuffle]`; narrow dependencies with `[Narrow]`.
    ///
    /// Useful for understanding what transformations will run and where shuffles occur.
    pub fn to_debug_string(&self) -> String {
        fn describe(rdd: &dyn RddBase, depth: usize, out: &mut String) {
            let indent = "  ".repeat(depth);
            let name = rdd.get_op_name();
            out.push_str(&format!(
                "{indent}({depth}) {name} [id={}]\n",
                rdd.get_rdd_id()
            ));
            for dep in rdd.get_dependencies() {
                match &dep {
                    Dependency::OneToOne { rdd_base } => {
                        out.push_str(&format!("{indent}  +- [Narrow]\n"));
                        describe(rdd_base.as_ref(), depth + 1, out);
                    }
                    Dependency::Range {
                        rdd_base,
                        in_start,
                        out_start,
                        length,
                    } => {
                        out.push_str(&format!(
                            "{indent}  +- [Range in={in_start}..{} out={out_start}]\n",
                            in_start + length
                        ));
                        describe(rdd_base.as_ref(), depth + 1, out);
                    }
                    Dependency::CoalescedSplitDep { prev: inner, .. } => {
                        out.push_str(&format!("{indent}  +- [Coalesced]\n"));
                        describe(inner.as_ref(), depth + 1, out);
                    }
                    Dependency::Shuffle(sd) => {
                        out.push_str(&format!(
                            "{indent}  +- [Shuffle id={}] partitions={}\n",
                            sd.get_shuffle_id(),
                            sd.get_num_output_partitions()
                        ));
                        describe(sd.get_rdd_base().as_ref(), depth + 1, out);
                    }
                }
            }
        }
        let mut out = String::new();
        describe(self.rdd.as_ref(), 0, &mut out);
        out
    }
}

impl<T: Data + Clone + 'static> TypedRdd<T> {
    /// Return a sampled subset of this RDD.
    ///
    /// - `with_replacement = true`  → Poisson sampling (each element may appear multiple times)
    /// - `with_replacement = false` → Bernoulli sampling (each element included at most once)
    ///
    /// Works in both local and distributed mode — sampling runs per-partition.
    ///
    /// A `fraction` the sampler rejects (NaN, infinite, or outside `[0, 1]` without
    /// replacement) gives an RDD whose actions return that error.
    pub fn sample(self, with_replacement: bool, fraction: f64) -> TypedRdd<T> {
        use atomic_utils::random::BernoulliSampler;
        use atomic_utils::random::PoissonSampler;
        let id = self.context.new_rdd_id();
        let sampler: Result<Arc<dyn atomic_utils::random::RandomSampler<T>>, _> =
            if with_replacement {
                PoissonSampler::try_new(fraction, true)
                    .map(|s| Arc::new(s) as Arc<dyn atomic_utils::random::RandomSampler<T>>)
            } else {
                BernoulliSampler::try_new(fraction)
                    .map(|s| Arc::new(s) as Arc<dyn atomic_utils::random::RandomSampler<T>>)
            };
        let sampler = match sampler {
            Ok(sampler) => sampler,
            Err(e) => {
                let parts = self.rdd.number_of_splits();
                return failed_rdd(
                    &self.context,
                    "sample",
                    &DataError::Other(e.to_string()),
                    parts,
                );
            }
        };
        let rdd = PartitionwiseSampledRdd::new(id, self.rdd, sampler, false);
        TypedRdd::new(Arc::new(rdd), self.context)
    }

    /// Return a fixed-size random sample of exactly `num` elements (or fewer if the RDD is
    /// smaller and `with_replacement` is false) as a driver-side `Vec<T>`.
    ///
    /// This is an **action**: it materialises the RDD and samples on the driver, seeded by
    /// `seed` for reproducibility. `with_replacement = true` draws with replacement (elements
    /// may repeat); `false` draws distinct elements.
    pub fn take_sample(
        &self,
        with_replacement: bool,
        num: usize,
        seed: u64,
    ) -> Result<Vec<T>, DataError>
    where
        T: Clone + WireSerde,
    {
        use rand::SeedableRng;

        // This workspace's patched `rand` exposes only `RngExt::random`, not the `seq`
        // sampling helpers (`choose_multiple`/`shuffle`), so both branches sample using a
        // single uniform `random::<f64>()` draw per element.
        let all: Vec<T> = self.collect()?;
        if all.is_empty() || num == 0 {
            return Ok(vec![]);
        }
        let mut rng = rand_pcg::Pcg64::seed_from_u64(seed);
        if with_replacement {
            let n = all.len();
            Ok((0..num)
                .map(|_| {
                    let i = ((rng.random::<f64>() * n as f64) as usize).min(n - 1);
                    all[i].clone()
                })
                .collect())
        } else {
            // Assign each element a random key, sort by it, take the first `num` —
            // an unbiased fixed-size sample without replacement.
            let take = num.min(all.len());
            let mut keyed: Vec<(f64, T)> =
                all.into_iter().map(|x| (rng.random::<f64>(), x)).collect();
            keyed.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
            Ok(keyed.into_iter().take(take).map(|(_, x)| x).collect())
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::context::Context;

    #[test]
    fn test_key_by() {
        let mut got = Context::local()
            .unwrap()
            .parallelize_typed(vec![1, 2, 3], 2)
            .key_by(|x: &i32| x % 2)
            .collect()
            .unwrap();
        got.sort();
        assert_eq!(got, vec![(0, 2), (1, 1), (1, 3)]);
    }

    #[test]
    fn test_collect_with() {
        // Keep evens, halved.
        let mut got = Context::local()
            .unwrap()
            .parallelize_typed(vec![1, 2, 3, 4], 2)
            .collect_with(|x: i32| (x % 2 == 0).then_some(x / 2))
            .collect()
            .unwrap();
        got.sort();
        assert_eq!(got, vec![1, 2]);
    }
}
