---
title: Streaming
description: Micro-batch streaming and continuous SQL queries.
---

Atomic has two streaming layers. `atomic-streaming` produces one RDD per batch
interval and runs a processing function over it. `atomic-structured` runs a
declared SQL/DataFrame query incrementally, once per batch, on the same batch
loop. This page covers `atomic-streaming`.

The batch loop, closure transforms, windows, `update_state_by_key` and output
operations run on the driver. Distributed sources and `map_with_state` use workers; see
the [Execution Matrix](/architecture/execution-matrix/#dstream).

## Micro-batch streaming

A `StreamingContext` wraps a compute context and a batch duration. A dedicated
thread fires every interval, builds the batch's RDD, and runs the registered
output operation.

```rust
let ctx = Context::local()?;
let ssc = StreamingContext::new(ctx, Duration::from_secs(1));
let queue = Arc::new(Mutex::new(VecDeque::new()));
let stream = ssc.queue_stream(queue.clone(), true);
ssc.foreach_rdd(stream, |rdd, time_ms| { /* process rdd */ });
ssc.start()?;
ssc.await_termination()?;
```

### Input sources

| Source | Description |
|---|---|
| `queue_stream` | In-memory queue of RDDs; used for testing |
| `SocketInputDStream` | Reads lines from a TCP socket on the driver |
| `FileInputDStream` | Watches a directory for new files |
| `direct_kafka_stream` | Direct-pull Kafka source, one task per Kafka partition |

### Transformations

`map`, `flat_map`, `filter`, and windowed operations build a new RDD DAG per
batch and run on the driver. Stateful keyed operations are available through
`PairDStream`: `reduce_by_key`, `update_state_by_key` (carries state across
batches on the driver), windowed reduce with an inverse function, and
`map_with_state`, which shards per-key state across workers. The mapping logic of
`map_with_state` is a registered `MapWithStateTask`, not a closure.

### Distributed sources

The direct-pull model distributes source reads across workers. The driver plans
which byte ranges, file splits, or offsets each batch reads, dispatches one
short-lived task per partition, and commits only after the sink confirms. A
worker death means the split is not committed and is re-planned on the next
batch, giving at-least-once delivery. `DistributedFileSource` and the Kafka
direct source both follow this model.

### Recovery

A `StreamingContext` checkpoint records batch timing only: when it was taken, the batch
duration, and the last batch whose jobs all completed. It does not persist DStream
operator state. `update_state_by_key` values and window history restart empty after a
restart. Keep durable aggregates in [structured streaming](/guides/structured-streaming/),
whose checkpoints carry state, source offsets and the watermark.

## Structured streaming

Continuous SQL and DataFrame queries with windows, joins, watermarks, sinks and
checkpoints have their own page: [Structured Streaming](/guides/structured-streaming/).
