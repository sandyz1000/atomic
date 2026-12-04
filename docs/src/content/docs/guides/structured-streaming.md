---
title: Structured Streaming
description: Continuous SQL and DataFrame queries with windows, joins, watermarks, sinks, and checkpoints.
---

`atomic-structured` runs a SQL or DataFrame query that you declare once and executes it
incrementally, once per micro-batch, on a stream of Arrow `RecordBatch` rows. It runs on
the batch loop of [`atomic-streaming`](/guides/streaming/) and plans SQL through
`atomic-sql` (DataFusion). It is a Rust API; the Python and Node.js bindings expose
their own wrappers over the same crate.

## A stateless query

```rust
use std::sync::Arc;
use std::time::Duration;

use atomic_compute::context::Context;
use atomic_streaming::context::StreamingContext;
use atomic_structured::sink::{MemorySink, shared};
use atomic_structured::source::QueueSource;
use atomic_structured::{OutputMode, StreamingDataFrame, Trigger};

let sc = Context::local()?;
let ssc = StreamingContext::new(sc, Duration::from_secs(1));

let source = Arc::new(QueueSource::from_batches(schema.clone(), batches));
let sink = Arc::new(MemorySink::new());

let query = StreamingDataFrame::read_stream(source)
    .sql("SELECT user, amount FROM input WHERE amount > 100")
    .output_mode(OutputMode::Append)
    .trigger(Trigger::ProcessingTime(Duration::from_secs(1)))
    .format(shared(sink.clone()))
    .start(&ssc)?;
query.await_termination()?;
```

Each batch registers the incoming rows as the `input` table, runs the SQL, and emits the
result.

## Triggers and output modes

| Trigger | Behavior |
|---|---|
| `ProcessingTime(d)` | Fire every `d` on the streaming context's batch loop (default 1 s) |
| `Once` | Process one batch, then stop |
| `AvailableNow` | Process every batch currently available, then stop |

| Output mode | Emits |
|---|---|
| `Append` (default) | New rows (stateless) or finalized windows (after the watermark) |
| `Update` | Every key whose value changed this batch |
| `Complete` | The entire result table every batch; state grows with the number of windows |

A stateless query accepts only `Append`.

## Windows, joins and other stateful queries

- **Tumbling** — `window(col, size)`; one window per row.
- **Sliding** — `window(col, size).slide(step)`; a row contributes to every covering
  window.
- **Session** — `session_window(col, gap)`; window bounds are dynamic and merge when
  events bridge them. A window finalizes when `end + gap` is at or below the watermark.
- **Stream-stream join** — `join_stream(right, left_key, right_key, join_type, time_bound)`
  with `Inner`, `LeftOuter` or `RightOuter`. The time bound is required, so state stays
  bounded. Output mode is always `Append`.
- **Deduplication** — `drop_duplicates_within_watermark(keys)`.
- **Arbitrary state** — `map_groups_with_state`, with `GroupState` and an optional
  timeout.

```rust
use atomic_structured::state::{Agg, AggKind};

StreamingDataFrame::read_stream(source)
    .with_watermark("ts", Duration::from_secs(5))   // 5-second late-data tolerance
    .window("ts", Duration::from_secs(60))           // 1-minute tumbling window
    .group_by(&["user"])
    .aggregate(vec![
        Agg { kind: AggKind::Count, col: "amount".into(), alias: "n".into() },
        Agg { kind: AggKind::Sum,   col: "amount".into(), alias: "total".into() },
    ])
    .write_stream()
    .output_mode(OutputMode::Update)
    .format(shared(sink.clone()))
    .start(&ssc)?;
```

### Constraints

- Aggregates must be mergeable: `Count`, `Sum`, `Min`, `Max`, `Avg`. Others are rejected
  at plan time with `StructuredError::Unsupported`.
- One monotonic global watermark per query: the maximum event time seen, minus the
  delay. A window whose end is at or below the watermark is final, and rows for it are
  late.
- A stream-stream join without a time bound is rejected so state stays bounded.

## Sources

| Source | Notes |
|---|---|
| `QueueSource` | In-memory batches; for tests. Reports and restores its position. |
| `RateSource` | Generated rows. Reports and restores its position. |
| `FileStreamSource` | Watches a directory for new CSV files; each file is read once. Reports and restores its position. |
| `KafkaSource` (`kafka` feature) | Consumer thread in the driver process; JSON messages. Offsets live in the consumer group. |
| `KafkaDirectSource` (`kafka` feature) | Driver plans offset ranges per batch. With a distributed `Context`, one `KafkaConsume` task per range runs on a worker. Offsets advance after the sink confirms the batch. |

All sources except `KafkaDirectSource` with a distributed context read on the driver.

## Sinks

| Sink | Behavior |
|---|---|
| `MemorySink` | Keeps output per batch id; rewriting an id replaces it |
| `ConsoleSink` | Prints each non-empty batch |
| `FileSink` | Writes `part-{query_id}-{batch_id}.parquet` through a temporary file and a rename; rewriting a batch replaces its file |
| `KafkaSink` (`kafka` feature) | Produces JSON rows; `KafkaSink::transactional` produces inside a Kafka transaction |

## Checkpoints and delivery

Each micro-batch with id `n` follows one commit protocol:

1. The engine reads the source and stages state changes. Nothing is durable yet.
2. The sink writes the output under batch id `n`.
3. The engine writes one checkpoint that records the batch id, the source offsets, and
   the state together.
4. The engine acknowledges the batch to the source.

The checkpoint is the file `commit.bin` in the directory passed to `.checkpoint(dir)`.
It is written to a temporary file, synced, and renamed, so a crash leaves the previous
record or the new one. A record with a wrong length or checksum fails the query with
`StructuredError::Checkpoint` instead of starting empty.

On start, a query with a checkpoint directory loads the last record, repositions the
source after it, and resumes at the next batch id. A batch whose checkpoint was not
written is replayed with the same id.

| Sink | Delivery after a crash |
|---|---|
| `MemorySink`, `FileSink` | Each batch exactly once: the replay overwrites the earlier write |
| `KafkaSink::new` | At-least-once: it cannot overwrite |
| `KafkaSink::transactional` with `KafkaSource` | Source offsets and output records commit in one broker transaction |

Checkpoints are supported by the stateless, windowed and distributed windowed paths. The
session, join, deduplication and map-groups queries, and their distributed variants,
return `StructuredError::CheckpointUnsupported` from `start` when a checkpoint
directory is set, instead of silently losing state on restart.

## Distributed state

By default the window engines keep all keyed state on the driver. Calling
`.distributed(n)` on a windowed, session, or join query shards the state across `n`
workers by a stable hash of the key. Each batch the driver computes partials, routes them
to shards, and dispatches one state-merge task per shard. The worker that holds the
shard merges the partials and returns only the cells to emit.

The driver still reads the source, plans the SQL, and writes the sink; see the
[Execution Matrix](/architecture/execution-matrix/#structured-streaming).

For the distributed windowed engine a shard records the last batch id it applied and
that batch's emission, so a retried batch is answered without merging twice. With a
checkpoint directory set, each shard writes `<checkpoint_dir>/shard-<state_id>.bin`
after every merge, through a temporary file and a rename, and reloads it when it has no
in-memory state. When a worker dies, the driver routes its shards to surviving workers.
Those workers can read only the files they can reach: put `checkpoint_dir` on storage
shared by all workers. With a worker-local directory, a re-routed shard starts empty and
logs a warning.

## Lifecycle

```rust
ssc.start()?;
query.await_termination()?;    // block until the query stops
query.stop();                  // request graceful shutdown
```

`query.last_progress()` reports batch progress.
