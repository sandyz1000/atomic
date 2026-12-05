---
title: Roadmap
description: Deliberate non-goals and candidate features.
---

For what each release contains, see
[`CHANGELOG.md`](https://github.com/sandyz1000/atomic/blob/main/CHANGELOG.md). This page
lists what Atomic intentionally does not do and what may be built.

## Deliberate non-goals

These look like gaps but are design boundaries. Each has a supported alternative, and
closing it would conflict with the rule against serializing closures for distributed work.

- **Push / receiver-model source distribution.** Only the direct-pull model (Kafka,
  files, any offset-addressable source) distributes reads across workers through
  `DistributedSource`. Custom receivers and socket fan-in stay driver-local.
- **Multiple watermarks per query.** One monotonic global watermark per query; sliding
  and session windows and stream-stream joins share it.
- **Closure `sort_by` and closure custom partitioner distribution.** Closures cannot
  serialize across workers. The registered-task paths `sort_by_task` and
  `partition_by_named` / `TypedPartitioner` are the distributed equivalents.
- **Kerberos / SASL authentication.**
- **HDFS connector.** S3 and local files are the supported storage.

## Candidate features

Capabilities that may be built. None is committed.

- **More of distributed SQL.** File scans, RDD tables, cached tables, object stores and
  UDFs run as stages on workers through `sql_distributed`. Candidates: broadcast join
  promotion, filter and limit pushdown into table scans, several table partitions per task,
  per-job shuffle cleanup, and `register_cached_table` and `register_object_store` in the
  Python and JavaScript bindings.
- **Placement of reduce tasks by input size.** The map tasks of a chained shuffle run on any
  worker, which fetches the buckets it needs from the others.
- **Checkpointed DStream state.** A `StreamingContext` checkpoint records batch timing only;
  `update_state_by_key` state restarts empty.
- **Broadcast join, sort-merge join, skew handling** for very large shuffles.
- **Distributed graph state.** Graph algorithms keep the vertex set on the driver between
  supersteps.
- **Checkpointing for session windows, joins, deduplication and map-groups queries** in
  structured streaming. They return `CheckpointUnsupported` today.
- **Web dashboard** for job and stage timelines. Prometheus plus Grafana is the current
  recommendation.
- **Kinesis source, GCS and Azure Blob connectors.**
- **Kubernetes CRD operator** beyond the Helm chart.
