use std::path::PathBuf;
use std::time::Duration;

/// Runtime configuration for atomic-sql queries.
#[derive(Debug, Clone)]
pub struct AtomicSqlConfig {
    /// Number of partitions used when reading data sources without explicit partitioning.
    pub default_parallelism: usize,

    /// Number of rows per Arrow RecordBatch during execution.
    pub batch_size: usize,

    /// Enable Parquet row-group pruning using column statistics.
    pub enable_parquet_pruning: bool,
}

impl Default for AtomicSqlConfig {
    fn default() -> Self {
        Self {
            default_parallelism: num_cpus(),
            batch_size: 8192,
            enable_parquet_pruning: true,
        }
    }
}

fn num_cpus() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
}

/// Per-query resource limits. `None` means unlimited.
///
/// Limits are installed when the context is built and apply to every query it runs.
///
/// - `memory_bytes` caps the memory the query's operators may reserve. Sorts, aggregations and
///   joins spill to `spill_dir` (the OS temp directory when unset) once their share of the pool
///   is used; a query that cannot make progress within the cap fails with
///   [`AtomicSqlError::MemoryLimitExceeded`](crate::errors::AtomicSqlError::MemoryLimitExceeded).
/// - `max_rows` fails a query whose result has more rows with
///   [`AtomicSqlError::RowLimitExceeded`](crate::errors::AtomicSqlError::RowLimitExceeded). The
///   result is never truncated.
/// - `timeout` fails a query that runs longer with
///   [`AtomicSqlError::Timeout`](crate::errors::AtomicSqlError::Timeout) and cancels its stream.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryLimits {
    pub memory_bytes: Option<usize>,
    pub spill_dir: Option<PathBuf>,
    pub max_rows: Option<usize>,
    pub timeout: Option<Duration>,
}

impl QueryLimits {
    pub fn with_memory_bytes(mut self, bytes: usize) -> Self {
        self.memory_bytes = Some(bytes);
        self
    }

    pub fn with_spill_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.spill_dir = Some(dir.into());
        self
    }

    pub fn with_max_rows(mut self, rows: usize) -> Self {
        self.max_rows = Some(rows);
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}
