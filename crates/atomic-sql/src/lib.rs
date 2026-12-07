//! `atomic-sql` — structured data and SQL query support for the Atomic
//! distributed compute framework.
//!
//! # Architecture
//!
//! `atomic-sql` uses [Apache DataFusion](https://github.com/apache/datafusion)
//! as its SQL query engine.  DataFusion provides SQL parsing, logical planning,
//! a 30+ rule optimizer, and physical execution backed by Apache Arrow.
//!
//! The crate adds:
//! - [`AtomicSqlContext`] — the primary entry point; wraps DataFusion's
//!   `SessionContext`. Pre-loaded Arrow `RecordBatch`es (or data from atomic's
//!   `TypedRdd<RecordBatch>`) are bridged into DataFusion's physical plan via
//!   DataFusion's own `MemTable` / `RddTableProvider`.
//! - [`DataFrame`] — thin ergonomic wrapper over DataFusion's `DataFrame`.
//!
//! # Quick start
//!
//! ```rust,no_run
//! use atomic_sql::context::AtomicSqlContext;
//!
//! #[tokio::main]
//! async fn main() -> atomic_sql::errors::Result<()> {
//!     let ctx = AtomicSqlContext::new();
//!     ctx.register_parquet("orders", "data/orders.parquet", Default::default()).await?;
//!     let df = ctx.sql("SELECT customer_id, SUM(amount) FROM orders GROUP BY 1").await?;
//!     df.show().await?;
//!     Ok(())
//! }
//! ```
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

pub mod conf;
pub mod context;
pub mod dataframe;
pub mod distributed;
pub mod errors;
pub mod object_stores;
pub mod rdd_table;
pub mod schema;
pub mod script_udf;
pub mod stages;
pub mod tables;
pub mod udf_registry;

// Re-export the most commonly used types at the crate root.
pub use conf::QueryLimits;
pub use context::AtomicSqlContext;
pub use context::DataFormat;
pub use context::read_only_options;
pub use dataframe::DataFrame;
pub use errors::{AtomicSqlError, Result, SqlErrorKind};
pub use object_stores::{ObjectStoreError, ObjectStoreSpec, S3Spec};
pub use rdd_table::RddTableProvider;
pub use script_udf::{Language, ScriptPolicy, ScriptScalarUdf, ScriptUdfError, ScriptUdfSpec};
pub use tables::{CachedTable, TableLocation};
pub use udf_registry::{AggregateUdfEntry, ScalarUdfEntry, UdfError, UdfKind, WindowUdfEntry};

// Re-export DataFusion's expression helpers so users don't need a direct
// `datafusion` dependency for common operations.
pub use datafusion::logical_expr::col;
pub use datafusion::logical_expr::lit;
pub use datafusion::prelude::{JoinType, SessionConfig};
