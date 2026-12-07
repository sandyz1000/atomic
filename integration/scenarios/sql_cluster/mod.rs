//! Scenario `sql_cluster`: SQL queries over Parquet files run as stages on the workers and
//! compared with plain DataFusion on the driver.
//!
//! The driver is steered by environment variables, so one scenario serves every cluster test:
//!
//! - `ATOMIC_SQL_DATA`: directory of Parquet tables, one sub-directory per table (required);
//! - `ATOMIC_SQL_QUERIES`: comma-separated corpus query names (default: all of them);
//! - `ATOMIC_SQL_SQL`: one literal query to run instead of the corpus; with `ATOMIC_SQL_ORACLE=1`
//!   its rows are compared with plain DataFusion as an unordered multiset;
//! - `ATOMIC_SQL_PARALLELISM`: target partitions of the plan (default 4);
//! - `ATOMIC_SQL_MEMORY_BYTES`, `ATOMIC_SQL_MAX_ROWS`, `ATOMIC_SQL_TIMEOUT_MS`: query limits;
//! - `ATOMIC_SQL_PAUSE_STAGE`, `ATOMIC_SQL_PAUSE_MS`: after that stage finishes, wait, so a
//!   test can act between stages;
//! - `ATOMIC_SQL_CANCEL_MS`: cancel every job of the context after that long.
//!
//! The binary registers the scalar UDF `double_it(BIGINT) -> BIGINT` with `register_scalar_udf!`
//! and the aggregate UDFs `weighted_avg(DOUBLE, DOUBLE)` and `pop_var(DOUBLE)` with
//! `register_aggregate_udf!`, so a query can name them on every worker.
//!
//! `ATOMIC_SQL_SCRIPT_UDFS` is a JSON array of script UDF declarations
//! (`{"name", "language", "source", "arg_types", "return_type"}`), registered on the driver's
//! context and, as the same function in one local session, on the oracle. Workers need
//! `ATOMIC_ALLOW_CODE_SHIPPING=1` and an auth token to run them.
//!
//! `ATOMIC_SQL_SCRIPT` replaces the corpus run with scripted steps over RDD tables, cached
//! tables and object stores; see [`tables`].
//!
//! Output, one line each on stdout: `EVENT started <stage>` and `EVENT finished <stage>
//! <json stats>` as stages progress, then `RESULT <json>` per query.

use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use atomic_compute::context::Context;
use atomic_scheduler::{SqlJobObserver, SqlStageEvent, SqlStageStats};
use atomic_sql::conf::{AtomicSqlConfig, QueryLimits};
use atomic_sql::context::AtomicSqlContext;
use atomic_sql::errors::AtomicSqlError;
use atomic_sql::register_scalar_udf;
use atomic_sql::script_udf::{ScriptScalarUdf, ScriptUdfSpec, parse_type};
use atomic_sql::udf_registry::register_all_udfs;
use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::DataType;
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{ColumnarValue, ScalarUDF, Volatility, create_udf};
use datafusion::prelude::{ParquetReadOptions, SessionConfig};
use serde_json::{Value, json};

// Shared with the atomic-sql differential tests, which use items this scenario does not.
#[allow(dead_code)]
#[path = "../../../crates/atomic-sql/tests/differential/compare.rs"]
mod compare;
#[allow(dead_code)]
#[path = "../../../crates/atomic-sql/tests/differential/corpus.rs"]
mod corpus;

use compare::{Order, compare};
use corpus::TPCH;

mod tables;
// The aggregate UDFs of the atomic-sql stage tests; including them registers them here.
#[path = "../../../crates/atomic-sql/tests/udafs/mod.rs"]
mod udafs;

fn double_it() -> ScalarUDF {
    create_udf(
        "double_it",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Immutable,
        Arc::new(|args: &[ColumnarValue]| {
            let array = args[0].clone().into_array(1)?;
            let values = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| DataFusionError::Internal("double_it takes BIGINT".into()))?;
            let doubled: Int64Array = values.iter().map(|v| v.map(|v| v * 2)).collect();
            Ok(ColumnarValue::Array(Arc::new(doubled)))
        }),
    )
}

register_scalar_udf!("double_it", || double_it());

fn env_var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn env_num<T: std::str::FromStr>(name: &str) -> Option<T> {
    env_var(name).and_then(|value| value.parse().ok())
}

pub fn run_driver(ctx: &Arc<Context>) -> Result<(), Box<dyn Error>> {
    let data = PathBuf::from(env_var("ATOMIC_SQL_DATA").ok_or("ATOMIC_SQL_DATA is not set")?);
    let parallelism: usize = env_num("ATOMIC_SQL_PARALLELISM").unwrap_or(4);

    ctx.set_sql_observer(observer());
    if let Some(ms) = env_num::<u64>("ATOMIC_SQL_CANCEL_MS") {
        let ctx = Arc::clone(ctx);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(ms));
            ctx.cancel_all_jobs();
        });
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let sql = AtomicSqlContext::builder()
            .config(AtomicSqlConfig {
                default_parallelism: parallelism,
                batch_size: 8192,
                enable_parquet_pruning: true,
            })
            .compute(Arc::clone(ctx))
            .limits(limits())
            .build()?;
        let oracle = SessionContext::new_with_config(
            SessionConfig::new().with_target_partitions(parallelism),
        );
        register_all_udfs(&oracle)?;
        register_script_udfs(&sql, &oracle)?;
        if env_var("ATOMIC_SQL_GHOST").is_some() {
            // Known to the driver's session only: no worker has it in its registry.
            sql.inner().register_udf(create_udf(
                "ghost",
                vec![DataType::Int64],
                DataType::Int64,
                Volatility::Immutable,
                Arc::new(|args: &[ColumnarValue]| Ok(args[0].clone())),
            ));
        }
        for table in tables(&data)? {
            let path = data.join(&table);
            let path = path.to_string_lossy();
            sql.register_parquet(&table, &path, ParquetReadOptions::default())
                .await?;
            oracle
                .register_parquet(&table, &path, ParquetReadOptions::default())
                .await?;
        }

        if let Some(script) = env_var("ATOMIC_SQL_SCRIPT") {
            tables::run_script(&sql, &oracle, ctx, &data, &script).await?;
            return Ok(());
        }
        if let Some(query) = env_var("ATOMIC_SQL_SQL") {
            let outcome = if env_var("ATOMIC_SQL_ORACLE").is_some() {
                run_checked(&sql, &oracle, &query, Order::Unordered).await
            } else {
                run_literal(&sql, &query).await
            };
            report("literal", outcome);
            return Ok(());
        }
        let wanted: Option<Vec<String>> = env_var("ATOMIC_SQL_QUERIES")
            .map(|names| names.split(',').map(str::to_string).collect());
        for query in TPCH.iter().filter(|q| {
            wanted
                .as_ref()
                .is_none_or(|w| w.iter().any(|n| n == q.name))
        }) {
            report(
                query.name,
                run_checked(&sql, &oracle, query.sql, query.order).await,
            );
        }
        Ok::<_, Box<dyn Error>>(())
    })
}

/// Register the script UDFs named by `ATOMIC_SQL_SCRIPT_UDFS` on the driver's context, and the
/// same functions on the oracle session, which evaluates them in this process.
fn register_script_udfs(
    sql: &AtomicSqlContext,
    oracle: &SessionContext,
) -> Result<(), Box<dyn Error>> {
    let Some(text) = env_var("ATOMIC_SQL_SCRIPT_UDFS") else {
        return Ok(());
    };
    let declarations: Vec<Value> = serde_json::from_str(&text)?;
    for declaration in declarations {
        let text_of = |key: &str| -> Result<String, Box<dyn Error>> {
            declaration[key]
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| format!("script UDF declaration lacks '{key}'").into())
        };
        let language = text_of("language")?.parse()?;
        let spec = ScriptUdfSpec {
            name: text_of("name")?,
            language,
            source: text_of("source")?,
            arg_types: declaration["arg_types"]
                .as_array()
                .ok_or("script UDF declaration lacks 'arg_types'")?
                .iter()
                .map(|t| parse_type(t.as_str().unwrap_or_default()))
                .collect::<Result<_, _>>()?,
            return_type: parse_type(&text_of("return_type")?)?,
            volatility: Volatility::Immutable,
        };
        oracle.register_udf(
            ScriptScalarUdf::new(
                spec.clone(),
                atomic_compute::sandbox::SandboxLimits::from_env(),
            )?
            .into_udf(),
        );
        sql.register_script_udf(spec)?;
    }
    Ok(())
}

fn limits() -> QueryLimits {
    QueryLimits {
        memory_bytes: env_num("ATOMIC_SQL_MEMORY_BYTES"),
        max_rows: env_num("ATOMIC_SQL_MAX_ROWS"),
        timeout: env_num::<u64>("ATOMIC_SQL_TIMEOUT_MS").map(Duration::from_millis),
        spill_dir: None,
    }
}

fn tables(data: &Path) -> Result<Vec<String>, Box<dyn Error>> {
    let mut names = Vec::new();
    for entry in std::fs::read_dir(data)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            names.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    names.sort();
    Ok(names)
}

fn observer() -> SqlJobObserver {
    let pause_stage: Option<u32> = env_num("ATOMIC_SQL_PAUSE_STAGE");
    let pause = Duration::from_millis(env_num("ATOMIC_SQL_PAUSE_MS").unwrap_or(0));
    Arc::new(move |event| match event {
        SqlStageEvent::Started { stage_id, .. } => println!("EVENT started {stage_id}"),
        SqlStageEvent::Finished { stats, .. } => {
            println!("EVENT finished {} {}", stats.stage_id, stats_json(stats));
            if pause_stage == Some(stats.stage_id) {
                std::thread::sleep(pause);
            }
        }
    })
}

fn stats_json(stats: &SqlStageStats) -> Value {
    json!({
        "stage": stats.stage_id,
        "tasks": stats.task_count,
        "dispatched": stats.dispatched,
        "reruns": stats.reruns,
        "workers": stats.workers,
        "bytes_to_driver": stats.bytes_to_driver,
    })
}

type Outcome = Result<Value, AtomicSqlError>;

async fn run_checked(
    sql: &AtomicSqlContext,
    oracle: &SessionContext,
    query: &str,
    order: Order,
) -> Outcome {
    let started = Instant::now();
    let expected = oracle
        .sql(query)
        .await
        .map_err(AtomicSqlError::from)?
        .collect()
        .await
        .map_err(AtomicSqlError::from)?;
    let oracle_ms = started.elapsed().as_millis() as u64;
    let started = Instant::now();
    let actual = sql.sql_distributed(query).await?;
    let distributed_ms = started.elapsed().as_millis() as u64;
    let verdict = compare(&expected, &actual.batches, order);
    Ok(json!({
        "oracle_ms": oracle_ms,
        "distributed_ms": distributed_ms,
        "ok": verdict.is_ok(),
        "diff": verdict.err(),
        "rows": actual.num_rows(),
        "placement": format!("{:?}", actual.placement),
        "plan": actual.plan,
        "stages": actual.stages.iter().map(stats_json).collect::<Vec<_>>(),
    }))
}

async fn run_literal(sql: &AtomicSqlContext, query: &str) -> Outcome {
    let actual = sql.sql_distributed(query).await?;
    Ok(json!({
        "rows": actual.num_rows(),
        "placement": format!("{:?}", actual.placement),
        "stages": actual.stages.iter().map(stats_json).collect::<Vec<_>>(),
    }))
}

fn report(name: &str, outcome: Outcome) {
    let line = match outcome {
        Ok(mut value) => {
            value["name"] = json!(name);
            value
        }
        Err(error) => json!({
            "name": name,
            "error_kind": error_kind(&error),
            "error": error.to_string(),
        }),
    };
    println!("RESULT {line}");
}

fn error_kind(error: &AtomicSqlError) -> &'static str {
    match error {
        AtomicSqlError::MemoryLimitExceeded(_) => "memory",
        AtomicSqlError::RowLimitExceeded { .. } => "rows",
        AtomicSqlError::Timeout(_) => "timeout",
        AtomicSqlError::Cancelled(_) => "cancelled",
        AtomicSqlError::Stage { .. } => "stage",
        AtomicSqlError::Distributed(_) => "distributed",
        AtomicSqlError::DriverOnly(_) => "driver_only",
        AtomicSqlError::Unsupported(_) => "unsupported",
        AtomicSqlError::CodeShippingDisabled(_) => "code_shipping_disabled",
        AtomicSqlError::ScriptUdf { .. } => "script_udf",
        _ => "other",
    }
}
