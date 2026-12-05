//! Scripted table steps for the `sql_cluster` scenario.
//!
//! `ATOMIC_SQL_SCRIPT` holds a JSON array of steps run in order, so one driver process can
//! register tables, query them, wait for a test to hurt the cluster, and query again. Every
//! step prints `RESULT <json>` lines like the corpus run does.
//!
//! | `op` | Fields | Effect |
//! | --- | --- | --- |
//! | `rdd` | `tables`, `partitions` (default 4) | Register tables of the data directory as RDD tables stored on the workers. |
//! | `query` | `name` | Run a corpus query and compare it with plain DataFusion. |
//! | `sql` | `name`, `sql`, `ordered` | Run a literal query and compare it. |
//! | `cache` | `table`, `sql` | `register_cached_table`; the oracle keeps the same result in memory. |
//! | `drop` | `table` | `drop_cached_table`. |
//! | `locations` | `table` | Print the worker holding each partition. |
//! | `probe` | `table` | Try to read every partition of a cached table, as `cache` found it, from the workers' shuffle servers. Works after `drop`. |
//! | `store` | `url`, `kind` (`local` or `s3`) | `register_object_store` on the driver and the oracle. |
//! | `parquet` | `table`, `path` | Register a Parquet path (for example through a store). |
//! | `s3_put` | `url`, `table`, `prefix` | Write a data-directory table to `url/prefix/table/` through the store. |
//! | `wait` | `label` | Print `EVENT wait <label>` and block until one line arrives on stdin. |
//!
//! The S3 steps read `ATOMIC_TEST_S3_ENDPOINT` and `ATOMIC_TEST_S3_REGION`. Credentials come
//! from the standard `AWS_*` variables of this process and of every worker.

use std::collections::HashMap;
use std::error::Error;
use std::path::Path;
use std::sync::Arc;

use atomic_compute::context::Context;
use atomic_sql::context::AtomicSqlContext;
use atomic_sql::object_stores::{ObjectStoreSpec, StoreSpec};
use atomic_sql::tables::TableLocation;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::MemTable;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::ParquetReadOptions;
use serde_json::{Value, json};

use super::{Order, Outcome, TPCH, env_var, report, run_checked, stats_json};

type StepResult = Result<(), Box<dyn Error>>;

/// Where a cached table's partitions were when it was created: the shuffle id and the shuffle
/// server of each partition.
type Snapshot = (usize, Vec<Option<String>>);

fn worker_name(location: &TableLocation) -> String {
    format!("worker-{}", location.endpoint.port())
}

fn locations_json(sql: &AtomicSqlContext, table: &str) -> Result<Value, Box<dyn Error>> {
    Ok(json!(
        sql.table_locations(table)?
            .iter()
            .map(|location| location.as_ref().map(|l| json!({
                "worker": worker_name(l),
                "uri": l.server_uri,
            })))
            .collect::<Vec<_>>()
    ))
}

fn text<'a>(step: &'a Value, key: &str) -> Result<&'a str, Box<dyn Error>> {
    step[key]
        .as_str()
        .ok_or_else(|| format!("step {step} needs a string '{key}'").into())
}

pub async fn run_script(
    sql: &AtomicSqlContext,
    oracle: &SessionContext,
    compute: &Arc<Context>,
    data: &Path,
    script: &str,
) -> StepResult {
    let steps: Vec<Value> = serde_json::from_str(script)?;
    let mut snapshots: HashMap<String, Snapshot> = HashMap::new();
    for step in &steps {
        match text(step, "op")? {
            "rdd" => rdd(sql, oracle, compute, step).await?,
            "query" => {
                let name = text(step, "name")?;
                let query = TPCH
                    .iter()
                    .find(|query| query.name == name)
                    .ok_or_else(|| format!("no corpus query {name}"))?;
                report(name, run_checked(sql, oracle, query.sql, query.order).await);
            }
            "sql" => {
                let order = if step["ordered"].as_bool().unwrap_or(false) {
                    Order::Total
                } else {
                    Order::Unordered
                };
                report(
                    text(step, "name")?,
                    run_checked(sql, oracle, text(step, "sql")?, order).await,
                );
            }
            "cache" => cache(sql, oracle, step, &mut snapshots).await?,
            "drop" => {
                let table = text(step, "table")?;
                let outcome: Outcome = sql
                    .drop_cached_table(table)
                    .await
                    .map(|()| json!({ "dropped": table }));
                oracle.deregister_table(table)?;
                report(&format!("drop:{table}"), outcome);
            }
            "locations" => {
                let table = text(step, "table")?;
                println!(
                    "RESULT {}",
                    json!({
                        "name": format!("locations:{table}"),
                        "locations": locations_json(sql, table)?,
                    })
                );
            }
            "probe" => probe(&snapshots, text(step, "table")?).await?,
            "store" => register_store(sql, oracle, data, step)?,
            "parquet" => {
                let (table, path) = (text(step, "table")?, text(step, "path")?);
                sql.deregister_table(table)?;
                oracle.deregister_table(table)?;
                sql.register_parquet(table, path, ParquetReadOptions::default())
                    .await?;
                let local = data.join(text(step, "local").unwrap_or(table));
                oracle
                    .register_parquet(
                        table,
                        &local.to_string_lossy(),
                        ParquetReadOptions::default(),
                    )
                    .await?;
            }
            "s3_put" => s3_put(oracle, step).await?,
            "wait" => wait(text(step, "label")?),
            other => return Err(format!("unknown step op '{other}'").into()),
        }
    }
    Ok(())
}

async fn rdd(
    sql: &AtomicSqlContext,
    oracle: &SessionContext,
    compute: &Arc<Context>,
    step: &Value,
) -> StepResult {
    let partitions = step["partitions"].as_u64().unwrap_or(4) as usize;
    for table in step["tables"].as_array().ok_or("rdd needs 'tables'")? {
        let table = table.as_str().ok_or("table names are strings")?;
        let batches = oracle.table(table).await?.collect().await?;
        sql.deregister_table(table)?;
        sql.register_rdd(table, compute.parallelize_typed(batches, partitions))?;
        println!(
            "RESULT {}",
            json!({
                "name": format!("rdd:{table}"),
                "locations": locations_json(sql, table)?,
            })
        );
    }
    Ok(())
}

async fn cache(
    sql: &AtomicSqlContext,
    oracle: &SessionContext,
    step: &Value,
    snapshots: &mut HashMap<String, Snapshot>,
) -> StepResult {
    let (table, query) = (text(step, "table")?, text(step, "sql")?);
    let frame = oracle.sql(query).await?;
    let schema: SchemaRef = Arc::new(frame.schema().as_arrow().clone());
    let batches = frame.collect().await?;
    oracle.register_table(table, Arc::new(MemTable::try_new(schema, vec![batches])?))?;
    let outcome: Outcome = match sql.register_cached_table(table, query).await {
        Ok(cached) => {
            let locations = sql.table_locations(table)?;
            if let Some(shuffle_id) = locations.iter().flatten().find_map(|l| l.shuffle_id) {
                let uris = locations
                    .iter()
                    .map(|l| l.as_ref().and_then(|l| l.server_uri.clone()))
                    .collect();
                snapshots.insert(table.to_string(), (shuffle_id, uris));
            }
            Ok(json!({
            "partitions": cached.partitions,
            "placement": format!("{:?}", cached.placement),
            "stages": cached.stages.iter().map(stats_json).collect::<Vec<_>>(),
                "locations": locations_json(sql, table).unwrap_or(Value::Null),
            }))
        }
        Err(error) => Err(error),
    };
    report(&format!("cache:{table}"), outcome);
    Ok(())
}

/// Read every partition of a cached table from the shuffle servers that held them when it was
/// created.
async fn probe(snapshots: &HashMap<String, Snapshot>, table: &str) -> StepResult {
    use atomic_data::shuffle::fetcher::ShuffleFetcher;

    let (shuffle_id, slots) = snapshots
        .get(table)
        .ok_or("probe needs a cached table with worker partitions")?;
    let stored = ShuffleFetcher::fetch_buckets_at(*shuffle_id, 0, slots.clone())
        .await
        .is_ok();
    println!(
        "RESULT {}",
        json!({ "name": format!("probe:{table}"), "stored": stored })
    );
    Ok(())
}

fn s3_spec() -> ObjectStoreSpec {
    let mut spec = ObjectStoreSpec::s3().allow_http(true);
    if let Some(endpoint) = env_var("ATOMIC_TEST_S3_ENDPOINT") {
        spec = spec.endpoint(endpoint);
    }
    if let Some(region) = env_var("ATOMIC_TEST_S3_REGION") {
        spec = spec.region(region);
    }
    spec.into()
}

fn store_spec(data: &Path, step: &Value) -> Result<StoreSpec, Box<dyn Error>> {
    let url = text(step, "url")?;
    let spec = match text(step, "kind")? {
        "local" => ObjectStoreSpec::Local {
            root: data.to_path_buf(),
        },
        "s3" => s3_spec(),
        other => return Err(format!("unknown store kind {other}").into()),
    };
    Ok(StoreSpec::new(url, spec)?)
}

fn register_store(
    sql: &AtomicSqlContext,
    oracle: &SessionContext,
    data: &Path,
    step: &Value,
) -> StepResult {
    let store = store_spec(data, step)?;
    sql.register_object_store(store.url().as_str(), store.spec().clone())?;
    store.register(&oracle.runtime_env())?;
    Ok(())
}

async fn s3_put(oracle: &SessionContext, step: &Value) -> StepResult {
    let (url, table) = (text(step, "url")?, text(step, "table")?);
    let prefix = text(step, "prefix")?;
    StoreSpec::new(url, s3_spec())?.register(&oracle.runtime_env())?;
    let target = format!("{}/{prefix}/{table}/", url.trim_end_matches('/'));
    oracle
        .table(table)
        .await?
        .write_parquet(&target, DataFrameWriteOptions::new(), None)
        .await?;
    println!(
        "RESULT {}",
        json!({ "name": format!("s3_put:{table}"), "target": target })
    );
    Ok(())
}

/// Block until the test writes a line to this process's stdin.
fn wait(label: &str) {
    println!("EVENT wait {label}");
    let mut line = String::new();
    let _ = tokio::task::block_in_place(|| std::io::stdin().read_line(&mut line));
}
