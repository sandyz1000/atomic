use std::sync::Arc;

use atomic_compute::context::Context;
use atomic_compute::rdd::ParallelCollection;
use atomic_data::distributed::{JsTaskPayload, Step, StepKind, TaskAction, TaskRuntime};
use atomic_data::rdd::Rdd;
use napi::JsValue as _;
use napi::bindgen_prelude::*;
use napi_derive::napi;
use serde_json::Value as JsonValue;

mod actions;
mod errors;
mod pair_ops;
mod sort;
mod transforms;
mod with_context;

/// Contiguous partition boundaries: exactly `np` half-open ranges
/// `[i * total / np, (i + 1) * total / np)`. Surplus ranges are empty when `np > total`,
/// so the requested partition count is always honored (it drives task parallelism).
pub(crate) fn slice_positions(total: usize, np: usize) -> impl Iterator<Item = (usize, usize)> {
    let np = np.max(1);
    (0..np).map(move |i| (i * total / np, (i + 1) * total / np))
}

#[derive(Clone)]
struct StagedJsPipeline {
    source_partitions: Vec<Vec<u8>>,
    steps: Vec<Step>,
}

/// A distributed dataset (RDD) of JavaScript values.
///
/// In local mode all transformations execute eagerly in the Node.js thread.
/// In distributed mode transformations build a lazy pipeline that is dispatched
/// to workers as a single `TaskEnvelope` per partition when an action is called.
///
/// ```javascript
/// const rdd = ctx.parallelize([1, 2, 3, 4]);
/// const result = rdd
///   .map(x => x * 2)
///   .filter(x => x > 4)
///   .collect();
/// // [6, 8]
/// ```
#[napi]
pub struct JsRdd {
    pub(crate) elements: Vec<JsonValue>,
    pub(crate) num_partitions: usize,
    pub(crate) context: Arc<Context>,
    staged: Option<StagedJsPipeline>,
}

impl JsRdd {
    pub fn from_data(
        elements: Vec<JsonValue>,
        num_partitions: usize,
        context: Arc<Context>,
    ) -> Self {
        Self {
            elements,
            num_partitions,
            context,
            staged: None,
        }
    }

    fn fn_to_source<A: JsValuesTupleIntoVec, R>(f: &Function<'_, A, R>) -> Result<String> {
        let src = f.coerce_to_string()?.into_utf8()?.into_owned()?;
        errors::reject_native_source(&src)?;
        Ok(src)
    }

    fn encode_source_partitions(&self) -> Result<Vec<Vec<u8>>> {
        let total = self.elements.len();
        let np = self.num_partitions.max(1);

        let mut partitions = Vec::with_capacity(np);
        for (start, end) in slice_positions(total, np) {
            let json = serde_json::to_vec(&self.elements[start..end])
                .map_err(|e| Error::from_reason(format!("encode_partition: {e}")))?;
            partitions.push(json);
        }
        Ok(partitions)
    }

    fn stage_js_task(
        &mut self,
        fn_source: String,
        action: TaskAction,
        context_json: Option<String>,
    ) -> Result<()> {
        let payload_struct = JsTaskPayload {
            fn_source,
            context_json,
        };
        let payload = serde_json::to_vec(&payload_struct)
            .map_err(|e| Error::from_reason(format!("JsTaskPayload encode: {e}")))?;
        let op = Step {
            task_name: "atomic::task::js".to_string(),
            kind: StepKind::Task(action),
            runtime: TaskRuntime::JavaScript,
            payload,
        };
        if let Some(ref mut staged) = self.staged {
            staged.steps.push(op);
        } else {
            let source_partitions = self.encode_source_partitions()?;
            self.staged = Some(StagedJsPipeline {
                source_partitions,
                steps: vec![op],
            });
        }
        Ok(())
    }

    fn take_as_new(&mut self) -> JsRdd {
        JsRdd {
            elements: Vec::new(),
            num_partitions: self.num_partitions,
            context: Arc::clone(&self.context),
            staged: self.staged.take(),
        }
    }

    /// Placeholder for `dispatch_pipeline`'s `final_rdd` param — JS RDDs are dynamically
    /// typed (`JsonValue` throughout) with no static `Arc<dyn Rdd>` lineage of their own, so
    /// there's no real RDD to pass. `final_rdd` is only ever used for its `RddBase` shape
    /// (shuffle-boundary planning); an empty one is exactly as valid as a real one here.
    fn placeholder_rdd(&self) -> Arc<dyn Rdd<Item = JsonValue>> {
        Arc::new(ParallelCollection::new(
            self.context.new_rdd_id(),
            Vec::new(),
            1,
        ))
    }

    /// Collect rows without `&mut` — used internally (e.g. SQL registration).
    pub(crate) fn collect_rows(&self) -> Result<Vec<JsonValue>> {
        if self.context.is_distributed() && self.staged.is_some() {
            self.dispatch_and_collect()
        } else {
            Ok(self.elements.clone())
        }
    }

    fn dispatch_and_collect(&self) -> Result<Vec<JsonValue>> {
        let staged = self
            .staged
            .as_ref()
            .ok_or_else(|| Error::from_reason("no staged pipeline to dispatch"))?;
        let result_bytes = self
            .context
            .dispatch_pipeline(
                self.placeholder_rdd(),
                staged.source_partitions.clone(),
                staged.steps.clone(),
            )
            .map_err(|e| Error::from_reason(format!("dispatch_pipeline: {e}")))?;
        let mut all = Vec::new();
        for bytes in result_bytes {
            let items: Vec<JsonValue> = serde_json::from_slice(&bytes)
                .map_err(|e| Error::from_reason(format!("decode result: {e}")))?;
            all.extend(items);
        }
        Ok(all)
    }

    /// Like `dispatch_and_collect` but returns one `Vec<JsonValue>` per partition.
    /// Used by `sort_by_key` to feed the k-way merge with pre-sorted runs.
    pub(crate) fn dispatch_and_collect_partitioned(&self) -> Result<Vec<Vec<JsonValue>>> {
        let staged = self
            .staged
            .as_ref()
            .ok_or_else(|| Error::from_reason("no staged pipeline to dispatch"))?;
        let result_bytes = self
            .context
            .dispatch_pipeline(
                self.placeholder_rdd(),
                staged.source_partitions.clone(),
                staged.steps.clone(),
            )
            .map_err(|e| Error::from_reason(format!("dispatch_pipeline: {e}")))?;
        result_bytes
            .into_iter()
            .map(|bytes| {
                serde_json::from_slice::<Vec<JsonValue>>(&bytes)
                    .map_err(|e| Error::from_reason(format!("decode result: {e}")))
            })
            .collect()
    }

    /// Grouping identity for a shuffle key. The string is tagged with the key's JSON type, so
    /// the number `1` and the string `"1"` stay distinct keys; numbers are normalized so `1`
    /// and `1.0` (the same JavaScript number) match. Arrays, objects and `null` are rejected:
    /// they have no stable identity across the JSON wire format.
    pub(crate) fn key_to_string(val: &JsonValue) -> Result<String> {
        match val {
            JsonValue::String(s) => Ok(format!("s:{s}")),
            JsonValue::Number(n) => Ok(format!("n:{}", normalized_number(n))),
            JsonValue::Bool(b) => Ok(format!("b:{b}")),
            other => Err(Error::from_reason(format!(
                "Unsupported key type {}: keys must be a string, number or boolean (got {other})",
                json_type_name(other)
            ))),
        }
    }

    pub(crate) fn json_compare(a: &JsonValue, b: &JsonValue) -> std::cmp::Ordering {
        match (a, b) {
            (JsonValue::Number(an), JsonValue::Number(bn)) => an
                .as_f64()
                .unwrap_or(0.0)
                .partial_cmp(&bn.as_f64().unwrap_or(0.0))
                .unwrap_or(std::cmp::Ordering::Equal),
            (JsonValue::String(as_), JsonValue::String(bs)) => as_.cmp(bs),
            _ => a.to_string().cmp(&b.to_string()),
        }
    }
}

fn json_type_name(v: &JsonValue) -> &'static str {
    match v {
        JsonValue::Null => "null",
        JsonValue::Bool(_) => "boolean",
        JsonValue::Number(_) => "number",
        JsonValue::String(_) => "string",
        JsonValue::Array(_) => "array",
        JsonValue::Object(_) => "object",
    }
}

fn normalized_number(n: &serde_json::Number) -> String {
    if let Some(i) = n.as_i64() {
        return i.to_string();
    }
    match n.as_f64() {
        Some(f) if f.is_finite() && f.fract() == 0.0 && f.abs() < 9.0e15 => (f as i64).to_string(),
        Some(f) => f.to_string(),
        None => n.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_key_types_distinct() {
        let number = JsRdd::key_to_string(&json!(1)).unwrap();
        let string = JsRdd::key_to_string(&json!("1")).unwrap();
        assert_ne!(number, string, "1 and \"1\" must be different keys");
    }

    #[test]
    fn test_number_forms_match() {
        let int = JsRdd::key_to_string(&json!(1)).unwrap();
        let float = JsRdd::key_to_string(&json!(1.0)).unwrap();
        assert_eq!(int, float, "1 and 1.0 are the same JavaScript number");
    }

    #[test]
    fn test_unsupported_key_named() {
        let err = JsRdd::key_to_string(&json!([1, 2])).unwrap_err();
        assert!(err.reason.contains("array"), "{}", err.reason);
    }
}
