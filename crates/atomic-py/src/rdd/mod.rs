use std::sync::Arc;

use atomic_compute::context::Context;
use atomic_compute::rdd::ParallelCollection;
use atomic_data::distributed::{PythonTaskPayload, Step, StepKind, TaskAction, TaskRuntime};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList};

mod actions;
mod pair_ops;
mod sort;
mod transforms;

/// Contiguous partition boundaries: exactly `np` half-open ranges
/// `[i * total / np, (i + 1) * total / np)`. Surplus ranges are empty when `np > total`,
/// so the requested partition count is always honored (it drives task parallelism).
pub(crate) fn slice_positions(total: usize, np: usize) -> impl Iterator<Item = (usize, usize)> {
    let np = np.max(1);
    (0..np).map(move |i| (i * total / np, (i + 1) * total / np))
}

/// Verify that `f` survives the same pickle round-trip distributed-mode staging
/// performs. Distributed `Context` construction requires real reachable workers,
/// so this is the only way to exercise `pickle_fn`'s round-trip check from a test
/// without standing up a live cluster.
#[pyfunction(name = "_verify_picklable")]
pub(crate) fn verify_picklable(py: Python<'_>, f: Py<PyAny>) -> PyResult<()> {
    PyRdd::pickle_fn(py, &f)?;
    Ok(())
}

#[derive(Clone)]
struct StagedPyPipeline {
    source_partitions: Vec<Vec<u8>>,
    steps: Vec<Step>,
}

/// An in-memory distributed dataset (RDD) of Python objects.
///
/// In **local mode** all transformations execute eagerly in the calling thread.
/// In **distributed mode** `map`/`filter`/`flat_map`/`fold` build a lazy pipeline
/// that is dispatched to workers as a single `TaskEnvelope` per partition when an
/// action (`collect`, `count`, `fold`, `reduce`) is called.
///
/// # Example (local, no env vars needed)
/// ```python
/// import atomic_compute
/// ctx = atomic_compute.Context()
/// result = ctx.parallelize([1, 2, 3, 4]).map(lambda x: x * 2).collect()
/// # [2, 4, 6, 8]
/// ```
#[pyclass(name = "Rdd")]
pub struct PyRdd {
    pub elements: Vec<Py<PyAny>>,
    pub num_partitions: usize,
    pub context: Arc<Context>,
    staged: Option<StagedPyPipeline>,
}

impl PyRdd {
    /// Placeholder RDD for `dispatch_pipeline`'s final shape parameter — unused beyond
    /// type resolution, so a single-unit parallel collection suffices.
    fn placeholder_rdd(&self) -> Arc<dyn atomic_data::rdd::Rdd<Item = ()>> {
        Arc::new(ParallelCollection::new(
            self.context.new_rdd_id(),
            vec![()],
            1,
        ))
    }

    pub fn from_data(
        _py: Python,
        elements: Vec<Py<PyAny>>,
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

    /// Pickle a callable with cloudpickle, then
    /// verify it round-trips through `loads` before returning.  A task fn that pickles
    /// but refuses to load (captures an open file, a C-extension handle, a thread
    /// lock, …) is caught here at staging time rather than failing on every worker.
    fn pickle_fn(py: Python, f: &Py<PyAny>) -> PyResult<Vec<u8>> {
        // No fallback to stdlib `pickle`: it cannot ship lambdas or closures, and a worker
        // must never unpickle with a weaker loader than the one the driver promised.
        let pickle = PyModule::import(py, "cloudpickle").map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!(
                "cloudpickle is required to ship Python functions (pip install cloudpickle): {e}"
            ))
        })?;
        let bytes: Vec<u8> = pickle.call_method1("dumps", (f.bind(py),))?.extract()?;
        pickle
            .call_method1("loads", (PyBytes::new(py, &bytes),))
            .map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "task function serialized but failed to load back (workers would fail): \
                     {e}. Avoid capturing open files, locks, or C-extension handles."
                ))
            })?;
        Ok(bytes)
    }

    /// Wrap an element-level function `f` into a partition-level function.
    ///
    /// The worker calls `partition_fn(partition: list) -> list`. Using default-argument
    /// capture (`_f=_f`) makes the lambda self-contained and picklable by cloudpickle.
    /// Python's `eval` inserts `__builtins__` automatically so list comprehensions work.
    fn make_partition_wrapper<'py>(
        py: Python<'py>,
        expr: &str,
        f: &Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let scope = pyo3::types::PyDict::new(py);
        scope.set_item("_f", f.bind(py))?;
        let builtins = PyModule::import(py, "builtins")?;
        builtins.getattr("eval")?.call1((expr, &scope))
    }

    /// Like `make_partition_wrapper` but also captures a `zero` value as `_z`.
    fn partition_wrapper_zero<'py>(
        py: Python<'py>,
        expr: &str,
        f: &Py<PyAny>,
        zero: &Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let scope = pyo3::types::PyDict::new(py);
        scope.set_item("_f", f.bind(py))?;
        scope.set_item("_z", zero.bind(py))?;
        let builtins = PyModule::import(py, "builtins")?;
        builtins.getattr("eval")?.call1((expr, &scope))
    }

    fn encode_source_partitions(&self, py: Python) -> PyResult<Vec<Vec<u8>>> {
        let json_mod = PyModule::import(py, "json")?;
        let total = self.elements.len();
        let np = self.num_partitions.max(1);

        let mut partitions = Vec::with_capacity(np);
        for (start, end) in slice_positions(total, np) {
            let py_list = PyList::new(
                py,
                self.elements[start..end].iter().map(|e| e.bind(py).clone()),
            )?;
            let json_bytes: Bound<'_, PyAny> = json_mod.call_method1("dumps", (py_list,))?;
            let json_str: String = json_bytes.extract()?;
            partitions.push(json_str.into_bytes());
        }
        Ok(partitions)
    }

    /// The pipeline `push_op` has just staged.
    fn staged_pipeline(&self) -> PyResult<&StagedPyPipeline> {
        self.staged.as_ref().ok_or_else(|| {
            pyo3::exceptions::PyRuntimeError::new_err("no staged pipeline: no op was pushed")
        })
    }

    fn push_op(&mut self, py: Python, op: Step) -> PyResult<()> {
        if let Some(ref mut staged) = self.staged {
            staged.steps.push(op);
        } else {
            let source_partitions = self.encode_source_partitions(py)?;
            self.staged = Some(StagedPyPipeline {
                source_partitions,
                steps: vec![op],
            });
        }
        Ok(())
    }

    fn stage_python_task(
        &mut self,
        py: Python,
        partition_fn_bytes: Vec<u8>,
        action: TaskAction,
    ) -> PyResult<()> {
        let payload_struct = PythonTaskPayload {
            fn_bytes: partition_fn_bytes,
        };
        let payload = serde_json::to_vec(&payload_struct)
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
        let op = Step {
            task_name: "atomic::task::python".to_string(),
            kind: StepKind::Task(action),
            runtime: TaskRuntime::Python,
            payload,
        };
        self.push_op(py, op)
    }

    fn collect_distributed(py: Python, result_bytes: Vec<Vec<u8>>) -> PyResult<Py<PyAny>> {
        let json_mod = PyModule::import(py, "json")?;
        let all = PyList::empty(py);
        for bytes in result_bytes {
            let json_str = std::str::from_utf8(&bytes)
                .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
            let items: Bound<'_, PyAny> = json_mod.call_method1("loads", (json_str,))?;
            for item in items.try_iter()? {
                all.append(item?)?;
            }
        }
        Ok(all.into_any().unbind())
    }

    fn take_as_new(&mut self, _py: Python) -> PyRdd {
        PyRdd {
            elements: Vec::new(),
            num_partitions: self.num_partitions,
            context: Arc::clone(&self.context),
            staged: self.staged.take(),
        }
    }
}
