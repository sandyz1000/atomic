//! Rust scalars to Python objects, for the conversions that cannot fail.

use std::convert::Infallible;

use pyo3::{BoundObject, IntoPyObject, Py, PyAny, Python};

/// A value whose `IntoPyObject` conversion has no error case: integers, floats, bools, strings.
pub(crate) trait IntoPyInfallible<'py>:
    IntoPyObject<'py, Error = Infallible> + Sized
{
    fn into_py_infallible(self, py: Python<'py>) -> Py<PyAny> {
        let Ok(object) = self.into_pyobject(py);
        object.into_any().unbind()
    }
}

impl<'py, T> IntoPyInfallible<'py> for T where T: IntoPyObject<'py, Error = Infallible> {}
