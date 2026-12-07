//! Compile-time registry of scalar, aggregate and window UDFs that distributed plans may name.
//!
//! A plan never carries a UDF's code. It carries the UDF's name, and each process resolves the
//! name through this registry, so the function a worker runs is the one linked into its own
//! binary. Every registration also submits a `TaskEntry` named `sql_udf::<name>` (scalar),
//! `sql_udaf::<name>` (aggregate) or `sql_udwf::<name>` (window), which puts the UDF into the
//! task registry and therefore into `REGISTRY_FINGERPRINT`: a worker whose binary lacks the UDF,
//! or has a different constructor for it, advertises another fingerprint and is refused at
//! registration.
//!
//! ```ignore
//! use atomic_sql::{register_aggregate_udf, register_scalar_udf};
//!
//! register_scalar_udf!("double_it", || double_it_udf());
//! register_aggregate_udf!("weighted_avg", || weighted_avg_udaf());
//! ```
//!
//! Source-shipped Python and JavaScript UDFs are not part of this registry; they travel in the
//! plan as data (see [`crate::script_udf`]).

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, LazyLock};

use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{AggregateUDF, ScalarUDF, WindowUDF};

#[doc(hidden)]
pub mod private {
    pub use atomic_compute::registry::TaskEntry;
    pub use inventory;
}

/// Prefix of the task-registry name every registered scalar UDF is submitted under; the macro
/// spells the same literal.
pub const UDF_TASK_PREFIX: &str = "sql_udf::";

/// Prefix of the task-registry name of every registered aggregate UDF.
pub const UDAF_TASK_PREFIX: &str = "sql_udaf::";

/// Prefix of the task-registry name of every registered window UDF.
pub const UDWF_TASK_PREFIX: &str = "sql_udwf::";

/// The kind of function a registry entry builds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UdfKind {
    Scalar,
    Aggregate,
    Window,
}

impl fmt::Display for UdfKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Scalar => "scalar",
            Self::Aggregate => "aggregate",
            Self::Window => "window",
        })
    }
}

/// One registered scalar UDF: its name and the constructor that builds it.
pub struct ScalarUdfEntry {
    pub name: &'static str,
    pub build: fn() -> ScalarUDF,
}

impl ScalarUdfEntry {
    pub fn build(&self) -> ScalarUDF {
        (self.build)()
    }
}

/// One registered aggregate UDF: its name and the constructor that builds it.
pub struct AggregateUdfEntry {
    pub name: &'static str,
    pub build: fn() -> AggregateUDF,
}

impl AggregateUdfEntry {
    pub fn build(&self) -> AggregateUDF {
        (self.build)()
    }
}

/// One registered window UDF: its name and the constructor that builds it.
pub struct WindowUdfEntry {
    pub name: &'static str,
    pub build: fn() -> WindowUDF,
}

impl WindowUdfEntry {
    pub fn build(&self) -> WindowUDF {
        (self.build)()
    }
}

inventory::collect!(ScalarUdfEntry);
inventory::collect!(AggregateUdfEntry);
inventory::collect!(WindowUdfEntry);

/// Why a UDF name could not be resolved.
#[derive(Debug, thiserror::Error)]
pub enum UdfError {
    /// The plan names a UDF this binary does not register.
    #[error(
        "{kind} UDF '{name}' is not registered in this binary; register it with \
         register_{kind}_udf! in the driver and worker binary"
    )]
    Unknown { kind: UdfKind, name: String },

    /// Two registrations share one name but not one constructor.
    #[error("{kind} UDF '{name}' is registered more than once with different constructors")]
    Duplicate { kind: UdfKind, name: String },

    /// The constructor builds a UDF under another name than the one it was registered with.
    #[error("{kind} UDF registered as '{registered}' builds a UDF named '{actual}'")]
    NameMismatch {
        kind: UdfKind,
        registered: String,
        actual: String,
    },
}

/// FNV-1a over `text`, usable in a `const` context so the macro can hash its own tokens.
pub const fn body_hash(name: &str, constructor: &str) -> u64 {
    const OFFSET: u64 = 14_695_981_039_346_656_037;
    const PRIME: u64 = 1_099_511_628_211;
    let mut hash = OFFSET;
    let mut part = 0;
    while part < 2 {
        let bytes = if part == 0 {
            name.as_bytes()
        } else {
            constructor.as_bytes()
        };
        let mut i = 0;
        while i < bytes.len() {
            hash ^= bytes[i] as u64;
            hash = hash.wrapping_mul(PRIME);
            i += 1;
        }
        // Separates the two parts so ("ab", "c") and ("a", "bc") differ.
        hash ^= 0xff;
        hash = hash.wrapping_mul(PRIME);
        part += 1;
    }
    // A zero hash means "no body" to the task registry.
    if hash == 0 { 1 } else { hash }
}

/// The handler of the placeholder task entry. A UDF entry exists to be fingerprinted, not called.
pub fn not_callable(
    _action: &atomic_data::distributed::TaskAction,
    _payload: &[u8],
    _data: &[u8],
) -> Result<Vec<u8>, String> {
    Err("a registered SQL UDF is not a task".to_string())
}

/// What the three entry types share, so one indexing and one lookup serve all of them.
trait RegistryEntry: inventory::Collect + 'static {
    const KIND: UdfKind;
    type Udf;

    fn name(&self) -> &'static str;
    fn constructor(&self) -> usize;
    fn build_udf(&self) -> Self::Udf;
    fn udf_name(udf: &Self::Udf) -> &str;
}

macro_rules! registry_entry {
    ($entry:ty, $udf:ty, $kind:expr) => {
        impl RegistryEntry for $entry {
            const KIND: UdfKind = $kind;
            type Udf = $udf;

            fn name(&self) -> &'static str {
                self.name
            }

            fn constructor(&self) -> usize {
                self.build as usize
            }

            fn build_udf(&self) -> $udf {
                (self.build)()
            }

            fn udf_name(udf: &$udf) -> &str {
                udf.name()
            }
        }
    };
}

registry_entry!(ScalarUdfEntry, ScalarUDF, UdfKind::Scalar);
registry_entry!(AggregateUdfEntry, AggregateUDF, UdfKind::Aggregate);
registry_entry!(WindowUdfEntry, WindowUDF, UdfKind::Window);

/// `None` marks a name registered twice with different constructors.
type Index<E> = HashMap<&'static str, Option<&'static E>>;

fn index<E: RegistryEntry>() -> Index<E> {
    let mut map: Index<E> = HashMap::new();
    for entry in inventory::iter::<E> {
        match map.get(entry.name()) {
            Some(Some(existing)) if existing.constructor() != entry.constructor() => {
                map.insert(entry.name(), None);
            }
            Some(_) => {}
            None => {
                map.insert(entry.name(), Some(entry));
            }
        }
    }
    map
}

static SCALARS: LazyLock<Index<ScalarUdfEntry>> = LazyLock::new(index);
static AGGREGATES: LazyLock<Index<AggregateUdfEntry>> = LazyLock::new(index);
static WINDOWS: LazyLock<Index<WindowUdfEntry>> = LazyLock::new(index);

fn names<E>(index: &Index<E>) -> Vec<&'static str> {
    let mut names: Vec<_> = index.keys().copied().collect();
    names.sort_unstable();
    names
}

fn lookup<E: RegistryEntry>(index: &Index<E>, name: &str) -> Result<Arc<E::Udf>, UdfError> {
    let entry = match index.get(name) {
        Some(Some(entry)) => entry,
        Some(None) => {
            return Err(UdfError::Duplicate {
                kind: E::KIND,
                name: name.to_string(),
            });
        }
        None => {
            return Err(UdfError::Unknown {
                kind: E::KIND,
                name: name.to_string(),
            });
        }
    };
    let udf = entry.build_udf();
    if E::udf_name(&udf) != entry.name() {
        return Err(UdfError::NameMismatch {
            kind: E::KIND,
            registered: entry.name().to_string(),
            actual: E::udf_name(&udf).to_string(),
        });
    }
    Ok(Arc::new(udf))
}

/// Names of every registered scalar UDF, sorted.
pub fn registered_udf_names() -> Vec<&'static str> {
    names(&SCALARS)
}

/// Names of every registered aggregate UDF, sorted.
pub fn registered_aggregate_udf_names() -> Vec<&'static str> {
    names(&AGGREGATES)
}

/// Names of every registered window UDF, sorted.
pub fn registered_window_udf_names() -> Vec<&'static str> {
    names(&WINDOWS)
}

/// Build the scalar UDF registered as `name`.
pub fn lookup_scalar_udf(name: &str) -> Result<Arc<ScalarUDF>, UdfError> {
    lookup(&SCALARS, name)
}

/// Build the aggregate UDF registered as `name`.
pub fn lookup_aggregate_udf(name: &str) -> Result<Arc<AggregateUDF>, UdfError> {
    lookup(&AGGREGATES, name)
}

/// Build the window UDF registered as `name`.
pub fn lookup_window_udf(name: &str) -> Result<Arc<WindowUDF>, UdfError> {
    lookup(&WINDOWS, name)
}

/// Register every scalar UDF of this binary's registry on `session`, so SQL can call them by
/// name.
pub fn register_scalar_udfs(session: &SessionContext) -> Result<(), UdfError> {
    for name in registered_udf_names() {
        session.register_udf(lookup_scalar_udf(name)?.as_ref().clone());
    }
    Ok(())
}

/// Register every aggregate UDF of this binary's registry on `session`.
pub fn register_aggregate_udfs(session: &SessionContext) -> Result<(), UdfError> {
    for name in registered_aggregate_udf_names() {
        session.register_udaf(lookup_aggregate_udf(name)?.as_ref().clone());
    }
    Ok(())
}

/// Register every window UDF of this binary's registry on `session`.
pub fn register_window_udfs(session: &SessionContext) -> Result<(), UdfError> {
    for name in registered_window_udf_names() {
        session.register_udwf(lookup_window_udf(name)?.as_ref().clone());
    }
    Ok(())
}

/// Register every UDF of this binary's registry, of all three kinds, on `session`.
pub fn register_all_udfs(session: &SessionContext) -> Result<(), UdfError> {
    register_scalar_udfs(session)?;
    register_aggregate_udfs(session)?;
    register_window_udfs(session)
}

/// Register a scalar UDF under `name` so distributed SQL plans can refer to it.
///
/// `constructor` is an expression of type `fn() -> ScalarUDF`, usually a closure. The UDF it
/// builds must report the same `name()`. Put the call in a binary or library that both the
/// driver and every worker link; the registration is part of the registry fingerprint, derived
/// from the name and the tokens of `constructor`. Editing the constructor expression changes the
/// fingerprint; editing a function it calls does not, so rename the UDF when only a callee
/// changes.
#[macro_export]
macro_rules! register_scalar_udf {
    ($name:literal, $constructor:expr) => {
        $crate::udf_registry::private::inventory::submit! {
            $crate::udf_registry::ScalarUdfEntry {
                name: $name,
                build: $constructor,
            }
        }
        $crate::udf_registry::private::inventory::submit! {
            $crate::udf_registry::private::TaskEntry {
                task_name: concat!("sql_udf::", $name),
                body_hash: $crate::udf_registry::body_hash($name, stringify!($constructor)),
                handler: $crate::udf_registry::not_callable,
            }
        }
    };
}

/// Register an aggregate UDF under `name`. Same contract as [`register_scalar_udf!`], with a
/// constructor of type `fn() -> AggregateUDF`.
///
/// A distributed plan runs the aggregate in two phases: every worker task folds its rows with
/// `update_batch` and emits the accumulator's `state()` columns, which cross the shuffle as
/// Arrow; the final stage combines them with `merge_batch` and calls `evaluate`. The UDF must
/// therefore declare `state_fields` that describe its `state()` exactly and a `merge_batch` that
/// is associative and independent of the order in which partial states arrive.
#[macro_export]
macro_rules! register_aggregate_udf {
    ($name:literal, $constructor:expr) => {
        $crate::udf_registry::private::inventory::submit! {
            $crate::udf_registry::AggregateUdfEntry {
                name: $name,
                build: $constructor,
            }
        }
        $crate::udf_registry::private::inventory::submit! {
            $crate::udf_registry::private::TaskEntry {
                task_name: concat!("sql_udaf::", $name),
                body_hash: $crate::udf_registry::body_hash($name, stringify!($constructor)),
                handler: $crate::udf_registry::not_callable,
            }
        }
    };
}

/// Register a window UDF under `name`. Same contract as [`register_scalar_udf!`], with a
/// constructor of type `fn() -> WindowUDF`.
#[macro_export]
macro_rules! register_window_udf {
    ($name:literal, $constructor:expr) => {
        $crate::udf_registry::private::inventory::submit! {
            $crate::udf_registry::WindowUdfEntry {
                name: $name,
                build: $constructor,
            }
        }
        $crate::udf_registry::private::inventory::submit! {
            $crate::udf_registry::private::TaskEntry {
                task_name: concat!("sql_udwf::", $name),
                body_hash: $crate::udf_registry::body_hash($name, stringify!($constructor)),
                handler: $crate::udf_registry::not_callable,
            }
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hash_parts() {
        assert_ne!(body_hash("ab", "c"), body_hash("a", "bc"));
    }

    #[test]
    fn test_hash_nonzero() {
        assert_ne!(body_hash("", ""), 0);
    }

    #[test]
    fn test_unknown_name() {
        assert!(matches!(
            lookup_scalar_udf("no_such_udf"),
            Err(UdfError::Unknown {
                kind: UdfKind::Scalar,
                ..
            })
        ));
    }

    #[test]
    fn test_unknown_aggregate() {
        assert!(matches!(
            lookup_aggregate_udf("no_such_udaf"),
            Err(UdfError::Unknown {
                kind: UdfKind::Aggregate,
                ..
            })
        ));
    }
}
