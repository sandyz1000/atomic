//! Compile-time registry of scalar UDFs that distributed plans may name.
//!
//! A plan never carries a UDF's code. It carries the UDF's name, and each process resolves the
//! name through this registry, so the function a worker runs is the one linked into its own
//! binary. Every registration also submits a `TaskEntry` named `sql_udf::<name>`, which puts
//! the UDF into the task registry and therefore into `REGISTRY_FINGERPRINT`: a worker whose
//! binary lacks the UDF, or has a different constructor for it, advertises another fingerprint
//! and is refused at registration.
//!
//! ```ignore
//! use atomic_sql::register_scalar_udf;
//!
//! register_scalar_udf!("double_it", || double_it_udf());
//! ```

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::ScalarUDF;

#[doc(hidden)]
pub mod private {
    pub use atomic_compute::registry::TaskEntry;
    pub use inventory;
}

/// Prefix of the task-registry name every registered UDF is submitted under; the macro spells
/// the same literal.
pub const UDF_TASK_PREFIX: &str = "sql_udf::";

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

inventory::collect!(ScalarUdfEntry);

/// Why a UDF name could not be resolved.
#[derive(Debug, thiserror::Error)]
pub enum UdfError {
    /// The plan names a UDF this binary does not register.
    #[error(
        "scalar UDF '{name}' is not registered in this binary; register it with \
         register_scalar_udf! in the driver and worker binary"
    )]
    Unknown { name: String },

    /// Two registrations share one name but not one constructor.
    #[error("scalar UDF '{name}' is registered more than once with different constructors")]
    Duplicate { name: String },

    /// The constructor builds a UDF under another name than the one it was registered with.
    #[error("scalar UDF registered as '{registered}' builds a UDF named '{actual}'")]
    NameMismatch { registered: String, actual: String },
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

/// `None` marks a name registered twice with different constructors.
static UDFS: LazyLock<HashMap<&'static str, Option<&'static ScalarUdfEntry>>> =
    LazyLock::new(|| {
        let mut map: HashMap<&'static str, Option<&'static ScalarUdfEntry>> = HashMap::new();
        for entry in inventory::iter::<ScalarUdfEntry> {
            match map.get(entry.name) {
                Some(Some(existing)) if existing.build as usize != entry.build as usize => {
                    map.insert(entry.name, None);
                }
                Some(_) => {}
                None => {
                    map.insert(entry.name, Some(entry));
                }
            }
        }
        map
    });

/// Names of every registered scalar UDF, sorted.
pub fn registered_udf_names() -> Vec<&'static str> {
    let mut names: Vec<_> = UDFS.keys().copied().collect();
    names.sort_unstable();
    names
}

/// Build the UDF registered as `name`.
pub fn lookup_scalar_udf(name: &str) -> Result<Arc<ScalarUDF>, UdfError> {
    let entry = match UDFS.get(name) {
        Some(Some(entry)) => entry,
        Some(None) => {
            return Err(UdfError::Duplicate {
                name: name.to_string(),
            });
        }
        None => {
            return Err(UdfError::Unknown {
                name: name.to_string(),
            });
        }
    };
    let udf = entry.build();
    if udf.name() != entry.name {
        return Err(UdfError::NameMismatch {
            registered: entry.name.to_string(),
            actual: udf.name().to_string(),
        });
    }
    Ok(Arc::new(udf))
}

/// Register every UDF of this binary's registry on `session`, so SQL can call them by name.
pub fn register_scalar_udfs(session: &SessionContext) -> Result<(), UdfError> {
    for name in registered_udf_names() {
        session.register_udf(lookup_scalar_udf(name)?.as_ref().clone());
    }
    Ok(())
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
            Err(UdfError::Unknown { .. })
        ));
    }
}
