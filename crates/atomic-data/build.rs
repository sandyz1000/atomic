//! Records the DataFusion version this build resolved, for the worker handshake.
//!
//! `atomic-data` does not depend on DataFusion, but workers and the driver must plan and
//! exchange Arrow IPC with the same release. The resolved version is read from the workspace
//! `Cargo.lock`; a build outside a workspace records `unknown`.

use std::fs;
use std::path::Path;

fn locked_version(lock: &str, package: &str) -> Option<String> {
    let mut lines = lock.lines();
    while let Some(line) = lines.next() {
        if line.trim() == format!("name = \"{package}\"") {
            let version = lines.next()?.trim().strip_prefix("version = \"")?;
            return Some(version.trim_end_matches('"').to_string());
        }
    }
    None
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR").unwrap_or_default();
    let lock = Path::new(&manifest_dir)
        .ancestors()
        .map(|dir| dir.join("Cargo.lock"))
        .find(|candidate| candidate.is_file());
    let version = lock.as_ref().and_then(|path| {
        println!("cargo:rerun-if-changed={}", path.display());
        locked_version(&fs::read_to_string(path).ok()?, "datafusion")
    });
    println!(
        "cargo:rustc-env=ATOMIC_DATAFUSION_VERSION={}",
        version.unwrap_or_else(|| "unknown".to_string())
    );
}
