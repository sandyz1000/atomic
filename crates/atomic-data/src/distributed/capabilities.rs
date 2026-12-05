use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use super::{WIRE_SCHEMA_VERSION, WireVersion};

/// The platform and build a node runs on, advertised in [`WorkerCapabilities`].
///
/// The driver compares it with its own at registration, see
/// [`PlatformInfo::check_compatible`]. CPU architecture and operating system may differ between
/// nodes: bucket assignment and the wire layout do not depend on them. Everything else here
/// must match, because it changes the byte layout of the wire, the plan format or the Arrow IPC
/// format.
#[derive(
    Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize,
)]
pub struct PlatformInfo {
    /// `std::env::consts::ARCH`, for example `x86_64` or `aarch64`.
    pub target_arch: String,
    /// `std::env::consts::OS`, for example `linux` or `macos`.
    pub target_os: String,
    /// `little` or `big`.
    pub endian: String,
    /// Pointer width in bits.
    pub pointer_width: u16,
    /// Version of the `atomic` crates.
    pub atomic_version: String,
    /// DataFusion version the build resolved, or `unknown` outside a workspace build.
    pub datafusion_version: String,
    /// Arrow version the build resolved.
    pub arrow_version: String,
    /// Wire schema version, see [`WIRE_SCHEMA_VERSION`].
    pub wire_schema_version: u16,
}

impl PlatformInfo {
    /// The platform this build runs on.
    pub fn current() -> Self {
        Self {
            target_arch: std::env::consts::ARCH.to_string(),
            target_os: std::env::consts::OS.to_string(),
            endian: if cfg!(target_endian = "little") {
                "little"
            } else {
                "big"
            }
            .to_string(),
            pointer_width: usize::BITS as u16,
            atomic_version: env!("CARGO_PKG_VERSION").to_string(),
            datafusion_version: env!("ATOMIC_DATAFUSION_VERSION").to_string(),
            arrow_version: arrow::ARROW_VERSION.to_string(),
            wire_schema_version: WIRE_SCHEMA_VERSION,
        }
    }

    /// Whether a worker on `worker` can join a cluster whose driver is `self`.
    ///
    /// Endianness, pointer width, wire schema, `atomic` version, DataFusion version and Arrow
    /// version must be equal. `target_arch` and `target_os` are not compared.
    ///
    /// # Errors
    ///
    /// [`PlatformMismatch`] naming the first field that differs.
    pub fn check_compatible(&self, worker: &PlatformInfo) -> Result<(), PlatformMismatch> {
        let checks = [
            (PlatformField::Endian, &self.endian, &worker.endian),
            (
                PlatformField::PointerWidth,
                &self.pointer_width.to_string(),
                &worker.pointer_width.to_string(),
            ),
            (
                PlatformField::WireSchemaVersion,
                &self.wire_schema_version.to_string(),
                &worker.wire_schema_version.to_string(),
            ),
            (
                PlatformField::AtomicVersion,
                &self.atomic_version,
                &worker.atomic_version,
            ),
            (
                PlatformField::DatafusionVersion,
                &self.datafusion_version,
                &worker.datafusion_version,
            ),
            (
                PlatformField::ArrowVersion,
                &self.arrow_version,
                &worker.arrow_version,
            ),
        ];
        for (field, driver, worker) in checks {
            if driver != worker {
                return Err(PlatformMismatch {
                    field,
                    driver: driver.clone(),
                    worker: worker.clone(),
                });
            }
        }
        Ok(())
    }

    /// True when `worker` runs a different CPU architecture or operating system than `self`.
    pub fn differs_in_target(&self, worker: &PlatformInfo) -> bool {
        self.target_arch != worker.target_arch || self.target_os != worker.target_os
    }
}

impl Default for PlatformInfo {
    fn default() -> Self {
        Self::current()
    }
}

/// A [`PlatformInfo`] field that must match between the driver and a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlatformField {
    Endian,
    PointerWidth,
    WireSchemaVersion,
    AtomicVersion,
    DatafusionVersion,
    ArrowVersion,
}

impl std::fmt::Display for PlatformField {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Endian => "endian",
            Self::PointerWidth => "pointer_width",
            Self::WireSchemaVersion => "wire_schema_version",
            Self::AtomicVersion => "atomic_version",
            Self::DatafusionVersion => "datafusion_version",
            Self::ArrowVersion => "arrow_version",
        })
    }
}

/// A worker's platform differs from the driver's in a field that must match.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("platform field {field} differs: driver {driver}, worker {worker}")]
pub struct PlatformMismatch {
    pub field: PlatformField,
    pub driver: String,
    pub worker: String,
}

/// Advertised by a worker on the TCP handshake.
///
/// The driver reads this to decide whether the worker is compatible before
/// dispatching any tasks. See [`DistributedScheduler::register_worker`] for
/// the fingerprint and platform checks.
#[derive(
    Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize,
)]
pub struct WorkerCapabilities {
    #[rkyv(with = WireVersion)]
    pub version: u16,
    pub worker_id: String,
    pub max_tasks: u16,
    /// Op IDs registered in this worker's `TASK_REGISTRY`.
    /// Empty means "unknown / accept all" — used for backwards compatibility with old workers.
    pub registered_ops: Vec<String>,
    /// Port of the worker's ShuffleManager HTTP server. Used by the driver heartbeat
    /// to probe `GET /health`. `None` if the shuffle server is not yet started.
    pub shuffle_server_port: Option<u16>,
    /// FNV-1a fingerprint of all `(task_name, body_hash)` pairs in the worker's
    /// `TASK_REGISTRY`, sorted by task_name. The driver checks this against its own
    /// fingerprint at registration time; a mismatch means the binaries diverged.
    /// Zero means "unknown" (old worker) — driver logs a warning but allows it.
    pub registry_fingerprint: u64,
    /// The worker's platform and build. `None` means the worker did not say; the driver
    /// refuses it unless `allow_unversioned_workers` is set.
    #[serde(default)]
    pub platform: Option<PlatformInfo>,
}

impl WorkerCapabilities {
    /// Capabilities of a worker built from this source, advertising [`PlatformInfo::current`].
    pub fn new(worker_id: String, max_tasks: u16, registered_ops: Vec<String>) -> Self {
        Self {
            version: WIRE_SCHEMA_VERSION,
            worker_id,
            max_tasks,
            registered_ops,
            shuffle_server_port: None,
            registry_fingerprint: 0,
            platform: Some(PlatformInfo::current()),
        }
    }

    pub fn with_registry_fingerprint(mut self, fingerprint: u64) -> Self {
        self.registry_fingerprint = fingerprint;
        self
    }

    /// Advertise `platform` instead of the current one, or none at all.
    pub fn with_platform(mut self, platform: Option<PlatformInfo>) -> Self {
        self.platform = platform;
        self
    }
}
