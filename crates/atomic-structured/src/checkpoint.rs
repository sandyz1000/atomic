//! Durable commit record for one query: the id of the last committed batch, the source
//! offsets after that batch, and the engine state, written as a single atomic file.
//!
//! A batch is committed exactly when this file names it. The file is replaced by
//! write-to-temp, fsync, rename, so a crash leaves either the previous record or the new
//! one, never a mixture. A damaged record (wrong length or checksum) is a
//! [`StructuredError::Checkpoint`], not an empty start: silently restarting from nothing
//! would re-emit or drop data.

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use atomic_data::distributed::{WireDecode, WireEncode};

use crate::crash_point::{CrashInjector, CrashPoint};
use crate::errors::{StructuredError, StructuredResult};

const FILE_NAME: &str = "commit.bin";
const MAGIC: &[u8; 8] = b"ATSCKPT1";
const HEADER_LEN: usize = 8 + 8 + 8;

/// What a checkpoint records about the last committed batch.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug, Clone, PartialEq, Eq)]
pub(crate) struct CommitRecord {
    pub batch_id: u64,
    /// Opaque source position after `batch_id`; `None` for sources that cannot report one.
    pub offsets: Option<Vec<u8>>,
    /// Engine-defined state bytes (empty for stateless engines).
    pub state: Vec<u8>,
}

/// Reads and atomically replaces a query's [`CommitRecord`] under one directory.
pub(crate) struct CheckpointStore {
    dir: PathBuf,
    crash: Option<Arc<CrashInjector>>,
}

fn checksum(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

fn io_err(what: &str, e: std::io::Error) -> StructuredError {
    StructuredError::Checkpoint(format!("{what}: {e}"))
}

impl CheckpointStore {
    pub(crate) fn new(dir: impl Into<PathBuf>, crash: Option<Arc<CrashInjector>>) -> Self {
        CheckpointStore {
            dir: dir.into(),
            crash,
        }
    }

    /// The last committed record, or `None` when no batch has committed yet.
    pub(crate) fn load(&self) -> StructuredResult<Option<CommitRecord>> {
        let path = self.dir.join(FILE_NAME);
        let bytes = match std::fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(io_err("read checkpoint", e)),
        };
        let corrupt = |why: &str| {
            StructuredError::Checkpoint(format!("corrupt checkpoint {}: {why}", path.display()))
        };
        if bytes.len() < HEADER_LEN || &bytes[..8] != MAGIC {
            return Err(corrupt("bad header"));
        }
        let len = u64::from_le_bytes(bytes[8..16].try_into().map_err(|_| corrupt("header"))?);
        let sum = u64::from_le_bytes(bytes[16..24].try_into().map_err(|_| corrupt("header"))?);
        let payload = &bytes[HEADER_LEN..];
        if payload.len() as u64 != len {
            return Err(corrupt("truncated payload"));
        }
        if checksum(payload) != sum {
            return Err(corrupt("checksum mismatch"));
        }
        CommitRecord::decode_wire(payload)
            .map(Some)
            .map_err(|e| corrupt(&e.to_string()))
    }

    /// Atomically make `record` the committed checkpoint.
    pub(crate) fn save(&self, record: &CommitRecord) -> StructuredResult<()> {
        std::fs::create_dir_all(&self.dir).map_err(|e| io_err("create checkpoint dir", e))?;
        let payload = record
            .encode_wire()
            .map_err(|e| StructuredError::Checkpoint(e.to_string()))?;
        let mut bytes = Vec::with_capacity(HEADER_LEN + payload.len());
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&checksum(&payload).to_le_bytes());
        bytes.extend_from_slice(&payload);

        let tmp = self.dir.join(format!("{FILE_NAME}.tmp"));
        let mut file = std::fs::File::create(&tmp).map_err(|e| io_err("create temp", e))?;
        if let Some(crash) = &self.crash
            && crash.fires(CrashPoint::TruncatedCheckpoint)
        {
            file.write_all(&bytes[..bytes.len() / 2])
                .map_err(|e| io_err("write temp", e))?;
            return Err(StructuredError::InjectedCrash(
                CrashPoint::TruncatedCheckpoint,
            ));
        }
        file.write_all(&bytes)
            .map_err(|e| io_err("write temp", e))?;
        file.sync_all().map_err(|e| io_err("sync temp", e))?;
        std::fs::rename(&tmp, self.dir.join(FILE_NAME)).map_err(|e| io_err("rename", e))?;
        // Persist the rename itself; not every platform allows opening a directory.
        if let Ok(d) = std::fs::File::open(&self.dir) {
            let _ = d.sync_all();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(batch_id: u64) -> CommitRecord {
        CommitRecord {
            batch_id,
            offsets: Some(vec![1, 2, 3]),
            state: vec![9; 40],
        }
    }

    #[test]
    fn test_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let store = CheckpointStore::new(dir.path(), None);
        assert_eq!(store.load().unwrap(), None);
        store.save(&record(4)).unwrap();
        assert_eq!(store.load().unwrap(), Some(record(4)));
    }

    #[test]
    fn test_truncated_final() {
        let dir = tempfile::tempdir().unwrap();
        let store = CheckpointStore::new(dir.path(), None);
        store.save(&record(1)).unwrap();
        let path = dir.path().join(FILE_NAME);
        let bytes = std::fs::read(&path).unwrap();
        std::fs::write(&path, &bytes[..bytes.len() - 5]).unwrap();
        assert!(matches!(store.load(), Err(StructuredError::Checkpoint(_))));
    }

    #[test]
    fn test_flipped_byte() {
        let dir = tempfile::tempdir().unwrap();
        let store = CheckpointStore::new(dir.path(), None);
        store.save(&record(1)).unwrap();
        let path = dir.path().join(FILE_NAME);
        let mut bytes = std::fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();
        assert!(matches!(store.load(), Err(StructuredError::Checkpoint(_))));
    }

    #[test]
    fn test_crash_keeps_previous() {
        let dir = tempfile::tempdir().unwrap();
        let crash = Arc::new(CrashInjector::at(CrashPoint::TruncatedCheckpoint));
        let store = CheckpointStore::new(dir.path(), Some(crash));
        store.save(&record(1)).unwrap_err();
        assert_eq!(store.load().unwrap(), None);
        store.save(&record(2)).unwrap();
        assert_eq!(store.load().unwrap(), Some(record(2)));
    }
}
