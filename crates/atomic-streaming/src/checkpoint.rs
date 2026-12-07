use atomic_data::distributed::{WireDecode, WireEncode};
use std::fs;
use std::io;
use std::path::Path;

/// Serializable checkpoint state for a streaming application.
///
/// A checkpoint records **batch timing only**: when it was taken, the batch duration and
/// the last batch whose jobs all completed. It does not persist DStream operator state
/// such as `update_state_by_key` / `map_with_state` values or windowed batch history, whose
/// state types and update closures are arbitrary and cannot be serialized. After a restart
/// those operators begin empty; keep durable aggregates in the structured-streaming
/// engine, whose checkpoints carry state, source offsets and the watermark.
#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Checkpoint {
    /// The batch time at which this checkpoint was taken (ms since UNIX epoch).
    pub checkpoint_time_ms: u64,
    /// Batch duration in milliseconds.
    pub batch_duration_ms: u64,
    /// Path to the checkpoint directory.
    pub checkpoint_dir: String,
    /// The last batch time for which all jobs completed successfully.
    pub last_completed_batch_time_ms: Option<u64>,
}

impl Checkpoint {
    /// Whether a checkpoint carries DStream operator state. It does not: see the type docs.
    pub const PERSISTS_OPERATOR_STATE: bool = false;

    pub fn new(
        checkpoint_time_ms: u64,
        batch_duration_ms: u64,
        checkpoint_dir: impl Into<String>,
        last_completed_batch_time_ms: Option<u64>,
    ) -> Self {
        Checkpoint {
            checkpoint_time_ms,
            batch_duration_ms,
            checkpoint_dir: checkpoint_dir.into(),
            last_completed_batch_time_ms,
        }
    }

    pub fn write(&self, dir: &Path) -> io::Result<()> {
        fs::create_dir_all(dir)?;
        let filename = format!("checkpoint-{}", self.checkpoint_time_ms);
        let final_path = dir.join(&filename);
        let tmp_path = dir.join(format!("{}.tmp", filename));

        let bytes = self
            .encode_wire()
            .map_err(|e| io::Error::other(e.to_string()))?;

        fs::write(&tmp_path, &bytes)?;
        fs::rename(&tmp_path, &final_path)?;
        log::debug!("Wrote checkpoint to {:?}", final_path);
        Ok(())
    }

    pub fn read_latest(dir: &Path) -> io::Result<Option<Self>> {
        if !dir.exists() {
            return Ok(None);
        }
        let mut entries: Vec<_> = fs::read_dir(dir)?
            .filter_map(|e| e.ok())
            .filter(|e| {
                let name = e.file_name();
                let name = name.to_string_lossy();
                name.starts_with("checkpoint-") && !name.ends_with(".tmp")
            })
            .collect();
        entries.sort_by_key(|e| e.file_name());
        let latest = match entries.last() {
            Some(e) => e.path(),
            None => return Ok(None),
        };
        let bytes = fs::read(&latest)?;
        let cp = Self::decode_wire(&bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        log::info!(
            "Loaded checkpoint from {:?} (time={}ms)",
            latest,
            cp.checkpoint_time_ms
        );
        Ok(Some(cp))
    }

    pub fn clean(dir: &Path, threshold_ms: u64) -> io::Result<()> {
        if !dir.exists() {
            return Ok(());
        }
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(ts_str) = name.strip_prefix("checkpoint-")
                && let Ok(ts) = ts_str.parse::<u64>()
                && ts < threshold_ms
            {
                let _ = fs::remove_file(entry.path());
            }
        }
        Ok(())
    }
}
