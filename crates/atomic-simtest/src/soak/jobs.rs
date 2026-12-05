//! The stream of pipelines a soak runs, and the replay files written for failures.

use std::path::{Path, PathBuf};

use proptest::strategy::{Strategy, ValueTree};
use proptest::test_runner::{Config, RngAlgorithm, TestRng, TestRunner};
use serde::{Deserialize, Serialize};

use crate::fault_script::splitmix64;
use crate::pipeline_gen::{Case, Outcome, coverage_cases, strategy};

/// Every `COVERAGE_EVERY`th job is one of the fixed `_task`-then-narrow cases; the rest are
/// random.
const COVERAGE_EVERY: u64 = 4;

/// Deterministic source of cases: job `i` of seed `s` is always the same case.
pub struct CaseSource {
    seed: u64,
    coverage: Vec<Case>,
}

impl CaseSource {
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            coverage: coverage_cases()
                .into_iter()
                .map(|(_, _, case)| case)
                .collect(),
        }
    }

    pub fn case(&self, index: u64) -> Case {
        if index % COVERAGE_EVERY == COVERAGE_EVERY - 1 && !self.coverage.is_empty() {
            let slot = (index / COVERAGE_EVERY) as usize % self.coverage.len();
            return self.coverage[slot].clone();
        }
        self.random(index)
    }

    fn random(&self, index: u64) -> Case {
        let mixed = splitmix64(self.seed ^ index.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let bytes: Vec<u8> = (0..4)
            .flat_map(|lane| splitmix64(mixed.wrapping_add(lane)).to_le_bytes())
            .collect();
        let mut runner = TestRunner::new_with_rng(
            Config {
                failure_persistence: None,
                ..Config::default()
            },
            TestRng::from_seed(RngAlgorithm::ChaCha, &bytes),
        );
        match strategy::case().new_tree(&mut runner) {
            Ok(tree) => tree.current(),
            // The generator has no filters, so this is unreachable in practice; fall back to
            // a fixed case rather than stopping a long run.
            Err(_) => self.coverage[0].clone(),
        }
    }
}

/// Everything needed to rerun a failing job with `soak --replay`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplayFile {
    pub soak_seed: u64,
    pub job_index: u64,
    pub failure: String,
    pub message: String,
    pub workers: usize,
    pub elapsed_secs: f64,
    /// Faults in effect or recently ended when the job ran.
    pub faults: Vec<String>,
    pub case: Case,
    /// What the oracle expects, in `Debug` form, for reading.
    pub expected: String,
    /// What the engine returned, when it returned a result.
    pub actual: Option<Outcome>,
}

/// Errors reading or writing a replay file.
#[derive(Debug, thiserror::Error)]
pub enum ReplayError {
    #[error("replay file {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("replay file {path} is not valid: {source}")]
    Parse {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
}

impl ReplayFile {
    /// Writes the file into `dir` and returns its path.
    ///
    /// # Errors
    ///
    /// [`ReplayError`] when the directory or file cannot be written.
    pub fn write(&self, dir: &Path) -> Result<PathBuf, ReplayError> {
        let path = dir.join(format!(
            "replay-{}-job{}-seed{}.json",
            self.failure, self.job_index, self.soak_seed
        ));
        let io = |source| ReplayError::Io {
            path: path.clone(),
            source,
        };
        std::fs::create_dir_all(dir).map_err(io)?;
        let text = serde_json::to_string_pretty(self).map_err(|source| ReplayError::Parse {
            path: path.clone(),
            source,
        })?;
        std::fs::write(&path, text).map_err(io)?;
        Ok(path)
    }

    /// Reads a file written by [`write`](Self::write).
    ///
    /// # Errors
    ///
    /// [`ReplayError`] when the file is missing or not a replay file.
    pub fn read(path: &Path) -> Result<Self, ReplayError> {
        let text = std::fs::read_to_string(path).map_err(|source| ReplayError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        serde_json::from_str(&text).map_err(|source| ReplayError::Parse {
            path: path.to_path_buf(),
            source,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_case_deterministic() {
        let source = CaseSource::new(1234);
        for index in 0..12 {
            assert_eq!(source.case(index), CaseSource::new(1234).case(index));
        }
    }

    #[test]
    fn test_seeds_differ() {
        let a = CaseSource::new(1);
        let b = CaseSource::new(2);
        assert!((0..8).any(|i| a.case(i) != b.case(i)));
    }

    #[test]
    fn test_coverage_rotates() {
        let source = CaseSource::new(5);
        assert_eq!(source.case(3), source.coverage[0]);
        assert_eq!(source.case(7), source.coverage[1 % source.coverage.len()]);
    }

    #[test]
    fn test_replay_round_trip() {
        let source = CaseSource::new(77);
        let file = ReplayFile {
            soak_seed: 77,
            job_index: 9,
            failure: "wrong_result".to_string(),
            message: "expected 1, got 2".to_string(),
            workers: 3,
            elapsed_secs: 12.5,
            faults: vec!["kill_restart [1]".to_string()],
            case: source.case(9),
            expected: "Count(3)".to_string(),
            actual: Some(Outcome::Count(4)),
        };
        let dir = tempfile::tempdir().expect("temp dir");
        let path = file.write(dir.path()).expect("write");
        assert_eq!(ReplayFile::read(&path).expect("read"), file);
    }

    #[test]
    fn test_replay_missing() {
        assert!(matches!(
            ReplayFile::read(Path::new("/nonexistent/replay.json")),
            Err(ReplayError::Io { .. })
        ));
    }
}
