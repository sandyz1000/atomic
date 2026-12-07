//! Counters of shuffle data that this process decodes or encodes itself.
//!
//! A shuffle stage that runs on workers moves its data between workers over the shuffle
//! servers; the driver only sees control messages. Whenever the driver instead reads a
//! bucket, re-encodes rows that came out of a shuffle, or decodes a stage's result so that a
//! later stage can start from it, that data passed through the driver. These counters make
//! the difference observable: a job whose shuffles all run on workers leaves them at zero
//! on the driver, whatever its length.
//!
//! The counters are process-wide and cheap (two relaxed atomics). Take a [`snapshot`] before
//! and after a job and compare with [`ShuffleTraffic::since`]. They count the bytes of
//! shuffle-derived data only: source rows a driver encodes from `parallelize`, and the final
//! result of an action, are not shuffle data and are not counted.

use std::sync::atomic::{AtomicU64, Ordering};

static DECODED: AtomicU64 = AtomicU64::new(0);
static ENCODED: AtomicU64 = AtomicU64::new(0);
static SAMPLED: AtomicU64 = AtomicU64::new(0);

/// Bytes of shuffle data a process decoded and encoded.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShuffleTraffic {
    /// Bytes read from shuffle buckets or from the result of an intermediate stage.
    pub decoded: u64,
    /// Bytes of rows derived from a shuffle that were encoded to feed a later stage.
    pub encoded: u64,
    /// Bytes of sampled keys workers sent the driver to size a range partitioner. A sample
    /// is control metadata, a few keys per partition, not shuffle data, and is not part of
    /// [`total`](Self::total).
    pub sampled: u64,
}

impl ShuffleTraffic {
    /// The traffic recorded after `earlier` was taken.
    pub fn since(self, earlier: ShuffleTraffic) -> ShuffleTraffic {
        ShuffleTraffic {
            decoded: self.decoded.saturating_sub(earlier.decoded),
            encoded: self.encoded.saturating_sub(earlier.encoded),
            sampled: self.sampled.saturating_sub(earlier.sampled),
        }
    }

    /// Decoded plus encoded bytes.
    pub fn total(self) -> u64 {
        self.decoded + self.encoded
    }
}

/// The counters as they stand now.
pub fn snapshot() -> ShuffleTraffic {
    ShuffleTraffic {
        decoded: DECODED.load(Ordering::Relaxed),
        encoded: ENCODED.load(Ordering::Relaxed),
        sampled: SAMPLED.load(Ordering::Relaxed),
    }
}

/// Records `bytes` of shuffle data decoded by this process.
pub fn record_decoded(bytes: usize) {
    DECODED.fetch_add(bytes as u64, Ordering::Relaxed);
}

/// Records `bytes` of shuffle-derived rows encoded by this process for a later stage.
pub fn record_encoded(bytes: usize) {
    ENCODED.fetch_add(bytes as u64, Ordering::Relaxed);
}

/// Records `bytes` of sampled keys a worker returned for a range partitioner.
pub fn record_sampled(bytes: usize) {
    SAMPLED.fetch_add(bytes as u64, Ordering::Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_since_delta() {
        let before = snapshot();
        record_decoded(10);
        record_encoded(4);
        let delta = snapshot().since(before);
        assert!(delta.decoded >= 10 && delta.encoded >= 4);
    }

    #[test]
    fn test_total_sums() {
        let traffic = ShuffleTraffic {
            decoded: 3,
            encoded: 4,
            sampled: 100,
        };
        assert_eq!(traffic.total(), 7);
    }
}
