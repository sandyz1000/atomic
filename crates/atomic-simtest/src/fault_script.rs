//! Seeded fault plans and seed reporting.
//!
//! A [`FaultScript`] answers one question: "at event `i` of kind `k`, which fault, if any,
//! applies?". The answer depends only on the seed and the script's settings, so replaying
//! a seed replays the fault schedule exactly.

use std::collections::BTreeMap;
use std::time::Duration;

/// Name of the environment variable that carries a replay seed.
pub const SEED_ENV_VAR: &str = "ATOMIC_SIM_SEED";

/// Failure to read a seed.
#[derive(Debug, thiserror::Error)]
pub enum SimSeedError {
    #[error("{SEED_ENV_VAR} must be an unsigned 64-bit integer, got {0:?}")]
    Invalid(String),
}

/// The single seed every random choice in a simulated run derives from.
///
/// ```
/// use atomic_simtest::SimSeed;
///
/// let seed = SimSeed::parse("42").expect("valid seed");
/// assert_eq!(seed.value(), 42);
/// assert_eq!(seed.replay_line(), "ATOMIC_SIM_SEED=42");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimSeed(u64);

impl SimSeed {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub fn value(self) -> u64 {
        self.0
    }

    /// Parses a decimal seed.
    pub fn parse(text: &str) -> Result<Self, SimSeedError> {
        text.trim()
            .parse()
            .map(Self)
            .map_err(|_| SimSeedError::Invalid(text.to_string()))
    }

    /// Reads `ATOMIC_SIM_SEED`, or draws a fresh seed from the clock when it is unset.
    ///
    /// Pair it with [`SimSeed::report_on_failure`] so a failing run prints the seed.
    ///
    /// # Panics
    ///
    /// Panics when the variable is set but is not an unsigned integer: silently ignoring
    /// a replay seed would hide the failure the caller is trying to reproduce.
    pub fn from_env() -> Self {
        Self::replay_seed().unwrap_or_else(Self::from_clock)
    }

    /// Reads `ATOMIC_SIM_SEED`, falling back to `default` so a test is fixed unless the
    /// variable overrides it.
    ///
    /// # Panics
    ///
    /// Panics when the variable is set but malformed.
    pub fn from_env_or(default: u64) -> Self {
        Self::replay_seed().unwrap_or(Self(default))
    }

    fn replay_seed() -> Option<Self> {
        let text = std::env::var(SEED_ENV_VAR).ok()?;
        Some(Self::parse(&text).expect("invalid replay seed"))
    }

    fn from_clock() -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        Self(splitmix64(nanos))
    }

    /// The line a failing run prints so the failure can be replayed.
    pub fn replay_line(self) -> String {
        format!("{SEED_ENV_VAR}={}", self.0)
    }

    /// Returns a guard that prints [`replay_line`](Self::replay_line) to stderr if the
    /// test panics while the guard is alive.
    ///
    /// ```
    /// use atomic_simtest::SimSeed;
    ///
    /// let seed = SimSeed::new(7);
    /// let _report = seed.report_on_failure();
    /// // ... run the simulation; a panic here prints `ATOMIC_SIM_SEED=7`.
    /// ```
    pub fn report_on_failure(self) -> SeedReport {
        SeedReport { seed: self }
    }
}

/// Prints the replay line when dropped during a panic. See [`SimSeed::report_on_failure`].
#[derive(Debug)]
pub struct SeedReport {
    seed: SimSeed,
}

impl Drop for SeedReport {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}", self.seed.replay_line());
        }
    }
}

/// What kind of event a fault attaches to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum EventKind {
    /// A frame travelling from the client toward the target.
    Request,
    /// A frame travelling from the target back to the client.
    Response,
}

/// A fault applied to one transport frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// Hold the frame for this long, then forward it intact.
    Delay(Duration),
    /// Close the connection without forwarding the frame.
    DropConnection,
    /// Forward only the first `keep` bytes (clamped to leave at least one byte missing),
    /// then close the connection.
    Truncate { keep: usize },
    /// Forward the frame twice.
    Duplicate,
    /// XOR the byte at `offset % frame_len` with `xor`, then forward.
    Corrupt { offset: usize, xor: u8 },
}

/// Which fault variants a seeded script may draw.
const SEEDED_FAULT_VARIANTS: u64 = 5;

/// A deterministic mapping from `(kind, event index)` to an optional [`Fault`].
///
/// Explicit entries added with [`with_fault_at`](Self::with_fault_at) win; every other
/// event draws from the seed with probability `fault_per_mille / 1000`.
///
/// ```
/// use atomic_simtest::{EventKind, FaultScript, SimSeed};
///
/// let a = FaultScript::from_seed(SimSeed::new(9)).with_fault_per_mille(500);
/// let b = FaultScript::from_seed(SimSeed::new(9)).with_fault_per_mille(500);
/// for i in 0..100 {
///     assert_eq!(
///         a.fault_for(EventKind::Response, i),
///         b.fault_for(EventKind::Response, i),
///     );
/// }
/// ```
#[derive(Debug, Clone)]
pub struct FaultScript {
    seed: SimSeed,
    fault_per_mille: u16,
    max_delay: Duration,
    explicit: BTreeMap<(EventKind, u64), Fault>,
}

impl FaultScript {
    /// A script that never injects a fault: the proxy forwards every frame cleanly.
    pub fn none() -> Self {
        Self::from_seed(SimSeed::new(0))
    }

    /// A seeded script. It injects no random faults until a rate is set with
    /// [`with_fault_per_mille`](Self::with_fault_per_mille).
    pub fn from_seed(seed: SimSeed) -> Self {
        Self {
            seed,
            fault_per_mille: 0,
            max_delay: Duration::from_millis(500),
            explicit: BTreeMap::new(),
        }
    }

    /// Probability, in thousandths, that an event without an explicit entry gets a
    /// seeded fault. Values above 1000 are treated as 1000.
    pub fn with_fault_per_mille(mut self, per_mille: u16) -> Self {
        self.fault_per_mille = per_mille.min(1000);
        self
    }

    /// Upper bound for seeded [`Fault::Delay`] values.
    pub fn with_max_delay(mut self, max_delay: Duration) -> Self {
        self.max_delay = max_delay;
        self
    }

    /// Pins `fault` to event `index` of `kind`, overriding the seeded draw.
    pub fn with_fault_at(mut self, kind: EventKind, index: u64, fault: Fault) -> Self {
        self.explicit.insert((kind, index), fault);
        self
    }

    pub fn seed(&self) -> SimSeed {
        self.seed
    }

    /// The fault for event `index` of `kind`, or `None` to forward the frame untouched.
    pub fn fault_for(&self, kind: EventKind, index: u64) -> Option<Fault> {
        if let Some(fault) = self.explicit.get(&(kind, index)) {
            return Some(*fault);
        }
        if self.fault_per_mille == 0 {
            return None;
        }
        let kind_salt = match kind {
            EventKind::Request => 0x9E37_79B9_7F4A_7C15,
            EventKind::Response => 0xC2B2_AE3D_27D4_EB4F,
        };
        let mut state = self.seed.0 ^ kind_salt ^ index.wrapping_mul(0xD6E8_FEB8_6659_FD93);
        let mut next = move || {
            state = splitmix64(state);
            state
        };

        if next() % 1000 >= u64::from(self.fault_per_mille) {
            return None;
        }
        let fault = match next() % SEEDED_FAULT_VARIANTS {
            0 => {
                let max_ms = self.max_delay.as_millis().max(1) as u64;
                Fault::Delay(Duration::from_millis(next() % (max_ms + 1)))
            }
            1 => Fault::DropConnection,
            2 => Fault::Truncate {
                keep: (next() % 64) as usize,
            },
            3 => Fault::Duplicate,
            _ => Fault::Corrupt {
                offset: (next() % 4096) as usize,
                xor: (next() % 255) as u8 + 1,
            },
        };
        Some(fault)
    }
}

/// SplitMix64: a small, well-distributed 64-bit mixer (Steele et al.). Stateless use
/// here is deliberate: hashing `(seed, kind, index)` avoids any shared mutable PRNG, so
/// the answer for one event never depends on how many other events were asked about.
pub(crate) fn splitmix64(state: u64) -> u64 {
    let mut z = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schedule(script: &FaultScript) -> Vec<Option<Fault>> {
        (0..200)
            .flat_map(|i| {
                [
                    script.fault_for(EventKind::Request, i),
                    script.fault_for(EventKind::Response, i),
                ]
            })
            .collect()
    }

    #[test]
    fn test_same_seed_same_script() {
        let a = FaultScript::from_seed(SimSeed::new(1234)).with_fault_per_mille(300);
        let b = FaultScript::from_seed(SimSeed::new(1234)).with_fault_per_mille(300);
        assert_eq!(schedule(&a), schedule(&b));
    }

    #[test]
    fn test_other_seed_differs() {
        let a = FaultScript::from_seed(SimSeed::new(1)).with_fault_per_mille(300);
        let b = FaultScript::from_seed(SimSeed::new(2)).with_fault_per_mille(300);
        assert_ne!(schedule(&a), schedule(&b));
    }

    #[test]
    fn test_zero_rate_clean() {
        let script = FaultScript::from_seed(SimSeed::new(5));
        assert!(schedule(&script).iter().all(Option::is_none));
    }

    #[test]
    fn test_full_rate_faults() {
        let script = FaultScript::from_seed(SimSeed::new(5)).with_fault_per_mille(1000);
        assert!(schedule(&script).iter().all(Option::is_some));
    }

    #[test]
    fn test_all_variants_drawn() {
        let script = FaultScript::from_seed(SimSeed::new(77)).with_fault_per_mille(1000);
        let faults: Vec<Fault> = schedule(&script).into_iter().flatten().collect();
        assert!(faults.iter().any(|f| matches!(f, Fault::Delay(_))));
        assert!(faults.iter().any(|f| matches!(f, Fault::DropConnection)));
        assert!(faults.iter().any(|f| matches!(f, Fault::Truncate { .. })));
        assert!(faults.iter().any(|f| matches!(f, Fault::Duplicate)));
        assert!(faults.iter().any(|f| matches!(f, Fault::Corrupt { .. })));
    }

    #[test]
    fn test_delay_bounded() {
        let script = FaultScript::from_seed(SimSeed::new(3))
            .with_fault_per_mille(1000)
            .with_max_delay(Duration::from_millis(20));
        for fault in schedule(&script).into_iter().flatten() {
            if let Fault::Delay(d) = fault {
                assert!(d <= Duration::from_millis(20));
            }
        }
    }

    #[test]
    fn test_explicit_wins() {
        let script = FaultScript::from_seed(SimSeed::new(5))
            .with_fault_per_mille(1000)
            .with_fault_at(EventKind::Response, 2, Fault::Duplicate);
        assert_eq!(
            script.fault_for(EventKind::Response, 2),
            Some(Fault::Duplicate)
        );
    }

    #[test]
    fn test_seed_parse() {
        assert_eq!(SimSeed::parse(" 99 ").expect("valid").value(), 99);
        assert!(SimSeed::parse("nope").is_err());
    }

    #[test]
    fn test_replay_line() {
        assert_eq!(SimSeed::new(31337).replay_line(), "ATOMIC_SIM_SEED=31337");
    }
}
