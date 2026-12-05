//! Tells a failure of this process's own resources apart from a failure of a peer.
//!
//! A connect that fails with `EADDRNOTAVAIL` (no free ephemeral port), `EMFILE`/`ENFILE` (no
//! free descriptor) or `ENOBUFS` says nothing about the machine on the other end: the peer
//! may be perfectly healthy. Callers that keep a per-peer failure count must not charge
//! such errors to the peer, and should back off and retry with [`Backoff`] instead.

use std::io;
use std::time::Duration;

/// `true` when `err` means this process (or its host) ran out of a local resource rather
/// than that the peer failed.
pub fn is_local_resource_error(err: &io::Error) -> bool {
    if err.kind() == io::ErrorKind::AddrNotAvailable {
        return true;
    }
    #[cfg(unix)]
    if let Some(code) = err.raw_os_error() {
        return matches!(
            code,
            libc::EADDRNOTAVAIL | libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM
        );
    }
    false
}

/// `true` when `err`, or any error in its source chain, is a local resource error.
pub fn chain_has_local_resource_error(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(err);
    while let Some(e) = current {
        if e.downcast_ref::<io::Error>()
            .is_some_and(is_local_resource_error)
        {
            return true;
        }
        current = e.source();
    }
    false
}

/// Bounded exponential backoff for retrying after a local resource error.
///
/// Sockets held in `TIME_WAIT` free up on a timescale of seconds, so the default schedule
/// starts short and caps at [`Backoff::MAX_DELAY`]; after [`Backoff::MAX_ATTEMPTS`] waits the
/// caller should give up and surface the exhaustion.
#[derive(Debug, Clone, Copy)]
pub struct Backoff {
    attempt: u32,
    max_attempts: u32,
    base: Duration,
    max_delay: Duration,
}

impl Default for Backoff {
    fn default() -> Self {
        Self::with_limits(Self::MAX_ATTEMPTS, Self::BASE, Self::MAX_DELAY)
    }
}

impl Backoff {
    pub const MAX_ATTEMPTS: u32 = 12;
    pub const MAX_DELAY: Duration = Duration::from_secs(2);
    const BASE: Duration = Duration::from_millis(50);

    pub fn new() -> Self {
        Self::default()
    }

    /// A schedule of at most `max_attempts` waits, doubling from `base` up to `max_delay`.
    pub fn with_limits(max_attempts: u32, base: Duration, max_delay: Duration) -> Self {
        Self {
            attempt: 0,
            max_attempts,
            base,
            max_delay,
        }
    }

    /// The next wait, or `None` once the budget is spent.
    pub fn next_delay(&mut self) -> Option<Duration> {
        if self.attempt >= self.max_attempts {
            return None;
        }
        let delay = self
            .base
            .saturating_mul(1 << self.attempt.min(10))
            .min(self.max_delay);
        self.attempt += 1;
        Some(delay)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_addr_unavailable() {
        let err = io::Error::from(io::ErrorKind::AddrNotAvailable);
        assert!(is_local_resource_error(&err));
    }

    #[cfg(unix)]
    #[test]
    fn test_raw_codes() {
        for code in [
            libc::EMFILE,
            libc::ENFILE,
            libc::ENOBUFS,
            libc::EADDRNOTAVAIL,
        ] {
            assert!(is_local_resource_error(&io::Error::from_raw_os_error(code)));
        }
    }

    #[cfg(unix)]
    #[test]
    fn test_peer_errors_excluded() {
        for code in [libc::ECONNREFUSED, libc::ECONNRESET, libc::ETIMEDOUT] {
            assert!(!is_local_resource_error(&io::Error::from_raw_os_error(
                code
            )));
        }
    }

    #[test]
    fn test_chain_found() {
        #[derive(Debug, thiserror::Error)]
        #[error("wrapped")]
        struct Wrapped(#[source] io::Error);
        let err = Wrapped(io::Error::from(io::ErrorKind::AddrNotAvailable));
        assert!(chain_has_local_resource_error(&err));
    }

    #[test]
    fn test_backoff_bounded() {
        let mut backoff = Backoff::new();
        let delays: Vec<_> = std::iter::from_fn(|| backoff.next_delay()).collect();
        assert_eq!(delays.len(), Backoff::MAX_ATTEMPTS as usize);
        assert!(delays.iter().all(|d| *d <= Backoff::MAX_DELAY));
        assert!(delays.windows(2).all(|w| w[0] <= w[1]));
    }
}
