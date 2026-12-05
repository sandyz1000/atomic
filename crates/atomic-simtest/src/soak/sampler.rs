//! Per-process resource readings: resident memory, open file descriptors, threads.
//!
//! Linux reads `/proc/<pid>`. macOS asks the kernel through `proc_pidinfo`. Both avoid
//! spawning `ps` or `lsof` every few seconds for every process. On any other unix the
//! sampler reports nothing and the soak says so at start-up.

use serde::Serialize;

/// One reading of one process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ProcStats {
    pub rss_kb: u64,
    pub fds: u64,
    pub threads: u64,
}

/// Whether [`sample`] can read processes on this platform.
pub const fn supported() -> bool {
    cfg!(any(target_os = "linux", target_os = "macos"))
}

/// Reads `pid`, or `None` when the process is gone or the platform is unsupported.
pub fn sample(pid: u32) -> Option<ProcStats> {
    platform::sample(pid)
}

/// Resident set size in KiB from the text of `/proc/<pid>/statm`: the second field is the
/// resident page count.
pub fn parse_statm_rss_kb(statm: &str, page_size: u64) -> Option<u64> {
    let pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    Some(pages * page_size / 1024)
}

/// Thread count from the text of `/proc/<pid>/status` (`Threads:\t12`).
pub fn parse_status_threads(status: &str) -> Option<u64> {
    status
        .lines()
        .find_map(|line| line.strip_prefix("Threads:"))?
        .trim()
        .parse()
        .ok()
}

#[cfg(target_os = "linux")]
mod platform {
    use super::{ProcStats, parse_statm_rss_kb, parse_status_threads};

    pub(super) fn sample(pid: u32) -> Option<ProcStats> {
        let dir = format!("/proc/{pid}");
        let statm = std::fs::read_to_string(format!("{dir}/statm")).ok()?;
        let status = std::fs::read_to_string(format!("{dir}/status")).ok()?;
        // SAFETY: `sysconf` takes an integer name and has no memory-safety preconditions.
        let page_size = u64::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).ok()?;
        Some(ProcStats {
            rss_kb: parse_statm_rss_kb(&statm, page_size)?,
            fds: std::fs::read_dir(format!("{dir}/fd")).ok()?.count() as u64,
            threads: parse_status_threads(&status)?,
        })
    }
}

#[cfg(target_os = "macos")]
mod platform {
    use std::ffi::c_void;
    use std::mem::size_of;

    use super::ProcStats;

    pub(super) fn sample(pid: u32) -> Option<ProcStats> {
        let pid = libc::c_int::try_from(pid).ok()?;
        let task = task_info(pid)?;
        Some(ProcStats {
            rss_kb: task.pti_resident_size / 1024,
            fds: open_fds(pid)?,
            threads: u64::try_from(task.pti_threadnum).ok()?,
        })
    }

    fn task_info(pid: libc::c_int) -> Option<libc::proc_taskinfo> {
        // SAFETY: `proc_taskinfo` is plain data for which all-zero is a valid value.
        let mut info: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
        let size = libc::c_int::try_from(size_of::<libc::proc_taskinfo>()).ok()?;
        // SAFETY: the buffer is `size` bytes and lives for the call.
        let written = unsafe {
            libc::proc_pidinfo(
                pid,
                libc::PROC_PIDTASKINFO,
                0,
                (&mut info as *mut libc::proc_taskinfo).cast::<c_void>(),
                size,
            )
        };
        (written == size).then_some(info)
    }

    /// The first call with no buffer reports the table size, which can include unused
    /// slack, so the count comes from the second call's written length.
    fn open_fds(pid: libc::c_int) -> Option<u64> {
        let entry = size_of::<libc::proc_fdinfo>();
        // SAFETY: a null buffer with size 0 asks only for the required size.
        let needed =
            unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDLISTFDS, 0, std::ptr::null_mut(), 0) };
        let capacity = usize::try_from(needed).ok().filter(|n| *n > 0)? / entry + 8;
        let mut buffer = vec![0u8; capacity * entry];
        let len = libc::c_int::try_from(buffer.len()).ok()?;
        // SAFETY: `buffer` is `len` bytes and lives for the call.
        let written = unsafe {
            libc::proc_pidinfo(
                pid,
                libc::PROC_PIDLISTFDS,
                0,
                buffer.as_mut_ptr().cast::<c_void>(),
                len,
            )
        };
        let written = usize::try_from(written).ok().filter(|n| *n > 0)?;
        Some((written / entry) as u64)
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod platform {
    use super::ProcStats;

    pub(super) fn sample(_pid: u32) -> Option<ProcStats> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_statm_rss() {
        assert_eq!(
            parse_statm_rss_kb("5000 250 100 3 0 200 0", 4096),
            Some(1000)
        );
        assert_eq!(parse_statm_rss_kb("5000", 4096), None);
    }

    #[test]
    fn test_status_threads() {
        let status = "Name:\tworker\nThreads:\t17\nVmRSS:\t100 kB\n";
        assert_eq!(parse_status_threads(status), Some(17));
        assert_eq!(parse_status_threads("Name:\tworker\n"), None);
    }

    #[test]
    fn test_own_process() {
        if !supported() {
            return;
        }
        let stats = sample(std::process::id()).expect("a process can read itself");
        assert!(
            stats.rss_kb > 0 && stats.fds >= 3 && stats.threads >= 1,
            "{stats:?}"
        );
    }

    #[test]
    fn test_gone_process() {
        if !supported() {
            return;
        }
        let mut child = std::process::Command::new("true").spawn().expect("spawn");
        let pid = child.id();
        child.wait().expect("wait");
        assert_eq!(sample(pid), None);
    }
}
