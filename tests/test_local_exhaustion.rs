//! Running out of local descriptors must never count against a worker.
//!
//! The test lowers the process descriptor limit so that `connect` fails with `EMFILE`, the
//! same class of failure as `EADDRNOTAVAIL` when the ephemeral ports are gone. It lives in
//! its own test binary because the limit is process-wide.

#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::{Ipv4Addr, SocketAddrV4, TcpListener};
use std::time::Duration;

use atomic_data::distributed::{TaskEnvelope, WorkerCapabilities};
use atomic_data::local_resource::Backoff;
use atomic_scheduler::{DistributedScheduler, SchedulerError};

fn open_fds() -> u64 {
    std::fs::read_dir("/dev/fd").expect("/dev/fd").count() as u64
}

fn nofile_limit() -> libc::rlimit {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: the call only writes the struct it is given.
    let status = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) };
    assert_eq!(status, 0, "read descriptor limit");
    limit
}

fn set_nofile_limit(limit: &libc::rlimit) {
    // SAFETY: the call only reads the struct it is given.
    let status = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, limit) };
    assert_eq!(status, 0, "set descriptor limit");
}

#[test]
fn test_fd_shortage_not_dead() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let target = SocketAddrV4::new(Ipv4Addr::LOCALHOST, port);
    let scheduler = DistributedScheduler::new(2).with_local_backoff(Backoff::with_limits(
        2,
        Duration::from_millis(5),
        Duration::from_millis(10),
    ));
    scheduler
        .register_worker(
            target,
            WorkerCapabilities::new("w".to_string(), 4, Vec::new()),
        )
        .expect("register");
    let task = TaskEnvelope::new(1, 2, 3, 0, 0, "t".to_string(), vec![], vec![1]);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");

    // Start the scheduler's dispatch runtime now: building it later would itself need
    // descriptors. The refused connection fails the warm-up task at once.
    let refused = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind");
    let refused_addr = SocketAddrV4::new(
        Ipv4Addr::LOCALHOST,
        refused.local_addr().expect("addr").port(),
    );
    drop(refused);
    let warm_up = DistributedScheduler::new(0);
    warm_up
        .register_worker(
            refused_addr,
            WorkerCapabilities::new("w".to_string(), 4, Vec::new()),
        )
        .expect("register");
    assert!(
        runtime
            .block_on(warm_up.submit_native_task(&task, None))
            .is_err()
    );

    let original = nofile_limit();
    set_nofile_limit(&libc::rlimit {
        rlim_cur: open_fds(),
        rlim_max: original.rlim_max,
    });
    // Take every descriptor the lowered limit still allows.
    let mut hoard = Vec::new();
    while let Ok(file) = std::fs::File::open("/dev/null") {
        hoard.push(file);
    }
    // Far more failed submissions than `MAX_WORKER_FAILURES` allows for a faulty worker.
    let results: Vec<_> = (0..6)
        .map(|_| runtime.block_on(scheduler.submit_native_task(&task, None)))
        .collect();
    drop(hoard);
    set_nofile_limit(&original);

    for result in &results {
        assert!(
            matches!(result, Err(SchedulerError::LocalResourceExhausted(_))),
            "expected local resource exhaustion, got {result:?}"
        );
    }
    assert!(
        scheduler.is_worker_registered(&target),
        "a healthy worker was removed because this process ran out of descriptors"
    );
}
