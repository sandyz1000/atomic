//! A panicking `#[task]` must fail that one task, not the worker (S6 / T3-08).
//!
//! These tests run a real `Executor` worker loop in-process on a loopback port and talk
//! to it over the real transport, so a panic that escapes task execution ends the loop
//! and the follow-up task cannot be served.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::Arc;
use std::time::{Duration, Instant};

use atomic_compute::executor::Executor;
use atomic_compute::task;
use atomic_compute::task_traits::UnaryTask;
use atomic_data::distributed::{
    ResultStatus, Step, StepKind, TaskAction, TaskEnvelope, TaskRuntime, WireDecode, WireEncode,
};
use atomic_scheduler::DistributedScheduler;

#[task]
fn explode_on_13(x: i32) -> i32 {
    if x == 13 {
        panic!("unlucky input");
    }
    x + 1
}

fn envelope(input: Vec<i32>) -> TaskEnvelope {
    let step = Step {
        task_name: <ExplodeOn13 as UnaryTask<i32, i32>>::NAME.to_string(),
        kind: StepKind::Task(TaskAction::Map),
        runtime: TaskRuntime::Native,
        payload: vec![],
    };
    TaskEnvelope::new(
        1,
        1,
        1,
        0,
        0,
        "panic-test".to_string(),
        vec![step],
        input.encode_wire().expect("encode input"),
    )
}

fn free_port() -> u16 {
    std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .expect("bind")
        .local_addr()
        .expect("addr")
        .port()
}

fn wait_for_port(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if std::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port)).is_ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("worker did not start listening on {port}");
}

#[test]
fn test_executor_contains_panic() {
    let exec = Executor::new(free_port(), 1);
    let result = exec
        .execute_task(&envelope(vec![13]))
        .expect("a panicking task is a failed result, not an error");
    assert_eq!(result.status, ResultStatus::FatalFailure);
    let error = result.error.expect("failure carries a message");
    assert!(error.contains("unlucky input"), "got: {error}");
}

#[test]
fn test_executor_good_task() {
    let exec = Executor::new(free_port(), 1);
    let result = exec.execute_task(&envelope(vec![1, 2])).expect("execute");
    assert_eq!(result.status, ResultStatus::Success);
    assert_eq!(
        Vec::<i32>::decode_wire(&result.data).expect("decode"),
        vec![2, 3]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_worker_survives_panic() {
    let port = free_port();
    let exec = Arc::new(Executor::new(port, 2));
    let worker = std::thread::spawn(move || {
        let _ = exec.worker();
    });
    wait_for_port(port);

    let driver = DistributedScheduler::new(0);
    let target = SocketAddrV4::new(Ipv4Addr::LOCALHOST, port);

    let failed = driver
        .submit_task_to_worker(&envelope(vec![13]), target)
        .await
        .expect("the worker answers a panicking task with a failed result");
    assert_eq!(failed.status, ResultStatus::FatalFailure);

    let ok = driver
        .submit_task_to_worker(&envelope(vec![1, 2, 3]), target)
        .await
        .expect("the worker must still serve the next task");
    assert_eq!(ok.status, ResultStatus::Success);
    assert_eq!(
        Vec::<i32>::decode_wire(&ok.data).expect("decode"),
        vec![2, 3, 4]
    );
    assert!(
        !worker.is_finished(),
        "the worker loop must still be running"
    );
}
