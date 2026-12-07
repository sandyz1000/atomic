//! T6-01, T6-02 and the worker-side boundary checks: Python and JavaScript steps go through
//! `ComputeEngine` exactly as they do on a worker.
//!
//! The policy is process-global (environment and auth token), so the whole sequence runs in
//! one test, in order.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_compute::runtimes::ComputeEngine;
use atomic_data::distributed::{
    JsTaskPayload, PythonTaskPayload, ResultStatus, Step, StepKind, TaskAction, TaskEnvelope,
    TaskResultEnvelope, TaskRuntime,
};

fn step(runtime: TaskRuntime, payload: Vec<u8>) -> Step {
    Step {
        task_name: "atomic::task::dynamic".to_string(),
        kind: StepKind::Task(TaskAction::Map),
        runtime,
        payload,
    }
}

fn execute(engine: &ComputeEngine, step: Step, data: &[u8]) -> TaskResultEnvelope {
    let task = TaskEnvelope::new(1, 1, 1, 0, 0, "t".into(), vec![step], data.to_vec());
    engine.execute("test-worker", &task).expect("envelope")
}

fn js_step(source: &str) -> Step {
    let payload = JsTaskPayload {
        fn_source: source.to_string(),
        context_json: None,
    };
    step(
        TaskRuntime::JavaScript,
        serde_json::to_vec(&payload).unwrap(),
    )
}

fn py_step(fn_bytes: Vec<u8>) -> Step {
    let payload = PythonTaskPayload { fn_bytes };
    step(TaskRuntime::Python, serde_json::to_vec(&payload).unwrap())
}

fn pickled(expr: &str) -> Option<Vec<u8>> {
    let script =
        format!("import cloudpickle, sys; sys.stdout.buffer.write(cloudpickle.dumps({expr}))");
    let out = std::process::Command::new("python3")
        .args(["-c", &script])
        .output()
        .ok()?;
    (out.status.success() && !out.stdout.is_empty()).then_some(out.stdout)
}

fn error_of(result: &TaskResultEnvelope) -> &str {
    assert_eq!(
        result.status,
        ResultStatus::FatalFailure,
        "{:?}",
        result.error
    );
    result.error.as_deref().unwrap_or_default()
}

#[test]
fn test_policy_sequence() {
    // Short deadline for the runaway-loop step below.
    // SAFETY: single test in this binary; nothing reads the environment concurrently.
    unsafe { std::env::set_var("ATOMIC_CODE_TIMEOUT_SECS", "1") };
    let engine = ComputeEngine::default();
    let py_double = pickled("lambda p: [x * 2 for x in p]");
    let js_double = "(p) => p.map(x => x * 2)";

    // T6-01: disabled by default.
    assert!(std::env::var("ATOMIC_ALLOW_CODE_SHIPPING").is_err());
    let r = execute(&engine, js_step(js_double), b"[1]");
    assert!(error_of(&r).contains("code_shipping_disabled"), "{r:?}");
    if let Some(bytes) = &py_double {
        let r = execute(&engine, py_step(bytes.clone()), b"[1]");
        assert!(error_of(&r).contains("code_shipping_disabled"), "{r:?}");
    }

    // T6-02: enabled without a token (and with an empty one) is rejected.
    // SAFETY: this test binary has one test; nothing else reads the environment concurrently.
    unsafe { std::env::set_var("ATOMIC_ALLOW_CODE_SHIPPING", "1") };
    let r = execute(&engine, js_step(js_double), b"[1]");
    assert!(error_of(&r).contains("code_shipping_no_token"), "{r:?}");
    atomic_data::env::set_auth_token(String::new());
    let r = execute(&engine, js_step(js_double), b"[1]");
    assert!(error_of(&r).contains("code_shipping_no_token"), "{r:?}");
    if let Some(bytes) = &py_double {
        let r = execute(&engine, py_step(bytes.clone()), b"[1]");
        assert!(error_of(&r).contains("code_shipping_no_token"), "{r:?}");
    }

    // Enabled with a token: the same worker serves both languages.
    atomic_data::env::set_auth_token("test-token".to_string());
    let r = execute(&engine, js_step(js_double), b"[1,2]");
    assert_eq!(r.status, ResultStatus::Success, "{r:?}");
    assert_eq!(r.data, b"[2,4]");
    if let Some(bytes) = &py_double {
        let r = execute(&engine, py_step(bytes.clone()), b"[1,2]");
        assert_eq!(r.status, ResultStatus::Success, "{r:?}");
        let parsed: Vec<i64> = serde_json::from_slice(&r.data).unwrap();
        assert_eq!(parsed, vec![2, 4]);
    } else {
        eprintln!("skipping Python half of the policy test: cloudpickle not available");
    }

    // A refused or failing step never takes the worker down: the next one runs.
    let r = execute(&engine, js_step("(p) => { while (true) {} }"), b"[1]");
    assert_ne!(r.status, ResultStatus::Success);

    python_boundary();
    python_fork_bomb();
    #[cfg(target_os = "linux")]
    python_no_socket();
}

fn python_boundary() {
    // Process-level isolation as seen from inside a worker step. A plain function reads the
    // environment, descriptors and working directory of its own subprocess.
    let Some(bytes) = pickled(
        "lambda p: [__import__('json').dumps({\
            'env': sorted(k for k in __import__('os').environ if k not in ('LC_CTYPE', '__CF_USER_TEXT_ENCODING')), \
            'fds': sorted(int(f) for f in __import__('os').listdir('/dev/fd')), \
            'cwd': __import__('os').getcwd(), \
            'entries': __import__('os').listdir('.')})]",
    ) else {
        eprintln!("skipping: cloudpickle not available");
        return;
    };
    // SAFETY: only this test reads these in this binary besides `test_policy_sequence`, which
    // sets the same values.
    unsafe {
        std::env::set_var("ATOMIC_ALLOW_CODE_SHIPPING", "1");
        std::env::set_var("ATOMIC_SANDBOX_SECRET", "must-not-leak");
    }
    atomic_data::env::set_auth_token("test-token".to_string());

    let r = execute(&ComputeEngine::default(), py_step(bytes), b"[]");
    assert_eq!(r.status, ResultStatus::Success, "{:?}", r.error);
    let reported: Vec<String> = serde_json::from_slice(&r.data).unwrap();
    let seen: serde_json::Value = serde_json::from_str(&reported[0]).unwrap();
    assert_eq!(seen["env"], serde_json::json!([]), "environment leaked");
    let fds: Vec<i64> = seen["fds"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_i64().unwrap())
        .collect();
    // 0-2 are the standard streams, 3 is the runner's reply pipe and 4 is the directory handle
    // `listdir` itself opens; anything else would be inherited from the worker.
    assert!(
        fds.iter().all(|fd| *fd <= 4),
        "inherited descriptors: {fds:?}"
    );
    assert!(seen["cwd"].as_str().unwrap().contains("atomic-sandbox-"));
    assert_eq!(seen["entries"], serde_json::json!([]));
}

fn python_fork_bomb() {
    let Some(bytes) = pickled(
        "lambda p: [(__import__('os').fork(), __import__('os').fork()) for _ in range(100)]",
    ) else {
        eprintln!("skipping: cloudpickle not available");
        return;
    };
    // SAFETY: see `test_python_boundary`.
    unsafe { std::env::set_var("ATOMIC_ALLOW_CODE_SHIPPING", "1") };
    atomic_data::env::set_auth_token("test-token".to_string());
    let r = execute(&ComputeEngine::default(), py_step(bytes), b"[]");
    assert_ne!(
        r.status,
        ResultStatus::Success,
        "fork must be denied: {r:?}"
    );
}

#[cfg(target_os = "linux")]
fn python_no_socket() {
    let Some(bytes) =
        pickled("lambda p: [__import__('socket').socket().connect(('127.0.0.1', 9))]")
    else {
        eprintln!("skipping: cloudpickle not available");
        return;
    };
    // SAFETY: see `test_python_boundary`.
    unsafe { std::env::set_var("ATOMIC_ALLOW_CODE_SHIPPING", "1") };
    atomic_data::env::set_auth_token("test-token".to_string());
    let r = execute(&ComputeEngine::default(), py_step(bytes), b"[]");
    let error = r.error.unwrap_or_default();
    assert!(
        error.contains("PermissionError") || error.contains("Operation not permitted"),
        "socket must be denied by seccomp: {error}"
    );
}
