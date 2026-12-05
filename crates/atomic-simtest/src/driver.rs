//! A long-lived driver process that answers one pipeline case per line.
//!
//! The driver is `<integration binary> <scenario> --driver --workers ...`. It reads one JSON
//! [`Case`] per line on stdin and writes one `@@atomic-reply `-prefixed JSON
//! [`Reply`] per line on stdout (see `integration/scenarios/pipeline_diff.rs`).
//! [`DriverProcess`] owns that process and tells apart the ways a case can end: an
//! [`Outcome`], a typed failure the engine reported, a driver that died, and a driver that
//! stopped answering.

use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddrV4;
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use crate::pipeline_gen::spec::{Case, EngineFailure, Outcome, REPLY_PREFIX, Reply};

/// After this long without an answer the case is logged, so a hang names its case.
const SLOW_AFTER: Duration = Duration::from_secs(30);

/// Why a case produced no [`Outcome`].
#[derive(Debug, thiserror::Error)]
pub enum DriverError {
    #[error("could not start the driver: {0}")]
    Spawn(#[source] std::io::Error),
    /// The engine returned an error or panicked, and the driver said so.
    #[error("engine reported a failure: {}", .0.0)]
    Failed(EngineFailure),
    /// The process exited, or its pipes closed, before answering.
    #[error("driver exited before answering: {0}")]
    Died(String),
    #[error("driver gave no answer within {0:?}")]
    Timeout(Duration),
    #[error("unreadable driver reply {reply:?}: {reason}")]
    BadReply { reply: String, reason: String },
}

pub struct DriverProcess {
    child: Child,
    stdin: ChildStdin,
    replies: Receiver<String>,
}

impl DriverProcess {
    /// Starts a driver that dispatches to `workers`.
    ///
    /// # Errors
    ///
    /// [`DriverError::Spawn`] when the process cannot be started.
    pub fn spawn(
        binary: &Path,
        scenario: &str,
        workers: &[SocketAddrV4],
    ) -> Result<Self, DriverError> {
        let endpoints = workers
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let mut child = Command::new(binary)
            .args([scenario, "--driver", "--workers", &endpoints])
            .env("RUST_LOG", "warn")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(DriverError::Spawn)?;
        let (Some(stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
            child.kill().ok();
            child.wait().ok();
            return Err(DriverError::Spawn(std::io::Error::other(
                "driver pipes were not created",
            )));
        };
        let (sender, replies) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        Ok(Self {
            child,
            stdin,
            replies,
        })
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Runs `case` and waits up to `timeout` for the answer.
    ///
    /// After any error the driver may be mid-job; callers should drop it and start a new one.
    ///
    /// # Errors
    ///
    /// See [`DriverError`].
    pub fn run(&mut self, case: &Case, timeout: Duration) -> Result<Outcome, DriverError> {
        let line = serde_json::to_string(case).map_err(|e| DriverError::Died(e.to_string()))?;
        writeln!(self.stdin, "{line}")
            .and_then(|()| self.stdin.flush())
            .map_err(|e| DriverError::Died(format!("driver stopped reading: {e}")))?;

        let started = Instant::now();
        let reply = loop {
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(DriverError::Timeout(timeout));
            }
            match self.replies.recv_timeout(remaining.min(SLOW_AFTER)) {
                Ok(line) => {
                    if let Some(reply) = line.strip_prefix(REPLY_PREFIX) {
                        break reply.to_string();
                    }
                }
                Err(RecvTimeoutError::Timeout) => {
                    if started.elapsed() < timeout {
                        eprintln!("still waiting after {:?} on {case:?}", started.elapsed());
                    }
                }
                Err(RecvTimeoutError::Disconnected) => {
                    let status = self.child.try_wait().ok().flatten();
                    return Err(DriverError::Died(
                        status.map_or_else(|| "pipe closed".to_string(), |s| s.to_string()),
                    ));
                }
            }
        };
        match serde_json::from_str::<Reply>(&reply) {
            Ok(Reply::Done(outcome)) => Ok(outcome),
            Ok(Reply::Failed(failure)) => Err(DriverError::Failed(failure)),
            Err(e) => Err(DriverError::BadReply {
                reply,
                reason: e.to_string(),
            }),
        }
    }
}

impl Drop for DriverProcess {
    fn drop(&mut self) {
        self.child.kill().ok();
        self.child.wait().ok();
    }
}
