//! Runs generated cases against an engine and compares them with the oracle.
//!
//! An [`Engine`] evaluates a [`Case`]. Local mode implements it in the test that owns the
//! registered `#[task]`s; [`DistributedEngine`] sends each case to a driver process that
//! runs on a [`LocalCluster`](crate::LocalCluster). [`check`] drives proptest over
//! [`strategy::case`](super::strategy::case) and, on a mismatch, panics with the shrunk case
//! and the `ATOMIC_SIM_SEED` that reproduces the run.

use std::cell::RefCell;

use proptest::test_runner::{Config, RngAlgorithm, TestCaseError, TestError, TestRng, TestRunner};

use crate::fault_script::SimSeed;
use crate::oracle::Oracle;

use super::spec::{Case, EngineFailure, Outcome};
use super::strategy;

/// Name of the environment variable that sets the number of generated cases.
pub const CASES_ENV_VAR: &str = "ATOMIC_SIM_CASES";

/// Something that can run a [`Case`] and report what the action returned.
pub trait Engine {
    /// Evaluates the case.
    ///
    /// # Errors
    ///
    /// Returns an [`EngineFailure`] when the engine returns an error or panics: the
    /// oracle says every generated case is valid, so any failure is a bug.
    fn run(&mut self, case: &Case) -> Result<Outcome, EngineFailure>;
}

/// How many cases to generate and how hard to shrink a failure.
#[derive(Debug, Clone, Copy)]
pub struct SimConfig {
    pub cases: u32,
    /// Upper bound on shrink steps; each step reruns the case on the engine.
    pub max_shrink_iters: u32,
}

impl SimConfig {
    /// `default_cases` unless `ATOMIC_SIM_CASES` is set.
    ///
    /// # Panics
    ///
    /// Panics when the variable is set but is not a number: ignoring it would silently
    /// run a different amount of testing than asked for.
    pub fn from_env(default_cases: u32, max_shrink_iters: u32) -> Self {
        let cases = match std::env::var(CASES_ENV_VAR) {
            Ok(text) => text
                .trim()
                .parse()
                .unwrap_or_else(|_| panic!("{CASES_ENV_VAR} must be a number, got {text:?}")),
            Err(_) => default_cases,
        };
        Self {
            cases,
            max_shrink_iters,
        }
    }
}

/// Runs `config.cases` generated cases on `engine`.
///
/// # Panics
///
/// Panics with the minimal failing case when the engine disagrees with the oracle or
/// fails. The run is seeded from `ATOMIC_SIM_SEED`, so the printed seed replays it.
pub fn check<E: Engine>(engine: &mut E, label: &str, config: SimConfig) {
    let seed = SimSeed::from_env();
    let _report = seed.report_on_failure();
    let mut runner = seeded_runner(seed, config);
    let engine = RefCell::new(engine);

    let result = runner.run(&strategy::case(), |case| {
        verify(&mut **engine.borrow_mut(), &case)
    });
    if let Err(failure) = result {
        panic!(
            "{label}: {}\nreplay with {}",
            describe(&failure),
            seed.replay_line()
        );
    }
}

/// Runs each case once and returns a line per case that disagrees with the oracle.
pub fn check_all<E: Engine>(engine: &mut E, cases: &[Case]) -> Vec<String> {
    cases
        .iter()
        .filter_map(|case| {
            verify(engine, case)
                .err()
                .map(|e| format!("{case:#?}\n  => {e}"))
        })
        .collect()
}

fn seeded_runner(seed: SimSeed, config: SimConfig) -> TestRunner {
    let bytes: Vec<u8> = (0..4).flat_map(|_| seed.value().to_le_bytes()).collect();
    let rng = TestRng::from_seed(RngAlgorithm::ChaCha, &bytes);
    TestRunner::new_with_rng(
        Config {
            cases: config.cases,
            max_shrink_iters: config.max_shrink_iters,
            failure_persistence: None,
            ..Config::default()
        },
        rng,
    )
}

fn verify<E: Engine + ?Sized>(engine: &mut E, case: &Case) -> Result<(), TestCaseError> {
    let expected = Oracle
        .evaluate_case(case)
        .map_err(|e| TestCaseError::fail(format!("generator built an ill-typed case: {e}")))?;
    if std::env::var_os("ATOMIC_SIM_TRACE").is_some() {
        eprintln!("running {case:?}");
    }
    let actual = engine.run(case).map_err(|e| {
        eprintln!("engine failed on {case:?}: {}", e.0);
        TestCaseError::fail(format!("engine failed: {}", e.0))
    })?;
    expected.verify(&actual).map_err(|reason| {
        eprintln!("mismatch on {case:?}: {reason}");
        TestCaseError::fail(reason)
    })
}

fn describe(failure: &TestError<Case>) -> String {
    match failure {
        TestError::Fail(reason, case) => format!("{reason}\nminimal case: {case:#?}"),
        TestError::Abort(reason) => format!("run aborted: {reason}"),
    }
}

#[cfg(unix)]
pub use distributed::{DistributedEngine, DistributedError};

#[cfg(unix)]
mod distributed {
    use std::io::{BufRead, BufReader, Write};
    use std::path::{Path, PathBuf};
    use std::process::{Child, ChildStdin, Command, Stdio};
    use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
    use std::time::{Duration, Instant};

    use crate::cluster::{ClusterError, LocalCluster};

    use super::{Case, Engine, EngineFailure, Outcome};
    use crate::pipeline_gen::spec::{REPLY_PREFIX, Reply};

    /// How long a driver may take to answer one case.
    const CASE_TIMEOUT: Duration = Duration::from_secs(90);

    /// After this long without an answer the case is logged, so a hang names its case.
    const SLOW_AFTER: Duration = Duration::from_secs(20);

    /// Failure to start the workers or the driver process.
    #[derive(Debug, thiserror::Error)]
    pub enum DistributedError {
        #[error(transparent)]
        Cluster(#[from] ClusterError),
        #[error("could not start the driver: {0}")]
        Driver(#[source] std::io::Error),
    }

    /// Runs cases on real worker processes through a long-lived driver process.
    ///
    /// The driver is `<binary> <scenario> --driver --workers ...`: it reads one JSON
    /// [`Case`] per line from stdin and answers each with one JSON
    /// [`Reply`](crate::pipeline_gen::spec::Reply) line on stdout. A driver that dies or
    /// stops answering is killed and restarted for the next case.
    pub struct DistributedEngine {
        binary: PathBuf,
        scenario: String,
        cluster: LocalCluster,
        driver: Option<Driver>,
    }

    struct Driver {
        child: Child,
        stdin: ChildStdin,
        replies: Receiver<String>,
    }

    impl DistributedEngine {
        /// Starts `workers` workers from `binary`; the driver starts on the first case.
        ///
        /// # Errors
        ///
        /// Fails when the workers cannot start.
        pub fn start(
            binary: &Path,
            scenario: &str,
            workers: usize,
        ) -> Result<Self, DistributedError> {
            Ok(Self {
                binary: binary.to_path_buf(),
                scenario: scenario.to_string(),
                cluster: LocalCluster::start(binary, workers)?,
                driver: None,
            })
        }

        fn spawn_driver(&self) -> Result<Driver, DistributedError> {
            let endpoints = self
                .cluster
                .endpoints()
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(",");
            let mut child = Command::new(&self.binary)
                .args([&self.scenario, "--driver", "--workers", &endpoints])
                .env("RUST_LOG", "warn")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .spawn()
                .map_err(DistributedError::Driver)?;
            let stdin = child.stdin.take().expect("driver stdin is piped");
            let stdout = child.stdout.take().expect("driver stdout is piped");
            let (sender, replies) = mpsc::channel();
            std::thread::spawn(move || {
                for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                    if sender.send(line).is_err() {
                        break;
                    }
                }
            });
            Ok(Driver {
                child,
                stdin,
                replies,
            })
        }

        fn discard_driver(&mut self) {
            if let Some(mut driver) = self.driver.take() {
                driver.child.kill().ok();
                driver.child.wait().ok();
            }
        }

        fn exchange(&mut self, case: &Case) -> Result<Outcome, EngineFailure> {
            let fail = |message: String| EngineFailure(message);
            if self.driver.is_none() {
                self.driver = Some(self.spawn_driver().map_err(|e| fail(e.to_string()))?);
            }
            let driver = self.driver.as_mut().expect("driver was just started");
            let line = serde_json::to_string(case).map_err(|e| fail(e.to_string()))?;
            writeln!(driver.stdin, "{line}")
                .and_then(|()| driver.stdin.flush())
                .map_err(|e| fail(format!("driver stopped reading: {e}")))?;
            let started = Instant::now();
            let reply = loop {
                match driver.replies.recv_timeout(SLOW_AFTER) {
                    Ok(line) => {
                        if let Some(reply) = line.strip_prefix(REPLY_PREFIX) {
                            break reply.to_string();
                        }
                    }
                    Err(RecvTimeoutError::Timeout) if started.elapsed() < CASE_TIMEOUT => {
                        eprintln!("still waiting after {:?} on {case:?}", started.elapsed());
                    }
                    Err(e) => return Err(fail(format!("driver gave no answer: {e}"))),
                }
            };
            match serde_json::from_str::<Reply>(&reply) {
                Ok(Reply::Done(outcome)) => Ok(outcome),
                Ok(Reply::Failed(failure)) => Err(failure),
                Err(e) => Err(fail(format!("unreadable driver reply {reply:?}: {e}"))),
            }
        }
    }

    impl Engine for DistributedEngine {
        fn run(&mut self, case: &Case) -> Result<Outcome, EngineFailure> {
            let result = self.exchange(case);
            // A failure may have left the driver mid-job; start the next case clean.
            if result.is_err() {
                self.discard_driver();
            }
            result
        }
    }

    impl Drop for DistributedEngine {
        fn drop(&mut self) {
            self.discard_driver();
        }
    }
}
