#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

/// atomic-worker — standalone deployable worker binary.
///
/// This exists as a separate binary so worker nodes can be provisioned without
/// shipping driver application code. A driver binary built with `AtomicApp::build()`
/// also supports `--worker`, but couples the worker to the driver's task registry.
/// `atomic-worker` is the generic option: any cluster node can run it without knowing
/// which driver application it will serve.
///
/// It accepts the worker-side flags of `AtomicApp::build()` (`--worker`, `--port`,
/// `--local-ip`), so the same command line works for both binaries, plus the TLS and
/// auth settings the executor reads from `Config`:
///
///   atomic-worker --worker --port 10001 --local-ip 10.0.0.5
///   ATOMIC_AUTH_TOKEN=... atomic-worker --port 10001
///   atomic-worker --port 10001 --tls-ca-cert ca.crt --tls-cert tls.crt --tls-key tls.key
use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::process::ExitCode;

use atomic_compute::context::start_worker;
use atomic_compute::env::Config;
use clap::Parser;

#[derive(Parser, Debug)]
#[command(about = "Atomic standalone worker — listens for task envelopes over TCP")]
struct Cli {
    /// Accepted for parity with `AtomicApp::build()`; this binary is always a worker.
    #[arg(long)]
    worker: bool,

    /// Port to listen on for task envelopes. The shutdown signal port is `port + 10`.
    #[arg(long, default_value_t = 10000)]
    port: u16,

    /// IP the worker's shuffle server binds and advertises to other workers. Set it to the
    /// host or pod IP in a cluster; the loopback default only suits a single machine.
    #[arg(long, default_value_t = Ipv4Addr::LOCALHOST)]
    local_ip: Ipv4Addr,

    /// Shared auth token; drivers and signals must present it.
    #[arg(long, env = "ATOMIC_AUTH_TOKEN", hide_env_values = true)]
    auth_token: Option<String>,

    /// CA certificate (PEM) for mTLS. Requires `--tls-cert` and `--tls-key`.
    #[arg(long, env = "ATOMIC_TLS_CA_CERT")]
    tls_ca_cert: Option<PathBuf>,

    /// This worker's certificate (PEM) for mTLS.
    #[arg(long, env = "ATOMIC_TLS_CERT")]
    tls_cert: Option<PathBuf>,

    /// This worker's private key (PEM) for mTLS.
    #[arg(long, env = "ATOMIC_TLS_KEY")]
    tls_key: Option<PathBuf>,

    /// Shared DNS name every node certificate carries; peers are verified against it
    /// instead of the address they dial.
    #[arg(long, env = "ATOMIC_TLS_SERVER_NAME")]
    tls_server_name: Option<String>,
}

impl Cli {
    fn into_config(self) -> Config {
        let mut config = Config::worker(self.local_ip, self.port);
        if self.auth_token.is_some() {
            config.auth_token = self.auth_token;
        }
        // A flag beats the `ATOMIC_TLS_*` variables `Config::worker` already read.
        config.tls_ca_cert = self.tls_ca_cert.or(config.tls_ca_cert);
        config.tls_cert = self.tls_cert.or(config.tls_cert);
        config.tls_key = self.tls_key.or(config.tls_key);
        config.tls_server_name = self.tls_server_name.or(config.tls_server_name);
        config
    }
}

fn main() -> ExitCode {
    let config = Cli::parse().into_config();
    if let Err(e) = config.validate() {
        eprintln!("atomic-worker: invalid configuration: {e}");
        return ExitCode::from(2);
    }
    start_worker(config)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(std::iter::once("atomic-worker").chain(args.iter().copied()))
    }

    #[test]
    fn test_helm_flags_accepted() {
        let cli = parse(&["--worker", "--port", "10001", "--local-ip", "10.1.2.3"]).unwrap();
        let config = cli.into_config();
        assert_eq!(config.local_ip, Ipv4Addr::new(10, 1, 2, 3));
        assert_eq!(config.worker.unwrap().port, 10001);
    }

    #[test]
    fn test_unknown_flag_rejected() {
        assert!(parse(&["--prot", "10001"]).is_err());
    }

    #[test]
    fn test_flags_set_tls_auth() {
        let cli = parse(&[
            "--auth-token",
            "s3cret",
            "--tls-ca-cert",
            "/t/ca.crt",
            "--tls-cert",
            "/t/tls.crt",
            "--tls-key",
            "/t/tls.key",
        ])
        .unwrap();
        let config = cli.into_config();
        assert_eq!(config.auth_token.as_deref(), Some("s3cret"));
        assert_eq!(config.tls_ca_cert, Some(PathBuf::from("/t/ca.crt")));
        assert_eq!(config.tls_cert, Some(PathBuf::from("/t/tls.crt")));
        assert_eq!(config.tls_key, Some(PathBuf::from("/t/tls.key")));
    }

    #[test]
    fn test_partial_tls_invalid() {
        let config = parse(&["--tls-cert", "/t/tls.crt"]).unwrap().into_config();
        assert!(config.validate().is_err());
    }
}
