use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use crate::binary::{find_binary, require_sha256};
use crate::cluster::{
    ClusterConfig, WorkerEntry, cluster_config_path, load_cluster_config, resolve_ssh_port,
};
use crate::ssh::{sha256_hex, ship_to_host};
use crate::stop::{record_outcome, stop_all};
use crate::{BuildArgs, CliError, Result, ShipArgs, StopArgs, SubmitArgs};

/// Worker addresses from `hosts.conf`, used when `--workers` isn't given.
fn worker_addresses_from_config() -> Result<Vec<String>> {
    Ok(load_cluster_config()?
        .workers
        .into_iter()
        .map(|w| w.address)
        .collect())
}

pub(crate) fn cmd_build(args: BuildArgs) -> Result<()> {
    ensure_zigbuild()?;

    let mut cmd = Command::new("cargo");
    cmd.arg("zigbuild");
    if args.release {
        cmd.arg("--release");
    }
    cmd.arg("--target").arg(&args.target);
    for extra in &args.cargo_args {
        cmd.arg(extra);
    }

    println!("Running: {}", format_cmd(&cmd));
    let status = cmd.status()?;
    if !status.success() {
        return Err(CliError::BuildFailed(status));
    }

    let profile = if args.release { "release" } else { "debug" };
    println!(
        "Build succeeded. Binaries in: {}",
        PathBuf::from("target")
            .join(&args.target)
            .join(profile)
            .display()
    );
    Ok(())
}

pub(crate) async fn cmd_ship(args: ShipArgs) -> Result<()> {
    if !args.binary.exists() {
        return Err(CliError::BinaryNotFound(args.binary));
    }

    let binary_data = fs::read(&args.binary)?;
    let local_sha256 = sha256_hex(&binary_data);
    println!("SHA-256: {}", local_sha256);
    if let Some(pinned) = &args.sha256 {
        require_sha256(&args.binary, pinned, &local_sha256)?;
    }
    println!("Size:    {} bytes", binary_data.len());

    let remote_path = args
        .remote_path
        .to_str()
        .ok_or(CliError::RemotePathNotUtf8)?
        .to_owned();

    let existing = load_cluster_config()?;
    let ssh_port = resolve_ssh_port(args.ssh_port, &existing);
    let mut deployed: Vec<WorkerEntry> = Vec::new();

    for host in &args.workers {
        println!("\nShipping to {}…", host);
        ship_to_host(
            host,
            &args.user,
            args.key.as_deref(),
            ssh_port,
            &binary_data,
            &local_sha256,
            &remote_path,
        )
        .await?;
        println!("  ✓ {} — binary at {}", host, remote_path);
        deployed.push(WorkerEntry {
            address: format!("{}:{}", host, args.port),
        });
    }

    let shipped = deployed.len();
    ClusterConfig {
        ssh_port: args.ssh_port.or(existing.ssh_port),
        binary_sha256: Some(local_sha256),
        workers: deployed,
    }
    .save_to(&cluster_config_path())?;
    println!(
        "\nShipped to {} worker(s). Addresses and binary hash written to {}",
        shipped,
        crate::cluster::CLUSTER_CONFIG_PATH
    );
    Ok(())
}

pub(crate) async fn cmd_submit(args: SubmitArgs) -> Result<()> {
    cmd_build(BuildArgs {
        target: args.target.clone(),
        release: true,
        cargo_args: vec![],
    })?;

    let bin_dir = PathBuf::from("target").join(&args.target).join("release");
    let binary = find_binary(&bin_dir, args.bin.as_deref())?;

    if args.workers.is_empty() {
        require_recorded_binary(&binary, &load_cluster_config()?)?;
    } else {
        cmd_ship(ShipArgs {
            workers: args.workers.clone(),
            binary,
            remote_path: args.remote_path,
            port: args.port,
            key: args.key.clone(),
            ssh_port: args.ssh_port,
            sha256: None,
            user: args.user.clone(),
        })
        .await?;
    }

    let worker_addrs: Vec<String> = if args.workers.is_empty() {
        worker_addresses_from_config()?
    } else {
        args.workers
            .iter()
            .map(|h| format!("{}:{}", h, args.port))
            .collect()
    };

    let driver_binary = find_driver_binary(args.bin.as_deref())?;

    let mut driver_cmd = Command::new(&driver_binary);
    driver_cmd.arg("--driver");
    if !worker_addrs.is_empty() {
        driver_cmd.arg("--workers").arg(worker_addrs.join(","));
    }
    for extra in &args.driver_args {
        driver_cmd.arg(extra);
    }

    println!("Running driver: {}", driver_binary.display());
    let status = driver_cmd.status()?;
    if !status.success() {
        return Err(CliError::DriverFailed(status));
    }
    Ok(())
}

pub(crate) fn cmd_stop(args: StopArgs) -> Result<()> {
    let addresses: Vec<String> = if args.workers.is_empty() {
        worker_addresses_from_config()?
    } else {
        args.workers
    };

    if addresses.is_empty() {
        println!(
            "No workers to stop (no --workers given and {} is empty).",
            crate::cluster::CLUSTER_CONFIG_PATH
        );
        return Ok(());
    }

    let tls = args.tls.context()?;
    println!("Stopping {} worker(s)…", addresses.len());
    let outcome = stop_all(
        &addresses,
        args.auth_token.as_deref(),
        Duration::from_secs(args.wait_secs),
        tls.as_ref(),
    );
    record_outcome(&cluster_config_path(), &outcome)?;

    if outcome.failed.is_empty() {
        println!("All {} worker(s) stopped.", outcome.stopped.len());
        return Ok(());
    }
    Err(CliError::StopIncomplete {
        failed: outcome.failed.len(),
        total: addresses.len(),
    })
}

/// Workers reused from `cluster.toml` must run the binary that was shipped to them.
fn require_recorded_binary(binary: &Path, config: &ClusterConfig) -> Result<()> {
    let Some(recorded) = &config.binary_sha256 else {
        return Ok(());
    };
    let local = sha256_hex(&fs::read(binary)?);
    require_sha256(binary, recorded, &local)
}

/// The host-side driver: `target/release`, falling back to `target/debug` only when the
/// release directory simply has no such binary (an ambiguous directory is an error).
fn find_driver_binary(name: Option<&str>) -> Result<PathBuf> {
    match find_binary(&PathBuf::from("target/release"), name) {
        Err(
            CliError::DirectoryNotFound(_)
            | CliError::NoBinaryFound(_)
            | CliError::BinaryNotFound(_),
        ) => {}
        found => return found,
    }
    match find_binary(&PathBuf::from("target/debug"), name) {
        Err(
            CliError::DirectoryNotFound(_)
            | CliError::NoBinaryFound(_)
            | CliError::BinaryNotFound(_),
        ) => Err(CliError::NoLocalBinary),
        found => found,
    }
}

fn ensure_zigbuild() -> Result<()> {
    check_zigbuild(is_available("cargo-zigbuild"))
}

/// `atomic build` never installs tools on the user's behalf: an unpinned `cargo install`
/// would run whatever the registry serves today.
fn check_zigbuild(available: bool) -> Result<()> {
    if available {
        Ok(())
    } else {
        Err(CliError::ZigbuildMissing)
    }
}

fn is_available(bin: &str) -> bool {
    Command::new(bin)
        .arg("--version")
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

fn format_cmd(cmd: &Command) -> String {
    let prog = cmd.get_program().to_string_lossy().to_string();
    let args: Vec<_> = cmd
        .get_args()
        .map(|a| a.to_string_lossy().to_string())
        .collect();
    format!("{} {}", prog, args.join(" "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_zigbuild_present() {
        check_zigbuild(true).unwrap();
    }

    #[test]
    fn test_zigbuild_missing_instructs() {
        let err = check_zigbuild(false).unwrap_err();
        assert!(matches!(err, CliError::ZigbuildMissing));
        let text = err.to_string();
        assert!(
            text.contains("cargo install --locked cargo-zigbuild"),
            "{text}"
        );
    }

    #[test]
    fn test_recorded_hash_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("app");
        fs::write(&bin, b"new build").unwrap();
        let config = ClusterConfig {
            binary_sha256: Some(sha256_hex(b"old build")),
            ..Default::default()
        };
        let err = require_recorded_binary(&bin, &config).unwrap_err();
        assert!(matches!(err, CliError::LocalSha256Mismatch { .. }));
    }

    #[test]
    fn test_recorded_hash_accepts() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("app");
        fs::write(&bin, b"build").unwrap();
        let config = ClusterConfig {
            binary_sha256: Some(sha256_hex(b"build")),
            ..Default::default()
        };
        require_recorded_binary(&bin, &config).unwrap();
    }

    #[test]
    fn test_no_record_allowed() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("app");
        fs::write(&bin, b"build").unwrap();
        require_recorded_binary(&bin, &ClusterConfig::default()).unwrap();
    }
}
