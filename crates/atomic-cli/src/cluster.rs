use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

pub(crate) const CLUSTER_CONFIG_PATH: &str = ".atomic/cluster.toml";

/// SSH port used when neither `--ssh-port` nor `cluster.toml` names one.
pub(crate) const DEFAULT_SSH_PORT: u16 = 22;

#[derive(Serialize, Deserialize, Default, Debug, PartialEq)]
pub(crate) struct ClusterConfig {
    /// SSH port for `atomic ship`; `--ssh-port` takes precedence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) ssh_port: Option<u16>,
    /// SHA-256 of the binary last shipped to `workers`. `atomic submit` refuses to reuse
    /// these workers with a local binary whose hash differs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) binary_sha256: Option<String>,
    #[serde(default)]
    pub(crate) workers: Vec<WorkerEntry>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub(crate) struct WorkerEntry {
    pub(crate) address: String,
}

impl ClusterConfig {
    pub(crate) fn load_from(path: &Path) -> crate::Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        Ok(toml::from_str(&fs::read_to_string(path)?)?)
    }

    pub(crate) fn save_to(&self, path: &Path) -> crate::Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, toml::to_string_pretty(self)?)?;
        Ok(())
    }

    /// Drop the entries named in `stopped`, keeping the SSH setting; the shipped-binary
    /// hash is forgotten once no worker is left to run it.
    pub(crate) fn without_workers(mut self, stopped: &[String]) -> Self {
        self.workers.retain(|w| !stopped.contains(&w.address));
        if self.workers.is_empty() {
            self.binary_sha256 = None;
        }
        self
    }
}

pub(crate) fn cluster_config_path() -> PathBuf {
    PathBuf::from(CLUSTER_CONFIG_PATH)
}

pub(crate) fn load_cluster_config() -> crate::Result<ClusterConfig> {
    ClusterConfig::load_from(&cluster_config_path())
}

/// `--ssh-port` flag, else the `cluster.toml` setting, else 22.
pub(crate) fn resolve_ssh_port(flag: Option<u16>, config: &ClusterConfig) -> u16 {
    flag.or(config.ssh_port).unwrap_or(DEFAULT_SSH_PORT)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(address: &str) -> WorkerEntry {
        WorkerEntry {
            address: address.to_string(),
        }
    }

    #[test]
    fn test_ssh_port_flag() {
        let config = ClusterConfig {
            ssh_port: Some(2222),
            ..Default::default()
        };
        assert_eq!(resolve_ssh_port(Some(2200), &config), 2200);
    }

    #[test]
    fn test_ssh_port_config() {
        let config = ClusterConfig {
            ssh_port: Some(2222),
            ..Default::default()
        };
        assert_eq!(resolve_ssh_port(None, &config), 2222);
    }

    #[test]
    fn test_ssh_port_default() {
        assert_eq!(resolve_ssh_port(None, &ClusterConfig::default()), 22);
    }

    #[test]
    fn test_config_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".atomic/cluster.toml");
        let config = ClusterConfig {
            ssh_port: Some(2222),
            binary_sha256: Some("ab".repeat(32)),
            workers: vec![entry("10.0.0.1:10000")],
        };
        config.save_to(&path).unwrap();
        assert_eq!(ClusterConfig::load_from(&path).unwrap(), config);
    }

    #[test]
    fn test_legacy_config_loads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cluster.toml");
        fs::write(&path, "[[workers]]\naddress = \"10.0.0.1:10000\"\n").unwrap();
        let config = ClusterConfig::load_from(&path).unwrap();
        assert_eq!(config.workers, vec![entry("10.0.0.1:10000")]);
        assert_eq!(config.binary_sha256, None);
    }

    #[test]
    fn test_partial_stop_keeps() {
        let config = ClusterConfig {
            binary_sha256: Some("aa".to_string()),
            workers: vec![entry("a:1"), entry("b:1")],
            ..Default::default()
        };
        let left = config.without_workers(&["a:1".to_string()]);
        assert_eq!(left.workers, vec![entry("b:1")]);
        assert_eq!(left.binary_sha256.as_deref(), Some("aa"));
    }

    #[test]
    fn test_full_stop_clears() {
        let config = ClusterConfig {
            binary_sha256: Some("aa".to_string()),
            workers: vec![entry("a:1")],
            ..Default::default()
        };
        let left = config.without_workers(&["a:1".to_string()]);
        assert!(left.workers.is_empty());
        assert_eq!(left.binary_sha256, None);
    }
}
