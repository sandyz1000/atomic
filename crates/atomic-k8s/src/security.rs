//! Auth-token Secret and optional TLS Secret wiring shared by per-job worker pods and the
//! `atomic submit-k8s` driver Job. Pure spec construction: nothing here talks to the API
//! server.

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{
    EnvVar, EnvVarSource, SecretKeySelector, SecretVolumeSource, Volume, VolumeMount,
};

/// Env var naming the Secret that holds the cluster auth token.
pub const AUTH_SECRET_ENV: &str = "ATOMIC_K8S_AUTH_SECRET";
/// Env var naming the key inside that Secret (default [`DEFAULT_AUTH_SECRET_KEY`]).
pub const AUTH_SECRET_KEY_ENV: &str = "ATOMIC_K8S_AUTH_SECRET_KEY";
/// Env var naming the Secret holding `ca.crt` / `tls.crt` / `tls.key`.
pub const TLS_SECRET_ENV: &str = "ATOMIC_K8S_TLS_SECRET";
/// Env var holding the shared DNS name the node certificates carry; handed to worker pods
/// as `ATOMIC_TLS_SERVER_NAME` so they verify peers against it instead of the pod IP.
pub const TLS_SERVER_NAME_ENV: &str = "ATOMIC_K8S_TLS_SERVER_NAME";

pub const DEFAULT_AUTH_SECRET_KEY: &str = "token";

const TLS_VOLUME: &str = "atomic-tls";
const TLS_DIR: &str = "/etc/atomic/tls";

/// A key inside a Kubernetes Secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretKeyRef {
    pub name: String,
    pub key: String,
}

/// Credentials every pod of one cluster shares: the auth token (read from a Secret, never
/// inlined into the pod spec) and, optionally, the mTLS material.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkerSecurity {
    pub auth_token: Option<SecretKeyRef>,
    /// Secret name; mounted read-only at `/etc/atomic/tls`.
    pub tls_secret: Option<String>,
    /// Shared DNS name every node certificate carries. Pod IPs are unknown when a Secret
    /// is issued, so clusters that share one certificate verify this name instead.
    pub tls_server_name: Option<String>,
}

impl WorkerSecurity {
    pub fn with_auth_token(mut self, secret: impl Into<String>, key: impl Into<String>) -> Self {
        self.auth_token = Some(SecretKeyRef {
            name: secret.into(),
            key: key.into(),
        });
        self
    }

    pub fn with_tls_secret(mut self, secret: impl Into<String>) -> Self {
        self.tls_secret = Some(secret.into());
        self
    }

    pub fn with_tls_server_name(mut self, name: impl Into<String>) -> Self {
        self.tls_server_name = Some(name.into());
        self
    }

    /// Read `ATOMIC_K8S_AUTH_SECRET[_KEY]` and `ATOMIC_K8S_TLS_SECRET` from the process
    /// environment — how a driver launched by `atomic submit-k8s` or the Helm chart tells
    /// its allocator which Secrets worker pods should use.
    pub fn from_env() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let non_empty = |name: &str| lookup(name).filter(|v| !v.is_empty());
        let auth_token = non_empty(AUTH_SECRET_ENV).map(|name| SecretKeyRef {
            name,
            key: non_empty(AUTH_SECRET_KEY_ENV)
                .unwrap_or_else(|| DEFAULT_AUTH_SECRET_KEY.to_string()),
        });
        Self {
            auth_token,
            tls_secret: non_empty(TLS_SECRET_ENV),
            tls_server_name: non_empty(TLS_SERVER_NAME_ENV),
        }
    }

    /// Env for the container: `ATOMIC_AUTH_TOKEN` from the Secret, `ATOMIC_TLS_*` paths.
    pub(crate) fn env(&self) -> Vec<EnvVar> {
        let mut env = Vec::new();
        if let Some(secret) = &self.auth_token {
            env.push(EnvVar {
                name: "ATOMIC_AUTH_TOKEN".to_string(),
                value: None,
                value_from: Some(EnvVarSource {
                    secret_key_ref: Some(SecretKeySelector {
                        name: secret.name.clone(),
                        key: secret.key.clone(),
                        optional: Some(false),
                    }),
                    ..Default::default()
                }),
            });
        }
        if self.tls_secret.is_some() {
            for (name, file) in [
                ("ATOMIC_TLS_CA_CERT", "ca.crt"),
                ("ATOMIC_TLS_CERT", "tls.crt"),
                ("ATOMIC_TLS_KEY", "tls.key"),
            ] {
                env.push(EnvVar {
                    name: name.to_string(),
                    value: Some(format!("{TLS_DIR}/{file}")),
                    value_from: None,
                });
            }
            if let Some(name) = &self.tls_server_name {
                env.push(EnvVar {
                    name: "ATOMIC_TLS_SERVER_NAME".to_string(),
                    value: Some(name.clone()),
                    value_from: None,
                });
            }
        }
        env
    }

    pub(crate) fn volumes(&self) -> Vec<Volume> {
        self.tls_secret
            .iter()
            .map(|secret| Volume {
                name: TLS_VOLUME.to_string(),
                secret: Some(SecretVolumeSource {
                    secret_name: Some(secret.clone()),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .collect()
    }

    pub(crate) fn volume_mounts(&self) -> Vec<VolumeMount> {
        self.tls_secret
            .iter()
            .map(|_| VolumeMount {
                name: TLS_VOLUME.to_string(),
                mount_path: TLS_DIR.to_string(),
                read_only: Some(true),
                ..Default::default()
            })
            .collect()
    }

    /// The `ATOMIC_K8S_*` env a driver needs so its allocator hands these Secrets on to the
    /// worker pods it creates.
    pub fn allocator_env(&self) -> BTreeMap<String, String> {
        let mut env = BTreeMap::new();
        if let Some(secret) = &self.auth_token {
            env.insert(AUTH_SECRET_ENV.to_string(), secret.name.clone());
            env.insert(AUTH_SECRET_KEY_ENV.to_string(), secret.key.clone());
        }
        if let Some(tls) = &self.tls_secret {
            env.insert(TLS_SECRET_ENV.to_string(), tls.clone());
            if let Some(name) = &self.tls_server_name {
                env.insert(TLS_SERVER_NAME_ENV.to_string(), name.clone());
            }
        }
        env
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_is_empty() {
        let sec = WorkerSecurity::default();
        assert!(sec.env().is_empty());
        assert!(sec.volumes().is_empty());
        assert!(sec.volume_mounts().is_empty());
        assert!(sec.allocator_env().is_empty());
    }

    #[test]
    fn test_token_from_secret() {
        let env = WorkerSecurity::default()
            .with_auth_token("atomic-auth", "token")
            .env();
        assert_eq!(env.len(), 1);
        assert_eq!(env[0].name, "ATOMIC_AUTH_TOKEN");
        assert!(env[0].value.is_none(), "token must not be inlined");
        let selector = env[0]
            .value_from
            .as_ref()
            .and_then(|s| s.secret_key_ref.as_ref())
            .unwrap();
        assert_eq!(selector.name, "atomic-auth");
        assert_eq!(selector.key, "token");
    }

    #[test]
    fn test_tls_mount_readonly() {
        let sec = WorkerSecurity::default().with_tls_secret("atomic-tls");
        let volume = &sec.volumes()[0];
        assert_eq!(
            volume.secret.as_ref().unwrap().secret_name.as_deref(),
            Some("atomic-tls")
        );
        let mount = &sec.volume_mounts()[0];
        assert_eq!(mount.name, volume.name);
        assert_eq!(mount.mount_path, "/etc/atomic/tls");
        assert_eq!(mount.read_only, Some(true));
        let paths: Vec<_> = sec.env().into_iter().map(|e| e.name).collect();
        assert_eq!(
            paths,
            ["ATOMIC_TLS_CA_CERT", "ATOMIC_TLS_CERT", "ATOMIC_TLS_KEY"]
        );
    }

    #[test]
    fn test_from_lookup_default_key() {
        let sec = WorkerSecurity::from_lookup(|name| match name {
            AUTH_SECRET_ENV => Some("atomic-auth".to_string()),
            _ => None,
        });
        assert_eq!(
            sec.auth_token,
            Some(SecretKeyRef {
                name: "atomic-auth".to_string(),
                key: DEFAULT_AUTH_SECRET_KEY.to_string(),
            })
        );
        assert_eq!(sec.tls_secret, None);
    }

    #[test]
    fn test_env_roundtrip() {
        let sec = WorkerSecurity::default()
            .with_auth_token("a", "k")
            .with_tls_secret("t");
        let env = sec.allocator_env();
        let back = WorkerSecurity::from_lookup(|name| env.get(name).cloned());
        assert_eq!(back, sec);
    }
}
