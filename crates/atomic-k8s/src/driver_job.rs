//! Construction of the Kubernetes `Job` that runs a driver submitted via
//! `atomic submit-k8s`. Kept separate from the allocator's API lifecycle so the spec
//! mapping is testable without a cluster, mirroring [`crate::pod_spec`].

use std::collections::BTreeMap;

use k8s_openapi::api::batch::v1::{Job, JobSpec};
use k8s_openapi::api::core::v1::{
    Container, EmptyDirVolumeSource, EnvVar, PodSpec, PodTemplateSpec, ResourceRequirements,
    Volume, VolumeMount,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;

use crate::security::WorkerSecurity;

/// Shared mount point for the fetched binary in the `--binary` submission path.
const SHARED_VOLUME: &str = "atomic-bin";
const SHARED_DIR: &str = "/atomic";

/// Where to fetch the driver binary from before running it, when the job was submitted
/// with `--binary` instead of a pre-built `--image`. `bootstrap_image` doubles as both
/// the init container (fetch) and main container (exec) image.
pub struct InitFetch {
    pub bootstrap_image: String,
    /// `s3://` location the bootstrap image downloads from.
    pub url: String,
    /// Hex SHA-256 of the staged binary. The bootstrap image refuses to install anything
    /// that hashes differently.
    pub sha256: String,
}

/// Inputs to [`build_driver_job`].
pub struct DriverJobSpec<'a> {
    pub namespace: &'a str,
    /// Ignored when `fetch` is `Some` — the bootstrap image is used for both containers.
    pub image: &'a str,
    pub service_account: Option<&'a str>,
    /// Passed after `"--driver"`.
    pub job_args: &'a [String],
    pub env: BTreeMap<String, String>,
    pub resources: Option<ResourceRequirements>,
    pub ttl_seconds_after_finished: Option<i32>,
    /// `Some` selects the `--binary` submission path (initContainer fetch); `None` runs
    /// `image` directly (the `--image` submission path).
    pub fetch: Option<InitFetch>,
    /// Auth-token Secret and TLS Secret for the driver; also passed on (as
    /// `ATOMIC_K8S_*` env) so the allocator wires the same Secrets into worker pods.
    pub security: WorkerSecurity,
}

/// Build the `Job` for one `atomic submit-k8s` invocation.
pub fn build_driver_job(spec: &DriverJobSpec<'_>, name: &str) -> Job {
    let mut all_env = spec.security.allocator_env();
    all_env.extend(spec.env.clone());
    let mut env = crate::env_vars(&all_env);
    env.extend(spec.security.env());

    let mut args = vec!["--driver".to_string()];
    args.extend(spec.job_args.iter().cloned());

    let (main_image, command, init_containers, volumes, volume_mounts) = match &spec.fetch {
        None => (spec.image.to_string(), None, None, None, None),
        Some(fetch) => {
            let dest = format!("{SHARED_DIR}/app");
            let init = Container {
                name: "fetch".to_string(),
                image: Some(fetch.bootstrap_image.clone()),
                env: Some(vec![
                    EnvVar {
                        name: "ATOMIC_FETCH_URL".to_string(),
                        value: Some(fetch.url.clone()),
                        value_from: None,
                    },
                    EnvVar {
                        name: "ATOMIC_FETCH_DEST".to_string(),
                        value: Some(dest.clone()),
                        value_from: None,
                    },
                    EnvVar {
                        name: "ATOMIC_FETCH_SHA256".to_string(),
                        value: Some(fetch.sha256.clone()),
                        value_from: None,
                    },
                ]),
                volume_mounts: Some(vec![VolumeMount {
                    name: SHARED_VOLUME.to_string(),
                    mount_path: SHARED_DIR.to_string(),
                    ..Default::default()
                }]),
                ..Default::default()
            };
            let volume = Volume {
                name: SHARED_VOLUME.to_string(),
                empty_dir: Some(EmptyDirVolumeSource::default()),
                ..Default::default()
            };
            let mount = VolumeMount {
                name: SHARED_VOLUME.to_string(),
                mount_path: SHARED_DIR.to_string(),
                ..Default::default()
            };
            // Main container execs the fetched binary directly; `command` overrides the
            // bootstrap image's own entrypoint (fetch-and-exit) so it instead runs `dest`,
            // with `args` (`--driver ...`) passed straight through unchanged.
            (
                fetch.bootstrap_image.clone(),
                Some(vec![dest]),
                Some(vec![init]),
                Some(vec![volume]),
                Some(vec![mount]),
            )
        }
    };

    let mut volumes = volumes.unwrap_or_default();
    volumes.extend(spec.security.volumes());
    let mut volume_mounts = volume_mounts.unwrap_or_default();
    volume_mounts.extend(spec.security.volume_mounts());

    let container = Container {
        name: "driver".to_string(),
        image: Some(main_image),
        command,
        args: Some(args),
        env: (!env.is_empty()).then_some(env),
        resources: spec.resources.clone(),
        volume_mounts: (!volume_mounts.is_empty()).then_some(volume_mounts),
        ..Default::default()
    };

    let mut labels = BTreeMap::new();
    labels.insert("atomic.dev/role".to_string(), "driver".to_string());

    Job {
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            namespace: Some(spec.namespace.to_string()),
            labels: Some(labels),
            ..Default::default()
        },
        spec: Some(JobSpec {
            backoff_limit: Some(0),
            ttl_seconds_after_finished: spec.ttl_seconds_after_finished,
            template: PodTemplateSpec {
                metadata: None,
                spec: Some(PodSpec {
                    containers: vec![container],
                    init_containers,
                    volumes: (!volumes.is_empty()).then_some(volumes),
                    service_account_name: spec.service_account.map(str::to_string),
                    restart_policy: Some("Never".to_string()),
                    ..Default::default()
                }),
            },
            ..Default::default()
        }),
        status: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_spec(fetch: Option<InitFetch>) -> DriverJobSpec<'static> {
        DriverJobSpec {
            namespace: "atomic",
            image: "myrepo/atomic:0.1",
            service_account: Some("atomic-driver"),
            job_args: &[],
            env: BTreeMap::new(),
            resources: None,
            ttl_seconds_after_finished: Some(3600),
            fetch,
            security: WorkerSecurity::default(),
        }
    }

    #[test]
    fn image_path_runs() {
        let spec = base_spec(None);
        let job = build_driver_job(&spec, "job-abc");

        assert_eq!(job.metadata.name.as_deref(), Some("job-abc"));
        let job_spec = job.spec.unwrap();
        assert_eq!(job_spec.backoff_limit, Some(0));
        assert_eq!(job_spec.ttl_seconds_after_finished, Some(3600));

        let pod_spec = job_spec.template.spec.unwrap();
        assert_eq!(pod_spec.restart_policy.as_deref(), Some("Never"));
        assert!(pod_spec.init_containers.is_none());
        assert!(pod_spec.volumes.is_none());

        let container = &pod_spec.containers[0];
        assert_eq!(container.image.as_deref(), Some("myrepo/atomic:0.1"));
        assert!(
            container.command.is_none(),
            "--image path must not override the image's own entrypoint"
        );
        assert_eq!(
            container.args.as_ref().unwrap(),
            &vec!["--driver".to_string()]
        );
    }

    #[test]
    fn binary_init_container() {
        let fetch = InitFetch {
            bootstrap_image: "ghcr.io/atomic-rs/bootstrap:0.1".to_string(),
            url: "s3://bucket/prefix/app".to_string(),
            sha256: "ab".repeat(32),
        };
        let spec = base_spec(Some(fetch));
        let job = build_driver_job(&spec, "job-xyz");

        let pod_spec = job.spec.unwrap().template.spec.unwrap();
        let init = &pod_spec.init_containers.as_ref().unwrap()[0];
        assert_eq!(
            init.image.as_deref(),
            Some("ghcr.io/atomic-rs/bootstrap:0.1")
        );
        let init_env = init.env.as_ref().unwrap();
        assert!(init_env.iter().any(|e| e.name == "ATOMIC_FETCH_URL"
            && e.value.as_deref() == Some("s3://bucket/prefix/app")));

        assert!(
            init_env.iter().any(|e| e.name == "ATOMIC_FETCH_SHA256"
                && e.value.as_deref() == Some(&*"ab".repeat(32)))
        );

        let volumes = pod_spec.volumes.as_ref().unwrap();
        assert_eq!(volumes[0].name, SHARED_VOLUME);
        assert!(volumes[0].empty_dir.is_some());

        let container = &pod_spec.containers[0];
        assert_eq!(
            container.image.as_deref(),
            Some("ghcr.io/atomic-rs/bootstrap:0.1")
        );
        assert_eq!(
            container.command.as_ref().unwrap(),
            &vec!["/atomic/app".to_string()],
            "command should exec the fetched binary directly, overriding the bootstrap image's own entrypoint"
        );
        assert_eq!(
            container.args.as_ref().unwrap(),
            &vec!["--driver".to_string()],
            "args must be unpolluted by the fetch destination path"
        );
        assert!(container.volume_mounts.is_some());
    }

    #[test]
    fn args_after_driver() {
        let job_args = vec!["--my-flag".to_string(), "foo".to_string()];
        let mut spec = base_spec(None);
        spec.job_args = &job_args;
        let job = build_driver_job(&spec, "job-args");

        let pod_spec = job.spec.unwrap().template.spec.unwrap();
        assert_eq!(
            pod_spec.containers[0].args.as_ref().unwrap(),
            &vec![
                "--driver".to_string(),
                "--my-flag".to_string(),
                "foo".to_string()
            ]
        );
    }

    #[test]
    fn test_security_wired() {
        let mut spec = base_spec(None);
        spec.security = WorkerSecurity::default()
            .with_auth_token("atomic-auth", "token")
            .with_tls_secret("atomic-tls");
        let job = build_driver_job(&spec, "job-sec");

        let pod_spec = job.spec.unwrap().template.spec.unwrap();
        assert_eq!(pod_spec.volumes.as_ref().unwrap()[0].name, "atomic-tls");
        let container = &pod_spec.containers[0];
        assert_eq!(container.volume_mounts.as_ref().unwrap().len(), 1);
        let env = container.env.as_ref().unwrap();
        assert!(env.iter().any(|e| e.name == "ATOMIC_AUTH_TOKEN"));
        assert!(env.iter().any(
            |e| e.name == "ATOMIC_K8S_AUTH_SECRET" && e.value.as_deref() == Some("atomic-auth")
        ));
        assert!(env.iter().any(|e| e.name == "ATOMIC_K8S_TLS_SECRET"));
    }

    #[test]
    fn test_binary_security_mounts() {
        let fetch = InitFetch {
            bootstrap_image: "b:1".to_string(),
            url: "s3://b/k".to_string(),
            sha256: "00".repeat(32),
        };
        let mut spec = base_spec(Some(fetch));
        spec.security = WorkerSecurity::default().with_tls_secret("atomic-tls");
        let job = build_driver_job(&spec, "job-both");

        let pod_spec = job.spec.unwrap().template.spec.unwrap();
        assert_eq!(pod_spec.volumes.as_ref().unwrap().len(), 2);
        assert_eq!(
            pod_spec.containers[0].volume_mounts.as_ref().unwrap().len(),
            2
        );
    }
}
