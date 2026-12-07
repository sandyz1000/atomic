//! Pure construction of the Kubernetes `Pod` object for one dedicated worker, plus
//! the readiness check used while waiting for it to come up. Kept separate from the
//! allocator's API lifecycle so the spec mapping is testable without a cluster.

use std::collections::BTreeMap;

use atomic_scheduler::{AllocatorError, AllocatorResult, ResourceProfile};
use k8s_openapi::api::core::v1::{
    Affinity, Container, ContainerPort, Pod, PodSpec, Probe, ResourceRequirements, TCPSocketAction,
    Toleration,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{ObjectMeta, OwnerReference};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;

use crate::security::WorkerSecurity;

/// Label carrying the per-allocation id; `release` deletes by this selector.
pub const ALLOC_ID_LABEL: &str = "atomic.dev/alloc-id";
/// Label marking every Atomic-managed worker pod.
pub const ROLE_LABEL: &str = "atomic.dev/role";

/// Driver pod identity used as an `OwnerReference` so Kubernetes garbage-collects
/// worker pods when the driver pod is deleted.
#[derive(Debug, Clone)]
pub struct DriverOwner {
    pub name: String,
    pub uid: String,
}

/// Inputs to [`build_pod`] that are constant across a job's workers.
pub(crate) struct PodTemplate<'a> {
    pub namespace: &'a str,
    pub image: &'a str,
    pub service_account: Option<&'a str>,
    pub task_port: u16,
    pub command: &'a [String],
    pub owner: Option<&'a DriverOwner>,
    pub security: &'a WorkerSecurity,
}

/// Build the `Pod` for worker `index` of allocation `alloc_id`.
pub(crate) fn build_pod(
    tmpl: &PodTemplate<'_>,
    alloc_id: &str,
    index: usize,
    profile: &ResourceProfile,
) -> AllocatorResult<Pod> {
    let mut labels = BTreeMap::new();
    labels.insert(ROLE_LABEL.to_string(), "worker".to_string());
    labels.insert(ALLOC_ID_LABEL.to_string(), alloc_id.to_string());
    for (k, v) in &profile.labels {
        labels.insert(k.clone(), v.clone());
    }

    let mut env = crate::env_vars(&profile.env);
    // A profile that sets one of these itself wins over the cluster-wide Secret wiring.
    env.extend(
        tmpl.security
            .env()
            .into_iter()
            .filter(|e| !profile.env.contains_key(&e.name)),
    );
    let volume_mounts = tmpl.security.volume_mounts();
    let volumes = tmpl.security.volumes();

    let tolerations: Option<Vec<Toleration>> = match &profile.tolerations {
        Some(v) => Some(
            serde_json::from_value(v.clone())
                .map_err(|e| AllocatorError::Provision(format!("invalid tolerations: {e}")))?,
        ),
        None => None,
    };
    let affinity: Option<Affinity> = match &profile.affinity {
        Some(v) => Some(
            serde_json::from_value(v.clone())
                .map_err(|e| AllocatorError::Provision(format!("invalid affinity: {e}")))?,
        ),
        None => None,
    };
    let node_selector = (!profile.node_selector.is_empty()).then(|| profile.node_selector.clone());

    let container = Container {
        name: "worker".to_string(),
        image: Some(tmpl.image.to_string()),
        command: (!tmpl.command.is_empty()).then(|| tmpl.command.to_vec()),
        // The worker role is selected by these flags; AtomicApp::build reads them.
        args: Some(vec![
            "--worker".to_string(),
            "--port".to_string(),
            tmpl.task_port.to_string(),
        ]),
        ports: Some(vec![ContainerPort {
            container_port: i32::from(tmpl.task_port),
            ..Default::default()
        }]),
        resources: Some(build_resources(profile)),
        env: (!env.is_empty()).then_some(env),
        readiness_probe: Some(readiness_probe(tmpl.task_port)),
        volume_mounts: (!volume_mounts.is_empty()).then_some(volume_mounts),
        ..Default::default()
    };

    let owner_references = tmpl.owner.map(|o| {
        vec![OwnerReference {
            api_version: "v1".to_string(),
            kind: "Pod".to_string(),
            name: o.name.clone(),
            uid: o.uid.clone(),
            controller: Some(false),
            block_owner_deletion: Some(false),
        }]
    });

    Ok(Pod {
        metadata: ObjectMeta {
            name: Some(format!("atomic-worker-{alloc_id}-{index}")),
            namespace: Some(tmpl.namespace.to_string()),
            labels: Some(labels),
            owner_references,
            ..Default::default()
        },
        spec: Some(PodSpec {
            containers: vec![container],
            volumes: (!volumes.is_empty()).then_some(volumes),
            service_account_name: tmpl.service_account.map(str::to_string),
            node_selector,
            tolerations,
            affinity,
            // Dedicated, single-job pods: never restart, the driver recreates if needed.
            restart_policy: Some("Never".to_string()),
            ..Default::default()
        }),
        ..Default::default()
    })
}

/// The pod is `Ready` only once the task port accepts connections, so [`ready_ip`] never
/// hands the driver an endpoint that is not listening yet.
fn readiness_probe(task_port: u16) -> Probe {
    Probe {
        tcp_socket: Some(TCPSocketAction {
            port: IntOrString::Int(i32::from(task_port)),
            host: None,
        }),
        initial_delay_seconds: Some(1),
        period_seconds: Some(1),
        timeout_seconds: Some(1),
        failure_threshold: Some(3),
        ..Default::default()
    }
}

fn build_resources(profile: &ResourceProfile) -> ResourceRequirements {
    let mut requests = BTreeMap::new();
    let mut limits = BTreeMap::new();
    if let Some(c) = &profile.cpu_request {
        requests.insert("cpu".to_string(), Quantity(c.clone()));
    }
    if let Some(c) = &profile.cpu_limit {
        limits.insert("cpu".to_string(), Quantity(c.clone()));
    }
    if let Some(m) = &profile.mem_request {
        requests.insert("memory".to_string(), Quantity(m.clone()));
    }
    if let Some(m) = &profile.mem_limit {
        limits.insert("memory".to_string(), Quantity(m.clone()));
    }
    // Extended resources (e.g. nvidia.com/gpu) must appear in both requests and
    // limits to be admitted by the device-plugin scheduler.
    for (k, v) in &profile.extended {
        requests.insert(k.clone(), Quantity(v.clone()));
        limits.insert(k.clone(), Quantity(v.clone()));
    }
    ResourceRequirements {
        requests: (!requests.is_empty()).then_some(requests),
        limits: (!limits.is_empty()).then_some(limits),
        ..Default::default()
    }
}

/// Return the pod's IP once it is `Running` and its `Ready` condition is `True` (which the
/// readiness probe ties to the task port listening), else `None` (still coming up).
pub(crate) fn ready_ip(pod: &Pod) -> Option<String> {
    let status = pod.status.as_ref()?;
    if status.phase.as_deref() != Some("Running") {
        return None;
    }
    let ready = status
        .conditions
        .as_ref()
        .is_some_and(|cs| cs.iter().any(|c| c.type_ == "Ready" && c.status == "True"));
    if !ready {
        return None;
    }
    status.pod_ip.clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pod_alloc_labels() {
        let tmpl = PodTemplate {
            namespace: "atomic",
            image: "atomic:latest",
            service_account: Some("atomic-driver"),
            task_port: 10001,
            command: &[],
            owner: None,
            security: &WorkerSecurity::default(),
        };
        let profile = ResourceProfile::new(1)
            .with_cpu("4", "8")
            .with_memory("8Gi", "16Gi")
            .with_gpu(1)
            .with_node_selector("pool", "gpu");
        let pod = build_pod(&tmpl, "abc", 0, &profile).unwrap();

        let labels = pod.metadata.labels.unwrap();
        assert_eq!(labels.get(ALLOC_ID_LABEL).map(String::as_str), Some("abc"));
        assert_eq!(labels.get(ROLE_LABEL).map(String::as_str), Some("worker"));

        let spec = pod.spec.unwrap();
        assert_eq!(
            spec.node_selector.unwrap().get("pool").map(String::as_str),
            Some("gpu")
        );
        let reqs = spec.containers[0]
            .resources
            .as_ref()
            .unwrap()
            .requests
            .as_ref()
            .unwrap();
        assert_eq!(reqs.get("cpu").unwrap().0, "4");
        assert_eq!(reqs.get("nvidia.com/gpu").unwrap().0, "1");
        assert_eq!(
            spec.containers[0].args.as_ref().unwrap(),
            &vec![
                "--worker".to_string(),
                "--port".to_string(),
                "10001".to_string()
            ]
        );
    }

    fn plain_template(security: &WorkerSecurity) -> PodTemplate<'_> {
        PodTemplate {
            namespace: "atomic",
            image: "atomic:1",
            service_account: None,
            task_port: 10001,
            command: &[],
            owner: None,
            security,
        }
    }

    #[test]
    fn test_readiness_task_port() {
        let security = WorkerSecurity::default();
        let pod = build_pod(
            &plain_template(&security),
            "abc",
            0,
            &ResourceProfile::new(1),
        )
        .unwrap();
        let probe = pod.spec.unwrap().containers[0]
            .readiness_probe
            .clone()
            .unwrap();
        assert_eq!(
            probe.tcp_socket.unwrap().port,
            IntOrString::Int(10001),
            "readiness must check the task port"
        );
    }

    #[test]
    fn test_no_secrets_no_volumes() {
        let security = WorkerSecurity::default();
        let pod = build_pod(
            &plain_template(&security),
            "abc",
            0,
            &ResourceProfile::new(1),
        )
        .unwrap();
        let spec = pod.spec.unwrap();
        assert!(spec.volumes.is_none());
        assert!(spec.containers[0].volume_mounts.is_none());
        assert!(spec.containers[0].env.is_none());
    }

    #[test]
    fn test_auth_secret_env() {
        let security = WorkerSecurity::default().with_auth_token("atomic-auth", "token");
        let pod = build_pod(
            &plain_template(&security),
            "abc",
            0,
            &ResourceProfile::new(1),
        )
        .unwrap();
        let env = pod.spec.unwrap().containers[0].env.clone().unwrap();
        let token = env.iter().find(|e| e.name == "ATOMIC_AUTH_TOKEN").unwrap();
        assert_eq!(
            token
                .value_from
                .as_ref()
                .unwrap()
                .secret_key_ref
                .as_ref()
                .unwrap()
                .name,
            "atomic-auth"
        );
    }

    #[test]
    fn test_tls_volume_mounted() {
        let security = WorkerSecurity::default().with_tls_secret("atomic-tls");
        let pod = build_pod(
            &plain_template(&security),
            "abc",
            0,
            &ResourceProfile::new(1),
        )
        .unwrap();
        let spec = pod.spec.unwrap();
        let volume = &spec.volumes.as_ref().unwrap()[0];
        let mount = &spec.containers[0].volume_mounts.as_ref().unwrap()[0];
        assert_eq!(volume.name, mount.name);
        assert_eq!(mount.read_only, Some(true));
    }
}
