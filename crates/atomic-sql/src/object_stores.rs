//! Object stores for distributed SQL scans.
//!
//! A store is described by a [`StoreSpec`]: a URL such as `s3://bucket` and the non-secret
//! settings needed to reach it. The driver registers the store with its session. The spec rides
//! to the workers inside the stage plan blob, and every worker builds its own store from it.
//!
//! No credential is part of a spec, a plan or an error message. The S3 builder reads access
//! keys, session tokens, web identity files and instance profiles from the environment of the
//! process that builds the store, so each worker uses the credentials it was started with.

use std::path::PathBuf;
use std::sync::Arc;

use datafusion::execution::runtime_env::RuntimeEnv;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use url::Url;

/// Environment variable that must be `1` for a [`ObjectStoreSpec::Local`] spec to be accepted.
/// Local specs exist for tests and development; a production cluster leaves it unset.
pub const ALLOW_LOCAL_STORE_SPEC_ENV: &str = "ATOMIC_ALLOW_LOCAL_STORE_SPEC";

/// URL scheme of [`ObjectStoreSpec::S3`] stores.
pub const S3_SCHEME: &str = "s3";

/// URL scheme of [`ObjectStoreSpec::Local`] stores.
pub const LOCAL_SCHEME: &str = "local";

/// Why a store spec was refused or a store could not be built.
#[derive(Debug, thiserror::Error)]
pub enum ObjectStoreError {
    /// The URL's scheme is not one this build can register a store for.
    #[error("unknown object store scheme '{scheme}' (supported: s3, and local when allowed)")]
    UnknownScheme { scheme: String },

    /// The URL is not of the form `scheme://bucket`.
    #[error("invalid object store URL '{url}': {reason}")]
    InvalidUrl { url: String, reason: String },

    /// A local spec was given and the process does not allow them.
    #[error("local store specs are disabled; set {ALLOW_LOCAL_STORE_SPEC_ENV}=1 to allow them")]
    LocalNotAllowed,

    /// The store could not be built, for example from a malformed setting.
    #[error("cannot build the object store for '{url}': {reason}")]
    Build { url: String, reason: String },
}

/// The non-secret settings of an S3-compatible store.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct S3Spec {
    /// The bucket's region. When unset the builder reads `AWS_REGION` from the environment.
    pub region: Option<String>,
    /// A custom endpoint such as `http://rustfs:9100`. When unset the AWS endpoint is used.
    pub endpoint: Option<String>,
    /// Allow plain HTTP endpoints. Needed for a local RustFS.
    pub allow_http: bool,
    /// Address the bucket as `bucket.host` instead of `host/bucket`.
    pub virtual_hosted_style: bool,
}

impl S3Spec {
    pub fn region(mut self, region: impl Into<String>) -> Self {
        self.region = Some(region.into());
        self
    }

    pub fn endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = Some(endpoint.into());
        self
    }

    pub fn allow_http(mut self, allow: bool) -> Self {
        self.allow_http = allow;
        self
    }

    pub fn virtual_hosted_style(mut self, enabled: bool) -> Self {
        self.virtual_hosted_style = enabled;
        self
    }
}

/// How to reach an object store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjectStoreSpec {
    /// An S3-compatible bucket. Credentials come from the environment of the building process.
    S3(S3Spec),
    /// A directory on the building process's filesystem, addressed as `local://name/path`.
    /// Accepted only when [`ALLOW_LOCAL_STORE_SPEC_ENV`] is `1`.
    Local { root: PathBuf },
}

impl ObjectStoreSpec {
    /// An S3 spec with default settings.
    pub fn s3() -> S3Spec {
        S3Spec::default()
    }

    fn scheme(&self) -> &'static str {
        match self {
            Self::S3(_) => S3_SCHEME,
            Self::Local { .. } => LOCAL_SCHEME,
        }
    }
}

impl From<S3Spec> for ObjectStoreSpec {
    fn from(spec: S3Spec) -> Self {
        Self::S3(spec)
    }
}

/// A store to register: where it is addressed and how to build it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreSpec {
    /// `scheme://authority`, with no path.
    url: Url,
    spec: ObjectStoreSpec,
}

impl StoreSpec {
    /// Validate `scheme_url` against `spec`.
    ///
    /// # Errors
    ///
    /// [`ObjectStoreError::UnknownScheme`] for a scheme no spec kind handles,
    /// [`ObjectStoreError::InvalidUrl`] for a URL that is not `scheme://bucket` or whose scheme
    /// does not belong to the spec, and [`ObjectStoreError::LocalNotAllowed`] for a local spec
    /// in a process that does not allow them.
    pub fn new(scheme_url: &str, spec: ObjectStoreSpec) -> Result<Self, ObjectStoreError> {
        let invalid = |reason: &str| ObjectStoreError::InvalidUrl {
            url: scheme_url.to_string(),
            reason: reason.to_string(),
        };
        let url = Url::parse(scheme_url).map_err(|e| invalid(&e.to_string()))?;
        if ![S3_SCHEME, LOCAL_SCHEME].contains(&url.scheme()) {
            return Err(ObjectStoreError::UnknownScheme {
                scheme: url.scheme().to_string(),
            });
        }
        if url.scheme() != spec.scheme() {
            return Err(invalid(&format!(
                "the scheme must be '{}' for this spec",
                spec.scheme()
            )));
        }
        if url.host_str().is_none_or(str::is_empty) {
            return Err(invalid("a bucket name is required"));
        }
        if !matches!(url.path(), "" | "/") || url.query().is_some() || url.fragment().is_some() {
            return Err(invalid("the URL must name a bucket, without a path"));
        }
        if matches!(spec, ObjectStoreSpec::Local { .. }) && !local_specs_allowed() {
            return Err(ObjectStoreError::LocalNotAllowed);
        }
        Ok(Self { url, spec })
    }

    /// The store's URL, `scheme://bucket`.
    pub fn url(&self) -> &Url {
        &self.url
    }

    pub fn spec(&self) -> &ObjectStoreSpec {
        &self.spec
    }

    /// Build the store in this process. S3 stores read their credentials from the environment.
    pub fn build(&self) -> Result<Arc<dyn ObjectStore>, ObjectStoreError> {
        let build = |reason: String| ObjectStoreError::Build {
            url: self.url.to_string(),
            reason,
        };
        match &self.spec {
            ObjectStoreSpec::S3(s3) => {
                let bucket = self.url.host_str().unwrap_or_default();
                let mut builder = AmazonS3Builder::from_env()
                    .with_bucket_name(bucket)
                    .with_allow_http(s3.allow_http)
                    .with_virtual_hosted_style_request(s3.virtual_hosted_style);
                if let Some(region) = &s3.region {
                    builder = builder.with_region(region);
                }
                if let Some(endpoint) = &s3.endpoint {
                    builder = builder.with_endpoint(endpoint);
                }
                Ok(Arc::new(builder.build().map_err(|e| build(e.to_string()))?))
            }
            ObjectStoreSpec::Local { root } => {
                if !local_specs_allowed() {
                    return Err(ObjectStoreError::LocalNotAllowed);
                }
                let store =
                    LocalFileSystem::new_with_prefix(root).map_err(|e| build(e.to_string()))?;
                Ok(Arc::new(store))
            }
        }
    }

    /// Build the store and register it with `env`, so URLs under [`url`](Self::url) resolve
    /// through it.
    pub fn register(&self, env: &RuntimeEnv) -> Result<(), ObjectStoreError> {
        env.register_object_store(&self.url, self.build()?);
        Ok(())
    }
}

fn local_specs_allowed() -> bool {
    std::env::var(ALLOW_LOCAL_STORE_SPEC_ENV).is_ok_and(|value| value == "1")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local(root: &str) -> ObjectStoreSpec {
        ObjectStoreSpec::Local { root: root.into() }
    }

    #[test]
    fn unknown_scheme() {
        let error = StoreSpec::new("gs://bucket", ObjectStoreSpec::s3().into()).unwrap_err();
        assert!(matches!(error, ObjectStoreError::UnknownScheme { scheme } if scheme == "gs"));
    }

    #[test]
    fn scheme_must_match() {
        let error = StoreSpec::new("local://x", ObjectStoreSpec::s3().into()).unwrap_err();
        assert!(matches!(error, ObjectStoreError::InvalidUrl { .. }));
    }

    #[test]
    fn bucket_required() {
        for url in ["s3://", "s3:///path", "s3://bucket/prefix", "s3://b?x=1"] {
            let error = StoreSpec::new(url, ObjectStoreSpec::s3().into()).unwrap_err();
            assert!(
                matches!(error, ObjectStoreError::InvalidUrl { .. }),
                "{url}: {error}"
            );
        }
    }

    #[test]
    fn s3_builds_offline() {
        let spec = ObjectStoreSpec::s3()
            .region("us-east-1")
            .endpoint("http://127.0.0.1:9000")
            .allow_http(true);
        let store = StoreSpec::new("s3://bucket", spec.into()).expect("spec");
        store
            .build()
            .expect("an S3 store builds without contacting AWS");
    }

    #[test]
    fn spec_has_no_secrets() {
        let spec = ObjectStoreSpec::s3()
            .region("eu-west-1")
            .endpoint("http://m:9");
        let store = StoreSpec::new("s3://bucket", spec.into()).expect("spec");
        let text = format!("{store:?}");
        for word in ["secret", "token", "access_key"] {
            assert!(!text.to_lowercase().contains(word), "{text}");
        }
    }

    #[test]
    fn local_needs_flag() {
        // The flag is read from the process environment; this test only checks the refusal,
        // which holds unless the whole test run sets it.
        if local_specs_allowed() {
            return;
        }
        let error = StoreSpec::new("local://t", local("/tmp")).unwrap_err();
        assert!(matches!(error, ObjectStoreError::LocalNotAllowed));
    }
}
