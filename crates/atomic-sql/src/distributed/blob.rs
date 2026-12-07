//! The content of a stage's `plan_bytes`.
//!
//! The rkyv envelope treats `plan_bytes` as opaque. The driver fills it with a [`StageBlob`]:
//! the `datafusion-proto` plan, the object stores the plan's file scans resolve through, and the
//! tables its scans read. The worker decodes the blob first, registers the stores with the
//! task's runtime environment, and only then decodes the plan, so file URLs in the plan resolve.
//!
//! A blob carries store specs, which hold no credentials: every worker builds its stores from
//! its own environment.

use std::path::PathBuf;

use prost::Message;

use crate::object_stores::{ObjectStoreError, ObjectStoreSpec, S3Spec, StoreSpec};
use crate::stages::{TableRef, TableSourceKind};

/// Leading bytes of a blob. A bare `datafusion-proto` plan never starts with a zero byte (field
/// number zero is invalid), so bytes without the magic are a plan with no stores or tables.
const MAGIC: [u8; 5] = [0, b'A', b'S', b'B', 1];

const STORE_S3: u32 = 1;
const STORE_LOCAL: u32 = 2;
const SOURCE_RDD_CACHE: u32 = 1;
const SOURCE_STAGE_OUTPUT: u32 = 2;

/// Why a blob could not be read.
#[derive(Debug, thiserror::Error)]
pub enum BlobError {
    #[error("stage blob is corrupt: {0}")]
    Corrupt(String),

    #[error(transparent)]
    Store(#[from] ObjectStoreError),
}

#[derive(Clone, PartialEq, prost::Message)]
struct StoreProto {
    #[prost(string, tag = "1")]
    url: String,
    #[prost(uint32, tag = "2")]
    kind: u32,
    #[prost(string, optional, tag = "3")]
    region: Option<String>,
    #[prost(string, optional, tag = "4")]
    endpoint: Option<String>,
    #[prost(bool, tag = "5")]
    allow_http: bool,
    #[prost(bool, tag = "6")]
    virtual_hosted_style: bool,
    #[prost(string, tag = "7")]
    root: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct TableProto {
    #[prost(uint64, tag = "1")]
    table_id: u64,
    #[prost(uint32, tag = "2")]
    source: u32,
    #[prost(uint64, tag = "3")]
    source_id: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct BlobProto {
    #[prost(message, repeated, tag = "1")]
    stores: Vec<StoreProto>,
    #[prost(message, repeated, tag = "2")]
    tables: Vec<TableProto>,
    #[prost(bytes = "vec", tag = "3")]
    plan: Vec<u8>,
}

/// A stage plan with what a worker needs before it can decode and run it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageBlob {
    /// Object stores to register before the plan is decoded.
    pub stores: Vec<StoreSpec>,
    /// Every table the plan scans. The worker refuses a plan that scans an undeclared one.
    pub tables: Vec<TableRef>,
    /// The `datafusion-proto` plan bytes.
    pub plan: Vec<u8>,
}

impl StageBlob {
    pub fn encode(&self) -> Vec<u8> {
        let proto = BlobProto {
            stores: self.stores.iter().map(store_to_proto).collect(),
            tables: self.tables.iter().map(table_to_proto).collect(),
            plan: self.plan.clone(),
        };
        let mut bytes = Vec::with_capacity(MAGIC.len() + proto.encoded_len());
        bytes.extend_from_slice(&MAGIC);
        bytes.extend_from_slice(&proto.encode_to_vec());
        bytes
    }

    /// Read a blob. Bytes without the blob magic are a bare plan.
    pub fn decode(bytes: &[u8]) -> Result<Self, BlobError> {
        let Some(body) = bytes.strip_prefix(&MAGIC) else {
            return Ok(Self {
                stores: Vec::new(),
                tables: Vec::new(),
                plan: bytes.to_vec(),
            });
        };
        let proto = BlobProto::decode(body).map_err(|e| BlobError::Corrupt(e.to_string()))?;
        Ok(Self {
            stores: proto
                .stores
                .iter()
                .map(store_from_proto)
                .collect::<Result<_, _>>()?,
            tables: proto
                .tables
                .iter()
                .map(table_from_proto)
                .collect::<Result<_, _>>()?,
            plan: proto.plan,
        })
    }
}

fn store_to_proto(store: &StoreSpec) -> StoreProto {
    let mut proto = StoreProto {
        url: store.url().to_string(),
        ..StoreProto::default()
    };
    match store.spec() {
        ObjectStoreSpec::S3(s3) => {
            proto.kind = STORE_S3;
            proto.region = s3.region.clone();
            proto.endpoint = s3.endpoint.clone();
            proto.allow_http = s3.allow_http;
            proto.virtual_hosted_style = s3.virtual_hosted_style;
        }
        ObjectStoreSpec::Local { root } => {
            proto.kind = STORE_LOCAL;
            proto.root = root.to_string_lossy().into_owned();
        }
    }
    proto
}

fn store_from_proto(proto: &StoreProto) -> Result<StoreSpec, BlobError> {
    let spec = match proto.kind {
        STORE_S3 => ObjectStoreSpec::S3(S3Spec {
            region: proto.region.clone(),
            endpoint: proto.endpoint.clone(),
            allow_http: proto.allow_http,
            virtual_hosted_style: proto.virtual_hosted_style,
        }),
        STORE_LOCAL => ObjectStoreSpec::Local {
            root: PathBuf::from(&proto.root),
        },
        other => return Err(BlobError::Corrupt(format!("unknown store kind {other}"))),
    };
    Ok(StoreSpec::new(&proto.url, spec)?)
}

fn table_to_proto(table: &TableRef) -> TableProto {
    let (source, source_id) = match table.kind {
        TableSourceKind::RddCache { rdd_id } => (SOURCE_RDD_CACHE, rdd_id as u64),
        TableSourceKind::StageOutput { shuffle_id } => (SOURCE_STAGE_OUTPUT, shuffle_id as u64),
    };
    TableProto {
        table_id: table.table_id,
        source,
        source_id,
    }
}

fn table_from_proto(proto: &TableProto) -> Result<TableRef, BlobError> {
    let id = usize::try_from(proto.source_id)
        .map_err(|_| BlobError::Corrupt("table source id exceeds usize".into()))?;
    let kind = match proto.source {
        SOURCE_RDD_CACHE => TableSourceKind::RddCache { rdd_id: id },
        SOURCE_STAGE_OUTPUT => TableSourceKind::StageOutput { shuffle_id: id },
        other => return Err(BlobError::Corrupt(format!("unknown table source {other}"))),
    };
    Ok(TableRef {
        table_id: proto.table_id,
        kind,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s3_store() -> StoreSpec {
        let spec = ObjectStoreSpec::s3()
            .region("eu-west-1")
            .endpoint("http://rustfs:9100")
            .allow_http(true)
            .virtual_hosted_style(false);
        StoreSpec::new("s3://warehouse", spec.into()).expect("spec")
    }

    fn tables() -> Vec<TableRef> {
        vec![
            TableRef {
                table_id: 1,
                kind: TableSourceKind::RddCache { rdd_id: 5 },
            },
            TableRef {
                table_id: 2,
                kind: TableSourceKind::StageOutput {
                    shuffle_id: 1 << 34,
                },
            },
        ]
    }

    #[test]
    fn roundtrip() {
        let blob = StageBlob {
            stores: vec![s3_store()],
            tables: tables(),
            plan: vec![10, 20, 30],
        };
        assert_eq!(StageBlob::decode(&blob.encode()).expect("decode"), blob);
    }

    #[test]
    fn bare_plan() {
        let blob = StageBlob::decode(&[10, 4, 1, 2, 3, 4]).expect("decode");
        assert_eq!(blob.plan, vec![10, 4, 1, 2, 3, 4]);
        assert!(blob.stores.is_empty() && blob.tables.is_empty());
    }

    #[test]
    fn truncated_rejected() {
        let blob = StageBlob {
            stores: vec![s3_store()],
            tables: tables(),
            plan: vec![1; 64],
        };
        let bytes = blob.encode();
        assert!(StageBlob::decode(&bytes[..bytes.len() - 20]).is_err());
    }

    #[test]
    fn unknown_scheme_rejected() {
        let proto = BlobProto {
            stores: vec![StoreProto {
                url: "ftp://host".into(),
                kind: STORE_S3,
                ..StoreProto::default()
            }],
            ..BlobProto::default()
        };
        let mut bytes = MAGIC.to_vec();
        bytes.extend(proto.encode_to_vec());
        assert!(matches!(
            StageBlob::decode(&bytes),
            Err(BlobError::Store(ObjectStoreError::UnknownScheme { .. }))
        ));
    }
}
