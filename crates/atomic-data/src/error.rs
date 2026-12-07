#[derive(thiserror::Error, Debug)]
pub enum DataError {
    #[error("{0}")]
    DowncastFailure(String),

    #[error("{0}")]
    Other(String),

    /// A shuffle reduce task could not fetch a specific map output because its
    /// host is unreachable (e.g. the producing worker died). Carries enough
    /// identity for the scheduler to recompute exactly that lost map partition
    /// from lineage instead of failing the job.
    #[error("fetch failed: shuffle {shuffle_id} map {map_id} on {server_uri}")]
    FetchFailed {
        shuffle_id: usize,
        map_id: usize,
        server_uri: String,
    },

    /// A transport frame declared or carried more payload bytes than the configured cap.
    #[error("frame payload of {len} bytes exceeds the {limit} byte limit")]
    FrameTooLarge { len: usize, limit: usize },

    /// A wire envelope carries a schema version this build does not understand.
    #[error("unsupported wire schema version {found}; this build speaks version {supported}")]
    UnsupportedWireVersion { found: u16, supported: u16 },

    /// Rkyv serialization/deserialization error (wire encoding).
    #[error("wire encoding error: {0}")]
    WireError(#[from] rkyv::rancor::Error),

    /// Filesystem or other I/O failure.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("arrow error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),
}

pub type DataResult<T> = Result<T, DataError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn other_error_displays() {
        let err = DataError::Other("something went wrong".into());
        assert_eq!(err.to_string(), "something went wrong");
    }

    #[test]
    fn downcast_displays() {
        let err = DataError::DowncastFailure("type mismatch".into());
        assert_eq!(err.to_string(), "type mismatch");
    }

    #[test]
    fn base_result_ok() {
        let result: DataResult<u32> = Ok(42);
        assert_eq!(result.ok(), Some(42));
    }

    #[test]
    fn base_result_err() {
        let result: DataResult<u32> = Err(DataError::Other("fail".into()));
        match result {
            Err(e) => assert_eq!(e.to_string(), "fail"),
            Ok(_) => panic!("expected Err"),
        }
    }
}
