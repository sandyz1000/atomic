//! Errors raised by graph actions and algorithms.

use atomic_data::error::DataError;

/// Result alias for graph operations.
pub type GraphResult<T> = Result<T, GraphError>;

/// A graph job failed. Algorithms stop at the first failed job instead of treating the
/// missing output as an empty (converged) result.
#[derive(Debug, thiserror::Error)]
pub enum GraphError {
    /// An RDD action (collect, count, take) failed.
    #[error("graph job failed: {0}")]
    Job(#[from] DataError),
    /// A job inside a Pregel superstep failed; the loop stopped at that superstep.
    #[error("pregel superstep {superstep} failed: {source}")]
    Superstep {
        /// Zero-based superstep index.
        superstep: usize,
        /// The underlying job failure.
        source: DataError,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_job_converts() {
        let err: GraphError = DataError::Other("worker lost".into()).into();
        assert!(matches!(err, GraphError::Job(_)));
        assert!(err.to_string().contains("worker lost"));
    }

    #[test]
    fn test_superstep_names_index() {
        let err = GraphError::Superstep {
            superstep: 3,
            source: DataError::Other("boom".into()),
        };
        assert!(err.to_string().contains("superstep 3"));
    }
}
