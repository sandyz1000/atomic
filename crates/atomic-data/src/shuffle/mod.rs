pub mod cache;
pub mod config;
pub mod error;
pub mod fetcher;
pub(crate) mod http_pool;
pub mod manager;
pub mod map_output;
pub(crate) mod map_output_server;
pub(crate) mod map_output_slots;
pub mod traffic;

use http_body_util::Full;
use hyper::body::Bytes;

pub type Body = Full<Bytes>;

// Re-export commonly used types
pub use cache::{DashMapShuffleCache, ShuffleCache, SpillableShuffleCache};
pub use config::ShuffleConfig;
pub use manager::ShuffleManager;
pub use map_output::{MapOutputTracker, reduce_partitions_of};
