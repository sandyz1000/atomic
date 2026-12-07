use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use crate::distributed::{WireDecode, WireEncode};
use crate::shuffle::error::NetworkError;
use crate::shuffle::map_output_server::{MapOutputServerHandle, spawn_shuffling_server};
use crate::shuffle::map_output_slots::{self, claim_fetch, fetch_pending};
use crate::tls::TlsContext;
use dashmap::{DashMap, DashSet};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use thiserror::Error;
use tokio::net::TcpStream;

type Result<T> = std::result::Result<T, MapOutputError>;

// const CAPNP_BUF_READ_OPTS: ReaderOptions = ReaderOptions {
//     traversal_limit_in_words: std::u64::MAX,
//     nesting_limit: 64,
// };

/// The key is the shuffle_id
pub type ServerUris = Arc<DashMap<usize, Vec<Option<String>>>>;

/// Trait for map output tracking
///
/// This abstracts the mechanism for tracking where shuffle outputs are located,
/// allowing the fetcher to find and retrieve shuffle data from various sources.
// Starts the server in master node and client in slave nodes. Similar to cache tracker.
#[derive(Clone, Debug)]
pub struct MapOutputTracker {
    is_master: bool,
    pub map_output_uris: ServerUris,
    fetching: Arc<DashSet<usize>>,
    generation: Arc<Mutex<i64>>,
    master_addr: SocketAddr,
    /// Adaptive coalescing result: shuffle_id → coalesced reduce partition count.
    /// Set by the scheduler after the map stage completes (if coalescing is configured).
    /// Queried by `ShuffledRdd::number_of_splits()` and `ShuffleFetcher::fetch`.
    pub coalesced_parts: Arc<DashMap<usize, usize>>,
    server_handle: Arc<Mutex<Option<MapOutputServerHandle>>>,
    /// Mutual-TLS identity for the tracker server and client. `None` falls back to the
    /// process-wide identity ([`crate::env::get_tls`]); with neither the tracker is plaintext.
    tls: Option<Arc<TlsContext>>,
}

// Only master_addr doesn't have a default.
impl Default for MapOutputTracker {
    fn default() -> Self {
        MapOutputTracker {
            is_master: Default::default(),
            map_output_uris: Default::default(),
            fetching: Default::default(),
            generation: Default::default(),
            master_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), 0),
            coalesced_parts: Arc::new(DashMap::new()),
            server_handle: Arc::new(Mutex::new(None)),
            tls: None,
        }
    }
}

impl MapOutputTracker {
    pub fn new(is_master: bool, master_addr: SocketAddr) -> Self {
        Self::new_with_tls(is_master, master_addr, None)
    }

    /// Like [`new`](Self::new) with an explicit mutual-TLS identity for the server (master)
    /// or client (every other process).
    pub fn new_with_tls(
        is_master: bool,
        master_addr: SocketAddr,
        tls: Option<Arc<TlsContext>>,
    ) -> Self {
        let output_tracker = MapOutputTracker {
            is_master,
            map_output_uris: Arc::new(DashMap::new()),
            fetching: Arc::new(DashSet::new()),
            generation: Arc::new(Mutex::new(0)),
            master_addr,
            coalesced_parts: Arc::new(DashMap::new()),
            server_handle: Arc::new(Mutex::new(None)),
            tls,
        };
        output_tracker.server();
        output_tracker
    }

    /// Record the coalesced reduce partition count for a shuffle stage.
    /// Called by the scheduler after all shuffle-map tasks complete.
    pub fn set_coalesced_partitions(&self, shuffle_id: usize, n: usize) {
        self.coalesced_parts.insert(shuffle_id, n);
    }

    /// Return the coalesced reduce partition count, if adaptive coalescing ran for this shuffle.
    pub fn get_coalesced_partitions(&self, shuffle_id: usize) -> Option<usize> {
        self.coalesced_parts.get(&shuffle_id).map(|v| *v)
    }

    async fn client(&self, shuffle_id: usize) -> Result<Vec<Option<String>>> {
        log::debug!(
            "connecting to master to fetch shuffle task #{} data hosts",
            shuffle_id
        );

        // Serialize the shuffle_id request
        let shuffle_id_bytes = shuffle_id
            .encode_wire()
            .map_err(|e| NetworkError::Wire(e.to_string()))?;

        let tls = self.tls.clone().or_else(crate::env::get_tls);
        let scheme = if tls.is_some() { "https" } else { "http" };
        let peer = self.master_addr.to_string();
        let server = format!("{scheme}://{peer}");
        let uri: hyper::Uri = format!("{server}/shuffle")
            .parse()
            .map_err(NetworkError::from)?;
        let request = || -> Result<hyper::Request<Full<Bytes>>> {
            let mut builder = hyper::Request::builder()
                .method(hyper::Method::POST)
                .uri(uri.clone())
                .header("content-type", "application/octet-stream");
            if let Some(token) = crate::env::get_auth_token() {
                builder = builder.header(hyper::header::AUTHORIZATION, format!("Bearer {token}"));
            }
            Ok(builder
                .body(Full::new(Bytes::from(shuffle_id_bytes.clone())))
                .map_err(NetworkError::from)?)
        };

        // A pooled connection may have been closed by the master while idle; any failure on
        // one falls through to a new connection.
        let mut reply = None;
        if let Some(mut sender) = super::http_pool::take(&server) {
            match Self::exchange(&mut sender, request()?, &peer).await {
                Ok(done) => {
                    super::http_pool::put(&server, sender);
                    reply = Some(done);
                }
                Err(e) => log::debug!("pooled tracker connection failed ({e}); reconnecting"),
            }
        }
        let (status, body_bytes) = match reply {
            Some(done) => done,
            None => {
                let mut sender = self.connect(tls).await?;
                let done = Self::exchange(&mut sender, request()?, &peer).await?;
                super::http_pool::put(&server, sender);
                done
            }
        };

        if status != hyper::StatusCode::OK {
            return Err(MapOutputError::NetworkError(NetworkError::HttpError(
                format!("Server returned error: {status}"),
            )));
        }

        // Deserialize the Vec<String> response
        let locs: Vec<String> = Vec::<String>::decode_wire(&body_bytes)
            .map_err(|e| NetworkError::Wire(e.to_string()))?;

        log::debug!(
            "received {} locations for shuffle task #{}",
            locs.len(),
            shuffle_id
        );
        // The master reports a cleared map slot as an empty string so positions stay
        // aligned with `map_id`.
        Ok(locs
            .into_iter()
            .map(|uri| (!uri.is_empty()).then_some(uri))
            .collect())
    }

    /// Dial the master and complete the HTTP handshake, over TLS when `tls` is set.
    ///
    /// The connect is bounded: a missing or unreachable master for an unregistered shuffle is
    /// a hard error, not a slow consumer, so it fails fast instead of retrying forever
    /// against a `0.0.0.0:0` placeholder. A shortage of local ports or descriptors passes as
    /// sockets leave `TIME_WAIT`, so it backs off and retries a few times longer.
    async fn connect(
        &self,
        tls: Option<Arc<TlsContext>>,
    ) -> Result<hyper::client::conn::http1::SendRequest<Full<Bytes>>> {
        const MAX_CONNECT_ATTEMPTS: u32 = 30;
        let mut remaining = MAX_CONNECT_ATTEMPTS;
        let mut local = crate::local_resource::Backoff::new();
        let stream = loop {
            match TcpStream::connect(self.master_addr).await {
                Ok(s) => break s,
                Err(e) if crate::local_resource::is_local_resource_error(&e) => {
                    let Some(delay) = local.next_delay() else {
                        return Err(MapOutputError::NetworkError(
                            NetworkError::LocalResourceExhausted(format!(
                                "cannot connect to master {}: {e}",
                                self.master_addr
                            )),
                        ));
                    };
                    tokio::time::sleep(delay).await;
                }
                Err(_) if remaining > 0 => {
                    remaining -= 1;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => {
                    return Err(MapOutputError::NetworkError(
                        NetworkError::MasterUnreachable(format!(
                            "master {} unreachable after {MAX_CONNECT_ATTEMPTS} tries: {e}",
                            self.master_addr
                        )),
                    ));
                }
            }
        };
        let peer = self.master_addr.to_string();
        let to_error = |e: hyper::Error| match crate::tls::classify_chain(&peer, &e) {
            Some(tls) => NetworkError::from(tls),
            None => NetworkError::from(e),
        };
        match tls {
            Some(tls) => {
                let tls_stream = tls
                    .connect(&self.master_addr.ip().to_string(), stream)
                    .await
                    .map_err(NetworkError::from)?;
                Self::handshake(TokioIo::new(tls_stream), to_error).await
            }
            None => Self::handshake(TokioIo::new(stream), to_error).await,
        }
    }

    async fn handshake<IO>(
        io: TokioIo<IO>,
        to_error: impl Fn(hyper::Error) -> NetworkError,
    ) -> Result<hyper::client::conn::http1::SendRequest<Full<Bytes>>>
    where
        IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let (sender, conn) = hyper::client::conn::http1::handshake(io)
            .await
            .map_err(to_error)?;
        tokio::spawn(async move {
            if let Err(err) = conn.await {
                log::debug!("tracker connection ended: {err:?}");
            }
        });
        Ok(sender)
    }

    /// One request over `sender`, with the whole response body read so the connection can be
    /// reused. A TLS failure hidden in the error chain (the master rejected this process's
    /// identity, or is not speaking TLS) becomes typed.
    async fn exchange(
        sender: &mut hyper::client::conn::http1::SendRequest<Full<Bytes>>,
        req: hyper::Request<Full<Bytes>>,
        peer: &str,
    ) -> Result<(hyper::StatusCode, Bytes)> {
        let to_error = |e: hyper::Error| match crate::tls::classify_chain(peer, &e) {
            Some(tls) => NetworkError::from(tls),
            None => NetworkError::from(e),
        };
        let resp = sender.send_request(req).await.map_err(to_error)?;
        let status = resp.status();
        let body = resp
            .into_body()
            .collect()
            .await
            .map_err(to_error)?
            .to_bytes();
        Ok((status, body))
    }

    fn server(&self) {
        if !self.is_master {
            return;
        }
        log::debug!("map output tracker server starting");
        let handle = spawn_shuffling_server(
            self.master_addr,
            self.map_output_uris.clone(),
            self.tls.clone().or_else(crate::env::get_tls),
        );
        *self.server_handle.lock() = Some(handle);
    }

    pub async fn shutdown_server(&self) {
        let handle = self.server_handle.lock().take();
        if let Some(handle) = handle {
            handle.shutdown().await;
        }
    }

    pub fn register_shuffle(&self, shuffle_id: usize, num_maps: usize) {
        log::debug!("inside register shuffle");
        if !map_output_slots::register_shuffle(&*self.map_output_uris, shuffle_id, num_maps) {
            log::debug!("map tracker register shuffle none");
            return;
        }
        log::debug!(
            "map_output_uris after register_shuffle {:?}",
            self.map_output_uris
        );
    }

    pub fn register_map_output(
        &self,
        shuffle_id: usize,
        map_id: usize,
        server_uri: String,
    ) -> Result<()> {
        log::debug!(
            "registering map output from shuffle task #{} with map id #{} at server: {}",
            shuffle_id,
            map_id,
            server_uri
        );
        map_output_slots::register_output(&*self.map_output_uris, shuffle_id, map_id, server_uri)
    }

    pub fn register_map_outputs(&self, shuffle_id: usize, locs: Vec<Option<String>>) {
        log::debug!(
            "registering map outputs inside map output tracker for shuffle id #{}: {:?}",
            shuffle_id,
            locs
        );
        map_output_slots::SlotStore::replace(&*self.map_output_uris, shuffle_id, locs);
    }

    /// Remove all map output URIs for `shuffle_id`.
    ///
    /// Called when a shuffle-map stage fails fatally so the scheduler can re-run
    /// the full map stage and re-register fresh URIs.
    pub fn unregister_shuffle(&self, shuffle_id: usize) {
        self.map_output_uris.remove(&shuffle_id);
        self.increment_generation();
        log::debug!("MapOutputTracker: unregistered shuffle_id={}", shuffle_id);
    }

    pub fn unregister_map_output(&self, shuffle_id: usize, map_id: usize, server_uri: String) {
        // Bounds-safe: an out-of-range map_id is a no-op.
        if map_output_slots::clear_if_holds(&*self.map_output_uris, shuffle_id, map_id, &server_uri)
            .is_some()
        {
            self.increment_generation();
        }
    }

    /// Invalidate every map output served by `host` (an IP string) across all
    /// shuffles — used when a worker dies so its lost outputs are recomputed.
    /// The host is compared exactly against the registered shuffle URI's host:
    /// that URI carries the worker's shuffle-server port, not its task port, so
    /// the port is ignored here. Returns the number of outputs cleared.
    pub fn unregister_outputs_on_host(&self, host: &str) -> usize {
        self.clear_outputs_where(|uri_host, _| uri_host == host)
    }

    /// Like [`unregister_outputs_on_host`](Self::unregister_outputs_on_host), but
    /// the shuffle server's `port` must match too.
    pub fn unregister_outputs_on_endpoint(&self, host: &str, port: u16) -> usize {
        self.clear_outputs_where(|uri_host, uri_port| uri_host == host && uri_port == Some(port))
    }

    fn clear_outputs_where(&self, matches: impl Fn(&str, Option<u16>) -> bool) -> usize {
        let cleared = map_output_slots::clear_where(&*self.map_output_uris, |uri| {
            split_host_port(uri).is_some_and(|(host, port)| matches(host, port))
        });
        if cleared > 0 {
            self.increment_generation();
        }
        cleared
    }

    /// Shuffle-server URI of every map output for `shuffle_id`, indexed by `map_id`.
    ///
    /// A cleared slot stays `None` so each position keeps naming the same map task;
    /// the reduce side turns it into a `FetchFailed` for that `map_id`. The master
    /// answers from its own table; any other process asks the master when it knows
    /// no live output for the shuffle.
    pub async fn get_server_uris(&self, shuffle_id: usize) -> Result<Vec<Option<String>>> {
        log::debug!(
            "trying to get uri for shuffle task #{}, current server uris: {:?}",
            shuffle_id,
            self.map_output_uris
        );

        if let Some(slots) = self.local_slots(shuffle_id)
            && (self.is_master || slots.iter().any(Option::is_some))
        {
            return Ok(slots);
        }

        let Some(_fetching) = claim_fetch(&*self.fetching, shuffle_id) else {
            while fetch_pending(&*self.fetching, shuffle_id) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            return self
                .local_slots(shuffle_id)
                .ok_or(MapOutputError::ShuffleIdNotFound(shuffle_id));
        };
        let fetched = self.client(shuffle_id).await?;
        log::debug!("fetched locs from client: {:?}", fetched);
        map_output_slots::SlotStore::replace(&*self.map_output_uris, shuffle_id, fetched.clone());
        Ok(fetched)
    }

    fn local_slots(&self, shuffle_id: usize) -> Option<Vec<Option<String>>> {
        map_output_slots::snapshot(&*self.map_output_uris, shuffle_id)
    }

    pub fn increment_generation(&self) {
        *self.generation.lock() += 1;
    }

    pub fn get_generation(&self) -> i64 {
        *self.generation.lock()
    }

    pub fn update_generation(&mut self, new_gen: i64) {
        if new_gen > *self.generation.lock() {
            self.map_output_uris = Arc::new(DashMap::new());
            *self.generation.lock() = new_gen;
        }
    }
}

/// The original reduce partitions that coalesced reduce task `task` reads.
///
/// `original` is the partition count the map side wrote; `coalesced` is the task count after
/// adaptive coalescing (`None` when it did not run). The driver-side reduce and the
/// worker-side `ShuffleReduce` handler both use this, so they cover the same buckets.
pub fn reduce_partitions_of(
    task: usize,
    original: usize,
    coalesced: Option<usize>,
) -> std::ops::Range<usize> {
    match coalesced {
        None => task..task + 1,
        Some(n) => {
            let per_task = original.max(1).div_ceil(n.max(1));
            let start = (task * per_task).min(original);
            let end = ((task + 1) * per_task).min(original);
            start..end
        }
    }
}

/// Split a shuffle-server URI such as `http://10.0.0.1:9000` into host and port.
/// Returns `None` when no host can be read.
fn split_host_port(uri: &str) -> Option<(&str, Option<u16>)> {
    let authority = uri.split_once("://").map_or(uri, |(_, rest)| rest);
    let authority = authority.split(['/', '?', '#']).next()?;
    let authority = authority.rsplit_once('@').map_or(authority, |(_, a)| a);
    if let Some(rest) = authority.strip_prefix('[') {
        let (host, tail) = rest.split_once(']')?;
        let port = tail.strip_prefix(':').and_then(|p| p.parse().ok());
        return Some((host, port));
    }
    match authority.rsplit_once(':') {
        Some((host, port)) if !host.is_empty() => Some((host, port.parse().ok())),
        _ if authority.is_empty() => None,
        _ => Some((authority, None)),
    }
}

#[derive(Debug, Error)]
pub enum MapOutputError {
    #[error("Shuffle id output #{0} not found in the map")]
    ShuffleIdNotFound(usize),

    #[error("map_id {map_id} out of bounds for shuffle_id {shuffle_id} (num_maps={num_maps})")]
    MapIdOutOfBounds {
        shuffle_id: usize,
        map_id: usize,
        num_maps: usize,
    },

    #[error(transparent)]
    NetworkError(#[from] NetworkError),
}

#[cfg(test)]
mod host_match_tests {
    use super::*;

    #[test]
    fn test_prefix_host_kept() {
        let t = MapOutputTracker::default();
        t.register_map_outputs(
            0,
            vec![
                Some("http://10.0.0.1:9000".to_string()),
                Some("http://10.0.0.11:9000".to_string()),
            ],
        );
        assert_eq!(t.unregister_outputs_on_host("10.0.0.1"), 1);
        assert_eq!(
            t.map_output_uris.get(&0).unwrap().clone(),
            vec![None, Some("http://10.0.0.11:9000".to_string())]
        );
    }

    #[test]
    fn test_suffix_host_kept() {
        let t = MapOutputTracker::default();
        t.register_map_outputs(0, vec![Some("http://110.0.0.1:9000".to_string())]);
        assert_eq!(t.unregister_outputs_on_host("10.0.0.1"), 0);
    }

    #[test]
    fn test_port_exact() {
        let t = MapOutputTracker::default();
        t.register_map_outputs(
            0,
            vec![
                Some("http://10.0.0.1:9000".to_string()),
                Some("http://10.0.0.1:9001".to_string()),
            ],
        );
        assert_eq!(t.unregister_outputs_on_endpoint("10.0.0.1", 9001), 1);
        assert_eq!(
            t.map_output_uris.get(&0).unwrap().clone(),
            vec![Some("http://10.0.0.1:9000".to_string()), None]
        );
    }

    #[test]
    fn test_split_forms() {
        assert_eq!(
            split_host_port("http://10.0.0.1:9000"),
            Some(("10.0.0.1", Some(9000)))
        );
        assert_eq!(split_host_port("https://h/x/y"), Some(("h", None)));
        assert_eq!(split_host_port("10.0.0.1:80"), Some(("10.0.0.1", Some(80))));
        assert_eq!(split_host_port("http://[::1]:7"), Some(("::1", Some(7))));
        assert_eq!(split_host_port(""), None);
    }
}

#[cfg(test)]
mod fetching_flag_tests {
    use super::*;
    use tokio::net::TcpListener;

    /// A master that accepts the connection and hangs up, so `client` fails fast.
    async fn broken_master() -> SocketAddr {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                drop(stream);
            }
        });
        addr
    }

    #[tokio::test]
    async fn test_flag_cleared() {
        let tracker = MapOutputTracker {
            master_addr: broken_master().await,
            ..MapOutputTracker::default()
        };
        assert!(tracker.get_server_uris(9).await.is_err());
        assert!(
            !tracker.fetching.contains(&9),
            "a failed fetch must clear the fetching flag"
        );
    }

    #[tokio::test]
    async fn test_waiter_released() {
        let tracker = MapOutputTracker {
            master_addr: broken_master().await,
            ..MapOutputTracker::default()
        };
        let _ = tracker.get_server_uris(9).await;
        let second = tokio::time::timeout(Duration::from_secs(5), tracker.get_server_uris(9)).await;
        assert!(second.is_ok(), "second call hung on a stale fetching flag");
    }

    #[tokio::test]
    async fn test_slots_aligned() {
        let tracker = MapOutputTracker::default();
        tracker.register_map_outputs(
            4,
            vec![
                Some("http://10.0.0.1:1".to_string()),
                None,
                Some("http://10.0.0.2:1".to_string()),
            ],
        );
        let slots = tracker.get_server_uris(4).await.unwrap();
        assert_eq!(slots.len(), 3, "cleared slots must keep their position");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tracker() -> MapOutputTracker {
        // Default avoids starting the master status server (no runtime in unit tests).
        MapOutputTracker::default()
    }

    #[test]
    fn host_outputs_invalidated() {
        let t = tracker();
        // shuffle 0: map 0 on host A, map 1 on host B.
        t.register_map_outputs(
            0,
            vec![
                Some("http://10.0.0.1:9000".to_string()),
                Some("http://10.0.0.2:9000".to_string()),
            ],
        );
        // shuffle 1: both maps on host A.
        t.register_map_outputs(
            1,
            vec![
                Some("http://10.0.0.1:9000".to_string()),
                Some("http://10.0.0.1:9000".to_string()),
            ],
        );

        let cleared = t.unregister_outputs_on_host("10.0.0.1");
        assert_eq!(cleared, 3, "all three outputs on host A must be cleared");

        // Host A slots are now empty; host B is untouched.
        assert_eq!(
            t.map_output_uris.get(&0).unwrap().clone(),
            vec![None, Some("http://10.0.0.2:9000".to_string())]
        );
        assert_eq!(t.map_output_uris.get(&1).unwrap().clone(), vec![None, None]);
    }

    #[test]
    fn unknown_host_noop() {
        let t = tracker();
        t.register_map_outputs(0, vec![Some("http://10.0.0.2:9000".to_string())]);
        assert_eq!(t.unregister_outputs_on_host("10.9.9.9"), 0);
        assert_eq!(
            t.map_output_uris.get(&0).unwrap().clone(),
            vec![Some("http://10.0.0.2:9000".to_string())]
        );
    }
}

#[cfg(test)]
mod reduce_partition_tests {
    use super::reduce_partitions_of;

    #[test]
    fn test_uncoalesced_one() {
        assert_eq!(reduce_partitions_of(3, 8, None), 3..4);
    }

    #[test]
    fn test_coalesced_cover_all() {
        for (original, coalesced) in [(10, 4), (8, 4), (7, 3), (5, 5), (3, 1)] {
            let covered: Vec<usize> = (0..coalesced)
                .flat_map(|task| reduce_partitions_of(task, original, Some(coalesced)))
                .collect();
            assert_eq!(covered, (0..original).collect::<Vec<_>>());
        }
    }

    #[test]
    fn test_coalesced_past_end() {
        assert!(reduce_partitions_of(6, 10, Some(8)).is_empty());
    }
}
