use super::error::ShuffleError;
use crate::data::Data;
use crate::distributed::{WireDecode, WireEncode, WireSerde};
use crate::local_resource::{Backoff, is_local_resource_error};
use crate::shuffle::map_output::MapOutputTracker;
use crate::tls::TlsError;
use futures::future;
use http_body_util::{BodyExt, Full};
use hyper::Uri;
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use std::collections::HashMap;
use std::convert::TryFrom;
use std::io::{BufReader, Seek, SeekFrom, Write};
use std::marker::PhantomData;
use std::sync::{Arc, atomic, atomic::AtomicBool};
use std::time::Duration;
use tokio::sync::Mutex;

/// Maximum number of per-chunk fetch attempts before giving up.
const MAX_FETCH_RETRIES: usize = 3;
/// Initial backoff before the first retry (doubles on each attempt).
const INITIAL_RETRY_MS: u64 = 100;
/// TCP connection timeout per attempt.
const CONNECT_TIMEOUT_SECS: u64 = 5;

type Body = Full<Bytes>;
type LibResult<T> = Result<T, ShuffleError>;

/// A keep-alive connection to one shuffle server, on loan from the process-wide pool. On drop
/// an open connection goes back to the pool for the next fetch from that server.
struct Lease {
    server: String,
    sender: Option<hyper::client::conn::http1::SendRequest<Body>>,
    /// Taken from the pool and not yet used for a request that succeeded: if it fails, the
    /// server may simply have closed it while idle.
    pooled: bool,
    /// The last request on `sender` was answered in full. A fetch dropped mid-request leaves
    /// the connection busy, and a busy connection must not go back to the pool.
    idle: bool,
}

impl Lease {
    fn new(server: &str) -> Self {
        let sender = super::http_pool::take(server);
        Self {
            server: server.to_string(),
            pooled: sender.is_some(),
            idle: true,
            sender,
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(sender) = self.sender.take()
            && self.idle
        {
            super::http_pool::put(&self.server, sender);
        }
    }
}

/// Parallel shuffle fetcher.
#[derive(Debug, Clone)]
pub struct ShuffleFetcher {
    tracker: Arc<MapOutputTracker>,
}

impl ShuffleFetcher {
    /// Create a new ShuffleFetcher with dependency injection
    pub fn new(tracker: Arc<MapOutputTracker>) -> Self {
        Self { tracker }
    }

    /// Group map ids by the server holding their output.
    ///
    /// Slots are indexed by `map_id`, so a cleared slot is a lost output of that
    /// specific map task, never skipped.
    async fn maps_by_server(&self, shuffle_id: usize) -> LibResult<Vec<(String, Vec<usize>)>> {
        let slots = self
            .tracker
            .get_server_uris(shuffle_id)
            .await
            .map_err(|err| ShuffleError::FailFetchingShuffleUris {
                source: Box::new(err),
            })?;
        log::debug!("server uris for shuffle id #{shuffle_id}: {slots:?}");
        Self::group_by_server(shuffle_id, slots)
    }

    /// [`maps_by_server`](Self::maps_by_server) over slots the caller already holds.
    fn group_by_server(
        shuffle_id: usize,
        slots: Vec<Option<String>>,
    ) -> LibResult<Vec<(String, Vec<usize>)>> {
        let mut by_uri: HashMap<String, Vec<usize>> = HashMap::new();
        for (map_id, slot) in slots.into_iter().enumerate() {
            let Some(server_uri) = slot else {
                return Err(ShuffleError::FetchFailed {
                    shuffle_id,
                    map_id,
                    server_uri: String::new(),
                });
            };
            by_uri.entry(server_uri).or_default().push(map_id);
        }
        Ok(by_uri.into_iter().collect())
    }

    /// Fetch each map task's output for `reduce_id` as a separate run (not flattened).
    /// Sort-shuffle reduce uses this to k-way merge sorted runs; `fetch` flattens it.
    pub async fn fetch_runs<K, V>(
        &self,
        shuffle_id: usize,
        reduce_id: usize,
    ) -> LibResult<Vec<Vec<(K, V)>>>
    where
        K: Data + WireSerde,
        V: Data + WireSerde,
    {
        let server_queue = self.maps_by_server(shuffle_id).await?;
        Self::fetch_runs_grouped(shuffle_id, reduce_id, server_queue).await
    }

    /// Like [`fetch_runs`](Self::fetch_runs), but reads the map outputs from `slots`
    /// (indexed by `map_id`) instead of asking the tracker. A reduce task that was handed
    /// its locations when it was dispatched uses this, so it never reads a stale tracker
    /// copy. A `None` slot fails with `FetchFailed` for that map id.
    pub async fn fetch_runs_at<K, V>(
        shuffle_id: usize,
        reduce_id: usize,
        slots: Vec<Option<String>>,
    ) -> LibResult<Vec<Vec<(K, V)>>>
    where
        K: Data + WireSerde,
        V: Data + WireSerde,
    {
        let server_queue = Self::group_by_server(shuffle_id, slots)?;
        Self::fetch_runs_grouped(shuffle_id, reduce_id, server_queue).await
    }

    async fn fetch_runs_grouped<K, V>(
        shuffle_id: usize,
        reduce_id: usize,
        server_queue: Vec<(String, Vec<usize>)>,
    ) -> LibResult<Vec<Vec<(K, V)>>>
    where
        K: Data + WireSerde,
        V: Data + WireSerde,
    {
        let total_results: usize = server_queue.iter().map(|(_, maps)| maps.len()).sum();
        log::debug!(
            "servers for shuffle id #{:?} & reduce id #{}: {:?}",
            shuffle_id,
            reduce_id,
            server_queue
        );
        let num_tasks = server_queue.len();
        let server_queue = Arc::new(Mutex::new(server_queue));
        let failure = Arc::new(AtomicBool::new(false));
        let mut tasks = Vec::with_capacity(num_tasks);
        for _ in 0..num_tasks {
            let server_queue = server_queue.clone();
            let failure = failure.clone();
            // spawn a future for each expected result set
            let task = async move {
                let mut lock = server_queue.lock().await;
                if let Some((base_server_uri, input_ids)) = lock.pop() {
                    drop(lock); // Release lock early
                    let server_uri = format!("{}/shuffle/{}", base_server_uri, shuffle_id);
                    let mut chunk_uri_str = String::with_capacity(server_uri.len() + 12);
                    chunk_uri_str.push_str(&server_uri);
                    let mut shuffle_chunks = Vec::with_capacity(input_ids.len());
                    // One keep-alive connection serves every chunk from this server, and goes
                    // back to the process-wide pool afterwards for the next reduce task.
                    let mut conn = Lease::new(&base_server_uri);
                    for input_id in input_ids {
                        if failure.load(atomic::Ordering::Acquire) {
                            // Abort early since the work failed in an other future
                            return Err(ShuffleError::Other);
                        }
                        log::debug!("inside parallel fetch {}", input_id);
                        let chunk_uri = Self::make_chunk_uri(
                            &server_uri,
                            &mut chunk_uri_str,
                            input_id,
                            reduce_id,
                        )?;

                        // Fetch with retry + exponential backoff.
                        let data_bytes = match Self::fetch_chunk_with_retry(&mut conn, chunk_uri)
                            .await
                        {
                            Ok(bytes) => bytes,
                            Err(e) => {
                                log::error!("Failed to fetch chunk: {:?}", e);
                                failure.store(true, atomic::Ordering::Release);
                                if matches!(
                                    e,
                                    ShuffleError::Tls(_) | ShuffleError::LocalResourceExhausted(_)
                                ) {
                                    return Err(e);
                                }
                                // Host unreachable after retries → the map output is
                                // lost; surface its identity so the scheduler recomputes it.
                                return Err(ShuffleError::FetchFailed {
                                    shuffle_id,
                                    map_id: input_id,
                                    server_uri: base_server_uri.clone(),
                                });
                            }
                        };

                        super::traffic::record_decoded(data_bytes.len());
                        match Vec::<(K, V)>::decode_wire(&data_bytes) {
                            Ok(deser_data) => {
                                shuffle_chunks.push(deser_data);
                            }
                            Err(e) => {
                                log::error!("Failed to deserialize data: {:?}", e);
                                failure.store(true, atomic::Ordering::Release);
                                // A bucket that does not decode is as lost as one that is
                                // unreachable: rerunning its map task rewrites it.
                                return Err(ShuffleError::FetchFailed {
                                    shuffle_id,
                                    map_id: input_id,
                                    server_uri: base_server_uri.clone(),
                                });
                            }
                        }
                    }
                    Ok::<Vec<Vec<(K, V)>>, _>(shuffle_chunks)
                } else {
                    Ok::<Vec<Vec<(K, V)>>, _>(Vec::new())
                }
            };
            tasks.push(tokio::spawn(task));
        }
        log::debug!("total_results fetch results: {}", total_results);
        let task_results = future::join_all(tasks).await;
        let mut runs: Vec<Vec<(K, V)>> = Vec::with_capacity(total_results);
        let mut failure = None;
        for res in task_results {
            match res {
                Ok(Ok(chunks)) => runs.extend(chunks),
                Ok(Err(e)) => failure = Some(Self::prefer_fetch_failed(failure, e)),
                Err(_) => {
                    failure = Some(Self::prefer_fetch_failed(
                        failure,
                        ShuffleError::FailedFetchOp,
                    ))
                }
            }
        }
        match failure {
            Some(e) => Err(e),
            None => Ok(runs),
        }
    }

    /// Like [`fetch_runs`](Self::fetch_runs), but each fetched run is streamed to
    /// an anonymous temp file and returned as a lazy [`SpilledRunIter`] that
    /// decodes `(K, V)` pairs on demand. The reduce side uses this for wide
    /// shuffles so the full set of input runs is never resident at once — peak
    /// memory is one run during its fetch plus the k-way-merge working set (one
    /// element per run) instead of every run decoded into a `Vec`.
    pub async fn fetch_runs_spilled<K, V>(
        &self,
        shuffle_id: usize,
        reduce_id: usize,
    ) -> LibResult<Vec<SpilledRunIter<K, V>>>
    where
        K: Data + WireSerde,
        V: Data + WireSerde,
    {
        let server_queue = self.maps_by_server(shuffle_id).await?;
        let num_tasks = server_queue.len();
        let server_queue = Arc::new(Mutex::new(server_queue));
        let failure = Arc::new(AtomicBool::new(false));
        let mut tasks = Vec::with_capacity(num_tasks);
        for _ in 0..num_tasks {
            let server_queue = server_queue.clone();
            let failure = failure.clone();
            let task = async move {
                let mut lock = server_queue.lock().await;
                if let Some((base_server_uri, input_ids)) = lock.pop() {
                    drop(lock);
                    let server_uri = format!("{}/shuffle/{}", base_server_uri, shuffle_id);
                    let mut chunk_uri_str = String::with_capacity(server_uri.len() + 12);
                    chunk_uri_str.push_str(&server_uri);
                    let mut runs = Vec::with_capacity(input_ids.len());
                    let mut conn = Lease::new(&base_server_uri);
                    for input_id in input_ids {
                        if failure.load(atomic::Ordering::Acquire) {
                            return Err(ShuffleError::Other);
                        }
                        let chunk_uri = Self::make_chunk_uri(
                            &server_uri,
                            &mut chunk_uri_str,
                            input_id,
                            reduce_id,
                        )?;
                        let data_bytes = match Self::fetch_chunk_with_retry(&mut conn, chunk_uri)
                            .await
                        {
                            Ok(bytes) => bytes,
                            Err(e) => {
                                log::error!("Failed to fetch chunk: {:?}", e);
                                failure.store(true, atomic::Ordering::Release);
                                if matches!(
                                    e,
                                    ShuffleError::Tls(_) | ShuffleError::LocalResourceExhausted(_)
                                ) {
                                    return Err(e);
                                }
                                // Same lineage-recovery contract as `fetch_runs`:
                                // surface the lost map output so the scheduler
                                // recomputes it.
                                return Err(ShuffleError::FetchFailed {
                                    shuffle_id,
                                    map_id: input_id,
                                    server_uri: base_server_uri.clone(),
                                });
                            }
                        };
                        super::traffic::record_decoded(data_bytes.len());
                        match SpilledRunIter::<K, V>::spill(&data_bytes) {
                            Ok(run) => runs.push(run),
                            Err(e) => {
                                failure.store(true, atomic::Ordering::Release);
                                return Err(e);
                            }
                        }
                    }
                    Ok::<Vec<SpilledRunIter<K, V>>, _>(runs)
                } else {
                    Ok::<Vec<SpilledRunIter<K, V>>, _>(Vec::new())
                }
            };
            tasks.push(tokio::spawn(task));
        }
        let task_results = future::join_all(tasks).await;
        let mut runs: Vec<SpilledRunIter<K, V>> = Vec::new();
        let mut failure = None;
        for res in task_results {
            match res {
                Ok(Ok(chunk_runs)) => runs.extend(chunk_runs),
                Ok(Err(e)) => failure = Some(Self::prefer_fetch_failed(failure, e)),
                Err(_) => {
                    failure = Some(Self::prefer_fetch_failed(
                        failure,
                        ShuffleError::FailedFetchOp,
                    ))
                }
            }
        }
        match failure {
            Some(e) => Err(e),
            None => Ok(runs),
        }
    }

    /// Of two failures from parallel fetch tasks keep the one that names a lost map output
    /// or a TLS problem: the other tasks only report that they aborted because of it.
    fn prefer_fetch_failed(current: Option<ShuffleError>, new: ShuffleError) -> ShuffleError {
        match current {
            Some(kept @ (ShuffleError::FetchFailed { .. } | ShuffleError::Tls(_))) => kept,
            _ => new,
        }
    }

    /// Fetch and flatten all map outputs for `reduce_id` into a single iterator.
    pub async fn fetch<K, V>(
        &self,
        shuffle_id: usize,
        reduce_id: usize,
    ) -> LibResult<impl Iterator<Item = (K, V)> + use<K, V>>
    where
        K: Data + WireSerde,
        V: Data + WireSerde,
    {
        Ok(self
            .fetch_runs::<K, V>(shuffle_id, reduce_id)
            .await?
            .into_iter()
            .flatten())
    }

    /// Fetch bucket `reduce_id` of every map output in `slots` as raw bytes, indexed by map id.
    ///
    /// Unlike the typed fetches this does not decode: the SQL stage reader stores Arrow IPC
    /// frames in the shuffle store and decodes them itself. A `None` slot, an unreachable
    /// server and a server that no longer holds the bucket all fail with `FetchFailed` naming
    /// the map output, so a restarted worker with an empty cache is never read as live.
    pub async fn fetch_buckets_at(
        shuffle_id: usize,
        reduce_id: usize,
        slots: Vec<Option<String>>,
    ) -> LibResult<Vec<Vec<u8>>> {
        let num_maps = slots.len();
        let server_queue = Self::group_by_server(shuffle_id, slots)?;
        let mut tasks = Vec::with_capacity(server_queue.len());
        for (base_server_uri, map_ids) in server_queue {
            tasks.push(tokio::spawn(async move {
                let server_uri = format!("{}/shuffle/{}", base_server_uri, shuffle_id);
                let mut chunk_uri_str = server_uri.clone();
                let mut conn = Lease::new(&base_server_uri);
                let mut buckets = Vec::with_capacity(map_ids.len());
                for map_id in map_ids {
                    let chunk_uri =
                        Self::make_chunk_uri(&server_uri, &mut chunk_uri_str, map_id, reduce_id)?;
                    let bytes = Self::fetch_chunk_with_retry(&mut conn, chunk_uri)
                        .await
                        .map_err(|e| {
                            log::error!("failed to fetch bucket: {e:?}");
                            if matches!(e, ShuffleError::LocalResourceExhausted(_)) {
                                return e;
                            }
                            ShuffleError::FetchFailed {
                                shuffle_id,
                                map_id,
                                server_uri: base_server_uri.clone(),
                            }
                        })?;
                    buckets.push((map_id, bytes));
                }
                Ok::<_, ShuffleError>(buckets)
            }));
        }
        let mut by_map: Vec<Vec<u8>> = vec![Vec::new(); num_maps];
        let mut failure = None;
        for joined in future::join_all(tasks).await {
            match joined {
                Ok(Ok(buckets)) => {
                    for (map_id, bytes) in buckets {
                        match by_map.get_mut(map_id) {
                            Some(slot) => *slot = bytes,
                            None => {
                                log::error!("map output {map_id} is outside the {num_maps} maps");
                                failure = Some(Self::prefer_fetch_failed(
                                    failure,
                                    ShuffleError::FailedFetchOp,
                                ));
                            }
                        }
                    }
                }
                Ok(Err(e)) => failure = Some(Self::prefer_fetch_failed(failure, e)),
                Err(_) => {
                    failure = Some(Self::prefer_fetch_failed(
                        failure,
                        ShuffleError::FailedFetchOp,
                    ))
                }
            }
        }
        match failure {
            Some(e) => Err(e),
            None => Ok(by_map),
        }
    }

    fn make_chunk_uri(
        base: &str,
        chunk: &mut String,
        input_id: usize,
        reduce_id: usize,
    ) -> LibResult<Uri> {
        let input_id = input_id.to_string();
        let reduce_id = reduce_id.to_string();
        let path_tail = ["/".to_string(), input_id, "/".to_string(), reduce_id].concat();
        if chunk.len() == base.len() {
            chunk.push_str(&path_tail);
        } else {
            chunk.replace_range(base.len().., &path_tail);
        }
        Ok(Uri::try_from(chunk.as_str())?)
    }

    /// Retry wrapper. Reuses the lease's keep-alive connection across calls instead of
    /// dialing fresh per chunk; with none (first call, or after a failed send) it connects.
    ///
    /// Two kinds of failure do not use up an attempt. A connection taken from the pool that
    /// fails on its first request was closed by the server while idle, so the request is
    /// repeated at once on a new connection. A connect that fails for lack of a local port or
    /// descriptor says nothing about the server, so it backs off and retries, and gives up
    /// with [`ShuffleError::LocalResourceExhausted`] only when the shortage persists.
    async fn fetch_chunk_with_retry(lease: &mut Lease, uri: Uri) -> LibResult<Vec<u8>> {
        let mut delay_ms = INITIAL_RETRY_MS;
        let mut local_backoff = Backoff::new();
        let mut attempt = 0;
        loop {
            lease.idle = false;
            let result = match lease.sender.as_mut() {
                Some(sender) => Self::send_on(sender, uri.clone()).await,
                None => match Self::open_connection(&uri).await {
                    Ok(sender) => {
                        let sender = lease.sender.insert(sender);
                        Self::send_on(sender, uri.clone()).await
                    }
                    Err(e) => Err(e),
                },
            };
            let e = match result {
                Ok(bytes) => {
                    lease.pooled = false;
                    lease.idle = true;
                    return Ok(bytes);
                }
                Err(e) => e,
            };
            // Drop a bad connection so the next attempt reconnects.
            lease.sender = None;
            if matches!(&e, ShuffleError::Tls(tls) if tls.is_permanent()) {
                return Err(e);
            }
            if std::mem::take(&mut lease.pooled) {
                continue;
            }
            if matches!(e, ShuffleError::LocalResourceExhausted(_)) {
                let Some(delay) = local_backoff.next_delay() else {
                    return Err(e);
                };
                log::warn!("shuffle fetch lacks a local resource ({e}); retrying in {delay:?}");
                tokio::time::sleep(delay).await;
                continue;
            }
            attempt += 1;
            if attempt >= MAX_FETCH_RETRIES {
                return Err(e);
            }
            log::warn!(
                "shuffle fetch attempt {attempt}/{MAX_FETCH_RETRIES} failed: {e:?}; retrying in {delay_ms}ms",
            );
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            delay_ms = delay_ms.saturating_mul(2);
        }
    }

    /// Dial `uri`'s host and complete the HTTP/1.1 handshake, returning a sender that
    /// can issue multiple requests over the one connection (keep-alive).
    ///
    /// The URI scheme must agree with this process's TLS setting: `https://` needs a TLS
    /// identity and, once one is configured, `http://` is refused rather than downgraded.
    async fn open_connection(
        uri: &Uri,
    ) -> LibResult<hyper::client::conn::http1::SendRequest<Body>> {
        let host = uri.host().ok_or(ShuffleError::FailedFetchOp)?;
        let is_https = uri.scheme_str() == Some("https");
        let port = uri.port_u16().unwrap_or(if is_https { 443 } else { 80 });
        let tls = crate::env::get_tls();
        let peer = format!("{host}:{port}");
        match (&tls, is_https) {
            (Some(_), false) => {
                return Err(TlsError::DowngradeRefused {
                    uri: uri.to_string(),
                }
                .into());
            }
            (None, true) => return Err(TlsError::PeerRequiresTls { peer }.into()),
            _ => {}
        }

        let stream = tokio::time::timeout(
            Duration::from_secs(CONNECT_TIMEOUT_SECS),
            tokio::net::TcpStream::connect((host, port)),
        )
        .await
        .map_err(|e| {
            log::error!("connect timeout to {host}:{port}: {e}");
            ShuffleError::FailedFetchOp
        })?
        .map_err(|e| {
            if is_local_resource_error(&e) {
                return ShuffleError::LocalResourceExhausted(format!("connect to {peer}: {e}"));
            }
            log::error!("connect error to {host}:{port}: {e} (kind={:?})", e.kind());
            ShuffleError::FailedFetchOp
        })?;

        match tls {
            Some(tls) => {
                let tls_stream = tls.connect(host, stream).await?;
                Self::handshake(TokioIo::new(tls_stream), &peer).await
            }
            None => Self::handshake(TokioIo::new(stream), &peer).await,
        }
    }

    async fn handshake<IO>(
        io: TokioIo<IO>,
        peer: &str,
    ) -> LibResult<hyper::client::conn::http1::SendRequest<Body>>
    where
        IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let (sender, conn) = hyper::client::conn::http1::handshake(io)
            .await
            .map_err(|e| {
                log::error!("http1 handshake failed: {e}");
                tls_failure(peer, &e)
            })?;

        tokio::spawn(async move {
            if let Err(err) = conn.await {
                log::error!("Connection failed: {:?}", err);
            }
        });

        Ok(sender)
    }

    /// Issue one request over an already-open keep-alive connection.
    async fn send_on(
        sender: &mut hyper::client::conn::http1::SendRequest<Body>,
        uri: Uri,
    ) -> LibResult<Vec<u8>> {
        let peer = uri.authority().map(|a| a.to_string()).unwrap_or_default();
        let mut builder = hyper::Request::builder().uri(uri);
        if let Some(token) = crate::env::get_auth_token() {
            builder = builder.header(hyper::header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let request = builder.body(Body::default()).map_err(|e| {
            log::error!("request build failed: {e}");
            ShuffleError::FailedFetchOp
        })?;

        let response = sender.send_request(request).await.map_err(|e| {
            log::error!("send_request failed: {e}");
            tls_failure(&peer, &e)
        })?;

        // A server that no longer holds the bucket (a worker restarted on the same port
        // with an empty cache) answers with an error status; its body is not shuffle data.
        if !response.status().is_success() {
            log::error!("shuffle server answered {}", response.status());
            return Err(ShuffleError::FailedFetchOp);
        }

        let body_bytes = response
            .into_body()
            .collect()
            .await
            .map_err(|e| {
                log::error!("response body collect failed: {e}");
                ShuffleError::FailedFetchOp
            })?
            .to_bytes();

        Ok(body_bytes.to_vec())
    }
}

/// A TLS failure hidden in `err`'s source chain (a peer alert, or bytes that are not TLS)
/// as a typed error; anything else is an ordinary failed fetch.
fn tls_failure(peer: &str, err: &hyper::Error) -> ShuffleError {
    crate::tls::classify_chain(peer, err).map_or(ShuffleError::FailedFetchOp, ShuffleError::Tls)
}

/// A lazily-decoded shuffle run backed by an anonymous temp file. Each pair is
/// stored as a length-prefixed rkyv blob. Holds the file open (so it is auto-removed
/// when the iterator drops) and decodes one `(K, V)` pair per `next()`, so the
/// run's elements are never all resident at once.
pub struct SpilledRunIter<K, V> {
    reader: BufReader<std::fs::File>,
    remaining: u64,
    _pd: PhantomData<(K, V)>,
}

impl<K, V> SpilledRunIter<K, V> {
    /// Spill a wire-encoded `Vec<(K, V)>` to an anonymous temp file and return
    /// an iterator that decodes one pair per `next()`.
    fn spill(bytes: &[u8]) -> LibResult<Self>
    where
        K: WireSerde,
        V: WireSerde,
    {
        let pairs: Vec<(K, V)> =
            Vec::<(K, V)>::decode_wire(bytes).map_err(|_| ShuffleError::FailedFetchOp)?;
        let count = pairs.len() as u64;
        let mut file = tempfile::tempfile().map_err(|_| ShuffleError::FailedFetchOp)?;
        // Write count header (8 bytes LE).
        file.write_all(&count.to_le_bytes())
            .map_err(|_| ShuffleError::FailedFetchOp)?;
        // Write each pair as [4-byte LE size][rkyv bytes].
        for pair in &pairs {
            let pair_bytes = pair
                .encode_wire()
                .map_err(|_| ShuffleError::FailedFetchOp)?;
            let len = u32::try_from(pair_bytes.len()).map_err(|_| ShuffleError::FailedFetchOp)?;
            file.write_all(&len.to_le_bytes())
                .map_err(|_| ShuffleError::FailedFetchOp)?;
            file.write_all(&pair_bytes)
                .map_err(|_| ShuffleError::FailedFetchOp)?;
        }
        drop(pairs);
        file.seek(SeekFrom::Start(8))
            .map_err(|_| ShuffleError::FailedFetchOp)?;
        Ok(SpilledRunIter {
            reader: BufReader::new(file),
            remaining: count,
            _pd: PhantomData,
        })
    }
}

impl<K, V> Iterator for SpilledRunIter<K, V>
where
    K: Data + WireSerde,
    V: Data + WireSerde,
{
    type Item = (K, V);

    fn next(&mut self) -> Option<Self::Item> {
        use std::io::Read;
        if self.remaining == 0 {
            return None;
        }
        let mut len_buf = [0u8; 4];
        self.reader.read_exact(&mut len_buf).ok()?;
        let len = u32::from_le_bytes(len_buf) as usize;
        let mut buf = vec![0u8; len];
        self.reader.read_exact(&mut buf).ok()?;
        match <(K, V)>::decode_wire(&buf) {
            Ok(pair) => {
                self.remaining -= 1;
                Some(pair)
            }
            Err(_) => {
                self.remaining = 0;
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex as SyncMutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// The `map` component of a `.../shuffle/{shuffle}/{map}/{reduce}` request target,
    /// which hyper may send in origin or absolute form.
    fn map_id_of(path: &str) -> Option<usize> {
        let mut parts = path.split('/').skip_while(|p| *p != "shuffle");
        parts.nth(2)?.parse().ok()
    }

    /// A shuffle HTTP server that answers `/shuffle/{shuffle}/{map}/{reduce}` with a
    /// run of one pair `(map, tag)` and records every requested path.
    struct StubShuffleServer {
        uri: String,
        paths: Arc<SyncMutex<Vec<String>>>,
    }

    impl StubShuffleServer {
        async fn spawn(tag: i32) -> Self {
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let uri = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
            let paths = Arc::new(SyncMutex::new(Vec::new()));
            let log = Arc::clone(&paths);
            tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        return;
                    };
                    let log = Arc::clone(&log);
                    tokio::spawn(async move {
                        let mut pending = Vec::new();
                        let mut buf = [0u8; 2048];
                        loop {
                            while let Some(end) = pending.windows(4).position(|w| w == b"\r\n\r\n")
                            {
                                let head: Vec<u8> = pending.drain(..end + 4).collect();
                                let head = String::from_utf8_lossy(&head).into_owned();
                                let path = head.split_whitespace().nth(1).unwrap_or("").to_string();
                                let map_id = map_id_of(&path).map_or(-1, |m| m as i32);
                                log.lock().push(path);
                                let body = vec![(map_id, tag)].encode_wire().unwrap();
                                let reply = format!(
                                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n",
                                    body.len()
                                );
                                if stream.write_all(reply.as_bytes()).await.is_err()
                                    || stream.write_all(&body).await.is_err()
                                {
                                    return;
                                }
                            }
                            match stream.read(&mut buf).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => pending.extend_from_slice(&buf[..n]),
                            }
                        }
                    });
                }
            });
            Self { uri, paths }
        }

        fn requested_maps(&self) -> Vec<usize> {
            let mut maps: Vec<usize> = self
                .paths
                .lock()
                .iter()
                .filter_map(|p| map_id_of(p))
                .collect();
            maps.sort_unstable();
            maps
        }
    }

    fn tracker_with(shuffle_id: usize, slots: Vec<Option<String>>) -> Arc<MapOutputTracker> {
        let tracker = Arc::new(MapOutputTracker::default());
        tracker.register_map_outputs(shuffle_id, slots);
        tracker
    }

    #[tokio::test]
    async fn test_cleared_slot_fails() {
        let server = StubShuffleServer::spawn(7).await;
        let tracker = tracker_with(
            1,
            vec![Some(server.uri.clone()), None, Some(server.uri.clone())],
        );
        let outcome = ShuffleFetcher::new(tracker)
            .fetch_runs::<i32, i32>(1, 0)
            .await;
        match outcome {
            Err(ShuffleError::FetchFailed { map_id, .. }) => assert_eq!(map_id, 1),
            Err(other) => panic!("expected FetchFailed for map 1, got {other:?}"),
            Ok(runs) => panic!("cleared slot read as live: {runs:?}"),
        }
    }

    #[tokio::test]
    async fn test_leading_slot_fails() {
        let server = StubShuffleServer::spawn(7).await;
        let tracker = tracker_with(2, vec![None, Some(server.uri.clone())]);
        let outcome = ShuffleFetcher::new(tracker)
            .fetch_runs::<i32, i32>(2, 0)
            .await;
        match outcome {
            Err(ShuffleError::FetchFailed { map_id, .. }) => assert_eq!(map_id, 0),
            other => panic!(
                "expected FetchFailed for map 0, got {:?}",
                other.map(|r| r.len())
            ),
        }
    }

    #[tokio::test]
    async fn test_map_ids_preserved() {
        let a = StubShuffleServer::spawn(1).await;
        let b = StubShuffleServer::spawn(2).await;
        let tracker = tracker_with(
            3,
            vec![
                Some(a.uri.clone()),
                Some(b.uri.clone()),
                Some(a.uri.clone()),
            ],
        );
        let mut pairs: Vec<(i32, i32)> = ShuffleFetcher::new(tracker)
            .fetch::<i32, i32>(3, 0)
            .await
            .expect("all slots live")
            .collect();
        pairs.sort_unstable();
        assert_eq!(pairs, vec![(0, 1), (1, 2), (2, 1)]);
        assert_eq!(a.requested_maps(), vec![0, 2]);
        assert_eq!(b.requested_maps(), vec![1]);
    }

    #[tokio::test]
    async fn test_bucket_order() {
        let a = StubShuffleServer::spawn(1).await;
        let b = StubShuffleServer::spawn(2).await;
        let slots = vec![
            Some(a.uri.clone()),
            Some(b.uri.clone()),
            Some(a.uri.clone()),
        ];
        let buckets = ShuffleFetcher::fetch_buckets_at(6, 0, slots)
            .await
            .expect("all slots live");
        let decoded: Vec<Vec<(i32, i32)>> = buckets
            .iter()
            .map(|bytes| Vec::<(i32, i32)>::decode_wire(bytes).unwrap())
            .collect();
        assert_eq!(decoded, vec![vec![(0, 1)], vec![(1, 2)], vec![(2, 1)]]);
    }

    #[tokio::test]
    async fn test_bucket_lost() {
        let a = StubShuffleServer::spawn(1).await;
        let error = ShuffleFetcher::fetch_buckets_at(6, 0, vec![Some(a.uri.clone()), None])
            .await
            .expect_err("slot 1 is lost");
        assert!(matches!(
            error,
            ShuffleError::FetchFailed {
                shuffle_id: 6,
                map_id: 1,
                ..
            }
        ));
    }

    #[test]
    fn spilled_run_roundtrips() {
        use crate::distributed::WireEncode;
        let data: Vec<(i32, String)> = vec![(1, "a".into()), (2, "bb".into()), (3, "ccc".into())];
        let bytes = data.encode_wire().unwrap();
        let got: Vec<(i32, String)> = SpilledRunIter::<i32, String>::spill(&bytes)
            .unwrap()
            .collect();
        assert_eq!(got, data);
    }

    #[test]
    fn spilled_run_empty() {
        use crate::distributed::WireEncode;
        let data: Vec<(i32, String)> = vec![];
        let bytes = data.encode_wire().unwrap();
        let n = SpilledRunIter::<i32, String>::spill(&bytes)
            .unwrap()
            .count();
        assert_eq!(n, 0);
    }
}

#[cfg(test)]
mod location_tests {
    use super::*;

    #[test]
    fn test_lost_slot_named() {
        let slots = vec![Some("http://10.0.0.1:1".to_string()), None];
        let error = ShuffleFetcher::group_by_server(7, slots).expect_err("slot 1 is lost");
        assert!(matches!(
            error,
            ShuffleError::FetchFailed {
                shuffle_id: 7,
                map_id: 1,
                ..
            }
        ));
    }

    #[test]
    fn test_maps_grouped() {
        let uri = "http://10.0.0.1:1".to_string();
        let slots = vec![Some(uri.clone()), Some(uri.clone())];
        let grouped = ShuffleFetcher::group_by_server(3, slots).expect("all present");
        assert_eq!(grouped, vec![(uri, vec![0, 1])]);
    }

    #[tokio::test]
    async fn test_unreachable_fetch_failed() {
        // Nothing listens on port 1: the connect fails and the fetch names the map output.
        let slots = vec![Some("http://127.0.0.1:1".to_string())];
        let error = ShuffleFetcher::fetch_runs_at::<u32, u32>(4, 0, slots)
            .await
            .expect_err("unreachable server");
        assert!(matches!(
            error,
            ShuffleError::FetchFailed {
                shuffle_id: 4,
                map_id: 0,
                ..
            }
        ));
    }
}
