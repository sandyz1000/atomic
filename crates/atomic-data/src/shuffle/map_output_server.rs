use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::distributed::{WireDecode, WireEncode};
use crate::tls::TlsContext;
use dashmap::DashMap;
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, broadcast, mpsc, watch};

pub(crate) type ServerUris = Arc<DashMap<usize, Vec<Option<String>>>>;

const MAX_CONNECTIONS: usize = 500;

/// A request carries one encoded `usize` shuffle id (4 bytes); anything near this size is
/// not a legitimate request.
const MAX_REQUEST_BODY: usize = 1024;

/// How long a client may take to send the request head before the connection is dropped.
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Default for how long a lookup waits for a registered shuffle to receive locations.
const DEFAULT_LOCATION_WAIT: Duration = Duration::from_secs(30);

/// Environment variable overriding [`DEFAULT_LOCATION_WAIT`], in whole seconds.
const LOCATION_WAIT_ENV: &str = "ATOMIC_MAP_OUTPUT_WAIT_SECS";

/// Interval between checks while waiting for map outputs to register.
const LOCATION_POLL: Duration = Duration::from_millis(10);
const INITIAL_BACKOFF_MS: u64 = 100;
const MAX_BACKOFF_SECS: u64 = 64;

/// Spawn the map-output tracking HTTP server.
///
/// Design mirrors mini-redis server architecture:
/// - dedicated `Listener` state
/// - per-connection `Handler`
/// - semaphore connection limit
/// - broadcast shutdown channel for graceful stop path
#[derive(Debug)]
pub(crate) struct MapOutputServerHandle {
    shutdown_tx: watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
}

impl MapOutputServerHandle {
    pub(crate) async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.join.await;
    }
}

pub(crate) fn spawn_shuffling_server(
    master_addr: SocketAddr,
    map_output_uris: ServerUris,
    tls: Option<Arc<TlsContext>>,
) -> MapOutputServerHandle {
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let join = tokio::spawn(async move {
        let listener = match bind_with_exponential_backoff(master_addr).await {
            Ok(listener) => listener,
            Err(e) => {
                log::error!("failed to bind map output tracker server: {e}");
                return;
            }
        };

        let (notify_shutdown, _) = broadcast::channel::<()>(1);
        let (shutdown_complete_tx, mut shutdown_complete_rx) = mpsc::channel::<()>(1);

        let mut server = Listener {
            listener,
            map_output_uris,
            tls,
            limit_connections: Arc::new(Semaphore::new(MAX_CONNECTIONS)),
            notify_shutdown,
            shutdown_complete_tx,
        };

        tokio::select! {
            res = server.run() => {
                if let Err(err) = res {
                    log::error!("map output tracker accept loop failed: {err}");
                }
            }
            changed = shutdown_rx.changed() => {
                if changed.is_ok() {
                    log::info!("map output tracker shutdown signal received");
                }
            }
        }

        // graceful completion wiring: signal handlers and wait them
        let Listener {
            shutdown_complete_tx,
            notify_shutdown,
            ..
        } = server;
        drop(notify_shutdown);
        drop(shutdown_complete_tx);
        let _ = shutdown_complete_rx.recv().await;
    });

    MapOutputServerHandle { shutdown_tx, join }
}

#[derive(Debug)]
struct Listener {
    listener: TcpListener,
    map_output_uris: ServerUris,
    tls: Option<Arc<TlsContext>>,
    limit_connections: Arc<Semaphore>,
    notify_shutdown: broadcast::Sender<()>,
    shutdown_complete_tx: mpsc::Sender<()>,
}

impl Listener {
    async fn run(&mut self) -> std::io::Result<()> {
        loop {
            let permit = self
                .limit_connections
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| std::io::Error::other("connection semaphore closed"))?;

            let (stream, peer) = self.accept().await?;

            let map_output_uris = self.map_output_uris.clone();
            let shutdown = Shutdown::new(self.notify_shutdown.subscribe());
            let shutdown_complete = self.shutdown_complete_tx.clone();
            let tls = self.tls.clone();
            tokio::spawn(async move {
                let result = match tls {
                    Some(tls) => match tls.accept(&peer.to_string(), stream).await {
                        Ok(stream) => {
                            Handler::new(stream, map_output_uris, shutdown, shutdown_complete)
                                .run()
                                .await
                        }
                        Err(e) => {
                            e.log_refused("map output server");
                            Ok(())
                        }
                    },
                    None => {
                        Handler::new(stream, map_output_uris, shutdown, shutdown_complete)
                            .run()
                            .await
                    }
                };
                if let Err(err) = result {
                    log::error!("map output handler error: {err}");
                }
                drop(permit);
            });
        }
    }

    async fn accept(&mut self) -> std::io::Result<(TcpStream, SocketAddr)> {
        let mut backoff = 1;

        loop {
            match self.listener.accept().await {
                Ok(accepted) => return Ok(accepted),
                Err(err) => {
                    if backoff > MAX_BACKOFF_SECS {
                        return Err(err);
                    }
                }
            }

            tokio::time::sleep(Duration::from_secs(backoff)).await;
            backoff *= 2;
        }
    }
}

#[derive(Debug)]
struct Shutdown {
    shutdown: bool,
    notify: broadcast::Receiver<()>,
}

impl Shutdown {
    fn new(notify: broadcast::Receiver<()>) -> Shutdown {
        Shutdown {
            shutdown: false,
            notify,
        }
    }

    async fn recv(&mut self) {
        if self.shutdown {
            return;
        }

        let _ = self.notify.recv().await;
        self.shutdown = true;
    }
}

#[derive(Debug)]
struct Handler<S> {
    stream: S,
    map_output_uris: ServerUris,
    shutdown: Shutdown,
    _shutdown_complete: mpsc::Sender<()>,
}

impl<S> Handler<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn new(
        stream: S,
        map_output_uris: ServerUris,
        shutdown: Shutdown,
        shutdown_complete: mpsc::Sender<()>,
    ) -> Self {
        Self {
            stream,
            map_output_uris,
            shutdown,
            _shutdown_complete: shutdown_complete,
        }
    }

    async fn run(mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let io = TokioIo::new(&mut self.stream);
        let uris = self.map_output_uris.clone();

        let service = service_fn(move |req: Request<hyper::body::Incoming>| {
            let uris = uris.clone();
            async move { Ok::<_, Infallible>(handle_request(req, uris).await) }
        });

        let mut builder = http1::Builder::new();
        builder
            .timer(TokioTimer::new())
            .header_read_timeout(HEADER_READ_TIMEOUT);

        tokio::select! {
            res = builder.serve_connection(io, service) => {
                res.map_err(|e| Box::new(e) as _)
            }
            _ = self.shutdown.recv() => {
                Ok(())
            }
        }
    }
}

async fn bind_with_exponential_backoff(master_addr: SocketAddr) -> std::io::Result<TcpListener> {
    let mut backoff = Duration::from_millis(INITIAL_BACKOFF_MS);

    loop {
        match TcpListener::bind(master_addr).await {
            Ok(listener) => {
                log::debug!(
                    "map output tracker server started on {} (max connections: {})",
                    master_addr,
                    MAX_CONNECTIONS
                );
                return Ok(listener);
            }
            Err(e) => {
                log::warn!(
                    "failed to bind map output server on {}: {} (retrying in {:?})",
                    master_addr,
                    e,
                    backoff
                );
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(MAX_BACKOFF_SECS));
            }
        }
    }
}

async fn handle_request(
    req: Request<hyper::body::Incoming>,
    map_output_uris: ServerUris,
) -> Response<Full<Bytes>> {
    if req.method() != Method::POST {
        return response(
            StatusCode::METHOD_NOT_ALLOWED,
            Bytes::from("method not allowed"),
        );
    }

    let authorized = crate::env::bearer_authorized(
        req.headers()
            .get(hyper::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok()),
    );
    if !authorized {
        log::warn!("map output server: rejected unauthenticated request");
        return response(StatusCode::UNAUTHORIZED, Bytes::from("unauthorized"));
    }

    let body_bytes = match Limited::new(req.into_body(), MAX_REQUEST_BODY)
        .collect()
        .await
    {
        Ok(collected) => collected.to_bytes(),
        Err(e) if e.downcast_ref::<LengthLimitError>().is_some() => {
            return response(
                StatusCode::PAYLOAD_TOO_LARGE,
                Bytes::from("request body too large"),
            );
        }
        Err(e) => {
            log::error!("failed to read request body: {e}");
            return response(
                StatusCode::BAD_REQUEST,
                Bytes::from("failed to read request body"),
            );
        }
    };

    let shuffle_id = match decode_shuffle_id(&body_bytes) {
        Ok(id) => id,
        Err(e) => {
            log::error!("failed to decode shuffle_id: {e}");
            return response(StatusCode::BAD_REQUEST, Bytes::from("invalid shuffle_id"));
        }
    };

    let locs = match wait_and_collect_locations(&map_output_uris, shuffle_id, location_wait()).await
    {
        Ok(locs) => locs,
        Err(StatusCode::GATEWAY_TIMEOUT) => {
            return response(
                StatusCode::GATEWAY_TIMEOUT,
                Bytes::from("no map output registered before the wait timeout"),
            );
        }
        Err(status) => return response(status, Bytes::from("shuffle id not found")),
    };

    match locs.encode_wire() {
        Ok(bytes) => {
            let mut resp = response(StatusCode::OK, Bytes::from(bytes));
            resp.headers_mut().insert(
                hyper::header::CONTENT_TYPE,
                hyper::header::HeaderValue::from_static("application/octet-stream"),
            );
            resp
        }
        Err(e) => {
            log::error!("failed to serialize map output locations: {e}");
            response(
                StatusCode::INTERNAL_SERVER_ERROR,
                Bytes::from("serialization failed"),
            )
        }
    }
}

fn location_wait() -> Duration {
    std::env::var(LOCATION_WAIT_ENV)
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_LOCATION_WAIT)
}

/// Waits until `shuffle_id` has at least one registered location.
///
/// # Errors
///
/// `NOT_FOUND` for an unregistered shuffle; `GATEWAY_TIMEOUT` if it is registered but no
/// map output arrives within `wait`, so a stalled map stage cannot pin a connection forever.
async fn wait_and_collect_locations(
    map_output_uris: &ServerUris,
    shuffle_id: usize,
    wait: Duration,
) -> Result<Vec<String>, StatusCode> {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        match collect_locations(map_output_uris, shuffle_id) {
            Ok(locs) if locs.iter().any(|uri| !uri.is_empty()) => return Ok(locs),
            Ok(_) if tokio::time::Instant::now() >= deadline => {
                return Err(StatusCode::GATEWAY_TIMEOUT);
            }
            Ok(_) => tokio::time::sleep(LOCATION_POLL).await,
            Err(status) => return Err(status),
        }
    }
}

fn collect_locations(
    map_output_uris: &ServerUris,
    shuffle_id: usize,
) -> Result<Vec<String>, StatusCode> {
    map_output_uris
        .get(&shuffle_id)
        .map(|kv| {
            kv.value()
                .iter()
                .map(|slot| slot.clone().unwrap_or_default())
                .collect::<Vec<_>>()
        })
        .ok_or(StatusCode::NOT_FOUND)
}

fn decode_shuffle_id(body: &[u8]) -> crate::error::DataResult<usize> {
    usize::decode_wire(body)
}

fn response(status: StatusCode, body: Bytes) -> Response<Full<Bytes>> {
    match Response::builder().status(status).body(Full::new(body)) {
        Ok(resp) => resp,
        Err(_) => Response::new(Full::new(Bytes::from("internal response build error"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_id_success() {
        let bytes = 42usize.encode_wire().unwrap();
        assert_eq!(decode_shuffle_id(&bytes).unwrap(), 42);
    }

    #[test]
    fn decode_id_invalid() {
        let bytes = vec![];
        assert!(decode_shuffle_id(&bytes).is_err());
    }

    #[test]
    fn collect_unknown_shuffle() {
        let uris: ServerUris = Arc::new(DashMap::new());
        assert_eq!(collect_locations(&uris, 7), Err(StatusCode::NOT_FOUND));
    }

    #[test]
    fn collect_keeps_slot_positions() {
        let uris: ServerUris = Arc::new(DashMap::new());
        uris.insert(
            3,
            vec![
                Some("http://10.0.0.1:9000".to_string()),
                None,
                Some("http://10.0.0.2:9000".to_string()),
            ],
        );

        let got = collect_locations(&uris, 3).unwrap();
        // A cleared slot stays in place as an empty string, so map ids keep their positions.
        assert_eq!(
            got,
            vec![
                "http://10.0.0.1:9000".to_string(),
                String::new(),
                "http://10.0.0.2:9000".to_string()
            ]
        );
    }

    #[tokio::test]
    async fn wait_collect_timeout() {
        let uris: ServerUris = Arc::new(DashMap::new());
        uris.insert(6, vec![None]);
        let got = wait_and_collect_locations(&uris, 6, Duration::from_millis(50)).await;
        assert_eq!(got, Err(StatusCode::GATEWAY_TIMEOUT));
    }

    #[tokio::test]
    async fn wait_collect_ready() {
        let uris: ServerUris = Arc::new(DashMap::new());
        uris.insert(5, vec![None, None]);

        let uris_bg = uris.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            if let Some(mut entry) = uris_bg.get_mut(&5) {
                entry[1] = Some("http://10.0.0.3:9000".to_string());
            }
        });

        let got = wait_and_collect_locations(&uris, 5, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(got, vec![String::new(), "http://10.0.0.3:9000".to_string()]);
    }
}
