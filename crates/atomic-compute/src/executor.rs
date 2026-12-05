use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::env;
use crate::error::{ComputeError, ComputeResult};
use crate::registry::TASK_REGISTRY;
use crate::runtimes::ComputeEngine;
use atomic_data::distributed::{
    FrameReadError, MAX_AUTH_FRAME_LEN, TaskEnvelope, TransportFrameKind, WireDecode, WireEncode,
    WorkerCapabilities, encode_error_frame, max_frame_len, read_transport_header,
    read_transport_payload, try_encode_transport_frame,
};
use atomic_data::error::DataError;
use atomic_data::tls::TlsContext;

use atomic_data::shuffle::error::NetworkError;
use crossbeam::channel::{Receiver, Sender, bounded};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    task::{JoinSet, spawn, spawn_blocking},
};

/// How long a peer may take to send a frame header before the connection is dropped. Only
/// the header is timed: a large payload legitimately takes as long as the link needs.
const FRAME_HEADER_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a connection may sit idle between two requests before the worker closes it. The
/// driver keeps its idle connections for a shorter time, so in steady state the driver is the
/// side that retires them.
const SESSION_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Most connections served at once, idle ones included. A connection holds no execution slot
/// while it waits for its next request; `max_concurrent_tasks` bounds running tasks instead.
const MAX_CONNECTIONS: usize = 512;

/// Pause after an `accept` that failed for a reason local to this process (out of
/// descriptors) or to one peer (a connection reset before it was accepted).
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(50);

/// Largest accepted shutdown-signal message on the signal port.
const MAX_SIGNAL_LEN: usize = 64 * 1024;

/// How long one connection to the signal port may take to deliver its message, handshake
/// included. The port is served one connection at a time, so a stalled peer must not hold it.
const SIGNAL_READ_TIMEOUT: Duration = Duration::from_secs(10);

pub struct Executor {
    port: u16,
    max_concurrent_tasks: u16,
    /// Execution slots: a request holds one permit while its task runs.
    exec_slots: Arc<tokio::sync::Semaphore>,
    worker_id: Arc<str>,
    backend: ComputeEngine,
    /// Mutual-TLS identity for the task port and the signal port. `None` falls back to the
    /// process-wide identity ([`atomic_data::env::get_tls`]); with neither, both ports speak
    /// plaintext.
    tls: Option<Arc<TlsContext>>,
}

impl Executor {
    pub fn new(port: u16, max_concurrent_tasks: u16) -> Self {
        Executor {
            port,
            max_concurrent_tasks,
            exec_slots: Arc::new(tokio::sync::Semaphore::new(
                usize::from(max_concurrent_tasks).max(1),
            )),
            worker_id: Arc::from(format!("worker-{}", port)),
            backend: ComputeEngine::default(),
            tls: None,
        }
    }

    /// Serve the task port and the signal port over mutual TLS with `tls`: every connection
    /// must present a client certificate signed by the cluster CA.
    pub fn with_tls(mut self, tls: Arc<TlsContext>) -> Self {
        self.tls = Some(tls);
        self
    }

    fn tls(&self) -> Option<Arc<TlsContext>> {
        self.tls.clone().or_else(atomic_data::env::get_tls)
    }

    /// Run `task` and return its result envelope.
    ///
    /// A task that panics fails that task only: the panic is caught here and reported as a
    /// `FatalFailure` result, so the worker keeps its shuffle outputs and cache and serves
    /// the next task.
    pub fn execute_task(
        &self,
        task: &TaskEnvelope,
    ) -> ComputeResult<atomic_data::distributed::TaskResultEnvelope> {
        let run = std::panic::AssertUnwindSafe(|| self.backend.execute(&self.worker_id, task));
        match std::panic::catch_unwind(run) {
            Ok(result) => result,
            Err(payload) => {
                let message = panic_message(payload.as_ref());
                log::error!(
                    "task {}/{} panicked on {}: {message}",
                    task.run_id,
                    task.task_id,
                    self.worker_id
                );
                Ok(atomic_data::distributed::TaskResultEnvelope::fatal_failure(
                    task.run_id,
                    task.stage_id,
                    task.task_id,
                    task.attempt_id,
                    task.partition_id,
                    self.worker_id.to_string(),
                    format!("task panicked: {message}"),
                ))
            }
        }
    }

    pub fn worker_capabilities(&self) -> WorkerCapabilities {
        let mut registered: Vec<String> = vec![];

        registered.extend(TASK_REGISTRY.keys().map(|k| k.to_string()));
        // Shuffle-map handlers are TaskEntry's in TASK_REGISTRY too (keyed by "K::V" /
        // "K::V::sorted"), but the scheduler's capability check for a ShuffleMap step looks
        // up "shuffle:<key>" (`worker_pool.rs::required_capability`), not the bare key — the
        // prefix disambiguates a shuffle capability from a same-named regular task. Advertise
        // it separately from `SHUFFLE_KEY_REGISTRY` (the TypeId→key reflection table driven by
        // `register_shuffle_map!`/`register_sort_shuffle_map!`), which holds exactly the base
        // "K::V" keys the driver embeds in a shuffle op's payload — never the "::sorted"
        // variant, since the driver always requests the base key regardless of hash-vs-sort
        // (the worker's `resolve_shuffle_handler` picks sorted-vs-hash internally).
        registered.extend(
            crate::registry::SHUFFLE_KEY_REGISTRY
                .values()
                .map(|k| format!("shuffle:{k}")),
        );
        // Advertise dynamic task runtimes so the scheduler can route Python/JS ops.
        registered.extend(
            [python_op(), js_op()]
                .into_iter()
                .flatten()
                .map(str::to_string),
        );
        log::debug!(
            "worker {} advertising {} registered ops",
            self.worker_id,
            registered.len(),
        );
        WorkerCapabilities::new(
            self.worker_id.to_string(),
            self.max_concurrent_tasks,
            registered,
        )
        .with_registry_fingerprint(*crate::registry::REGISTRY_FINGERPRINT)
    }

    /// Worker loop: binds TCP port, reads transport frames, dispatches via ComputeEngine.
    #[allow(dropping_copy_types)]
    pub fn worker(self: Arc<Self>) -> ComputeResult<Signal> {
        env::Env::run_in_async_rt(move || -> ComputeResult<Signal> {
            tokio::runtime::Handle::current().block_on(async move {
                let (send_child, rcv_main) = bounded::<Signal>(100);
                let process_err = Arc::clone(&self).process_stream(rcv_main);
                let handler_err = spawn(Arc::clone(&self).signal_handler(send_child));
                tokio::select! {
                    err = process_err => err,
                    err = handler_err => err?,
                }
            })
        })?
    }

    async fn process_stream(self: Arc<Self>, rcv_main: Receiver<Signal>) -> ComputeResult<Signal> {
        let addr = SocketAddr::from(([0, 0, 0, 0], self.port));
        let listener = TcpListener::bind(addr)
            .await
            .map_err(NetworkError::TcpListener)?;
        log::info!("[{}] worker listening on {}", self.worker_id, addr);

        let mut tasks: JoinSet<ComputeResult<Signal>> = JoinSet::new();

        loop {
            match rcv_main.try_recv() {
                Ok(Signal::ShutDownGracefully) => {
                    log::info!("shutting down executor @{} gracefully", self.port);
                    tasks.shutdown().await;
                    return Ok(Signal::ShutDownGracefully);
                }
                Ok(Signal::ShutDownError) => {
                    log::info!("shutting down executor @{} due to error", self.port);
                    tasks.abort_all();
                    return Err(ComputeError::ExecutorShutdown);
                }
                _ => {}
            }

            if tasks.len() >= MAX_CONNECTIONS {
                if let Some(result) = tasks.join_next().await {
                    propagate_task_result(result, self.port)?;
                }
                continue;
            }

            tokio::select! {
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, peer)) => {
                            let exec = Arc::clone(&self);
                            tasks.spawn(async move { exec.serve_connection(stream, peer).await });
                        }
                        Err(err) => {
                            // A descriptor shortage or a connection reset before accept is
                            // not a reason to stop serving.
                            log::warn!("executor @{}: accept failed: {err}", self.port);
                            tokio::time::sleep(ACCEPT_RETRY_DELAY).await;
                        }
                    }
                }
                Some(result) = tasks.join_next() => {
                    propagate_task_result(result, self.port)?;
                }
            }
        }
    }

    /// Serve one accepted connection (plain TCP or TLS): read a request frame, execute it,
    /// write the response, and repeat until the peer closes the connection, it sits idle for
    /// [`SESSION_IDLE_TIMEOUT`], or a request fails.
    ///
    /// A driver keeps its connections to a worker open between tasks, so the cost of a TCP
    /// (and TLS) handshake is paid once per connection instead of once per task. A peer that
    /// sends one request and closes works as before. The connection holds no execution slot
    /// while idle: a request takes one of `max_concurrent_tasks` slots only while it runs.
    ///
    /// When a cluster auth token is configured, the connection must open with a
    /// matching `Auth` frame; anything else is dropped without a response, and no byte past
    /// the (small) Auth frame is read or allocated for an unauthenticated peer.
    ///
    /// A malformed frame, an undecodable task or a failed execution is answered with an
    /// `Error` frame and ends only this connection; the worker keeps serving.
    async fn handle_connection<S>(self: Arc<Self>, mut stream: S) -> ComputeResult<Signal>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        log::debug!("received new connection @{} executor", self.port);
        let auth_required = atomic_data::env::get_auth_token().is_some();
        let mut authenticated = !auth_required;
        let mut served = 0_usize;

        loop {
            let header_timeout = if served == 0 {
                FRAME_HEADER_TIMEOUT
            } else {
                SESSION_IDLE_TIMEOUT
            };
            let (frame_kind, payload) = match self
                .read_request_frame(&mut stream, !authenticated, header_timeout)
                .await
            {
                Ok(frame) => frame,
                // The peer closed (or went quiet) between two requests: the normal end of a
                // session, not a failure.
                Err(FrameReadError::Io(_)) if served > 0 => return Ok(Signal::Continue),
                Err(err) => return self.refuse(&mut stream, err, authenticated).await,
            };

            if frame_kind == TransportFrameKind::Auth {
                if auth_required && !atomic_data::env::auth_token_matches(&payload) {
                    log::warn!(
                        "executor @{}: rejected unauthenticated connection",
                        self.port
                    );
                    return Ok(Signal::Continue);
                }
                // Authenticated (or this worker has no token and ignores the client's): the
                // request frame follows.
                authenticated = true;
                continue;
            }

            // Wait for an execution slot, but notice a peer that gives up in the meantime so
            // an abandoned request is not run.
            let permit = tokio::select! {
                permit = Arc::clone(&self.exec_slots).acquire_owned() => match permit {
                    Ok(permit) => permit,
                    Err(_closed) => return Ok(Signal::Continue),
                },
                () = peer_closed(&mut stream) => return Ok(Signal::Continue),
            };

            let exec_clone = Arc::clone(&self);
            let cancel = tokio_util::sync::CancellationToken::new();
            let task_cancel = cancel.clone();
            let mut work = spawn_blocking(move || {
                let _scope = crate::task_cancel::Scope::enter(task_cancel);
                exec_clone.handle_transport_frame(frame_kind, payload)
            });
            // The driver sends one request at a time and then only waits, so any read that
            // completes means the driver closed the connection. Tell the task, which may stop
            // early; the result is written to a closed socket and dropped either way.
            let outcome = loop {
                tokio::select! {
                    outcome = &mut work => break outcome,
                    () = peer_closed(&mut stream), if !cancel.is_cancelled() => cancel.cancel(),
                }
            };
            drop(permit);
            match outcome {
                Ok(Ok((result_kind, result_payload))) => {
                    self.write_transport_frame(&mut stream, result_kind, &result_payload)
                        .await?;
                    log::debug!("sent result data to driver");
                }
                Ok(Err(err)) => {
                    log::warn!("executor @{}: request failed: {err}", self.port);
                    self.write_error_frame(&mut stream, &err.to_string())
                        .await?;
                    return Ok(Signal::Continue);
                }
                Err(join_err) => {
                    log::error!(
                        "executor @{}: request handler aborted: {join_err}",
                        self.port
                    );
                    self.write_error_frame(&mut stream, "request handler aborted")
                        .await?;
                    return Ok(Signal::Continue);
                }
            }
            if cancel.is_cancelled() {
                return Ok(Signal::Continue);
            }
            served += 1;
        }
    }

    /// Ends a connection whose frame could not be read. An I/O failure is a vanished peer
    /// (propagated as such); a malformed frame is answered with an `Error` frame when
    /// `reply` is set and never terminates the worker.
    async fn refuse<S>(
        &self,
        stream: &mut S,
        err: FrameReadError,
        reply: bool,
    ) -> ComputeResult<Signal>
    where
        S: AsyncWrite + Unpin,
    {
        match err {
            FrameReadError::Io(io) => Err(ComputeError::InputRead(io)),
            FrameReadError::Malformed(reason) => {
                log::warn!("executor @{}: malformed frame: {reason}", self.port);
                if reply {
                    self.write_error_frame(stream, &reason.to_string()).await?;
                }
                Ok(Signal::Continue)
            }
        }
    }

    /// Secure an accepted connection when TLS is configured, then serve it. A peer that
    /// fails the handshake (plaintext, no certificate, or a certificate the cluster CA did
    /// not sign) is dropped before any frame is read.
    async fn serve_connection(
        self: Arc<Self>,
        stream: tokio::net::TcpStream,
        peer: SocketAddr,
    ) -> ComputeResult<Signal> {
        match self.tls() {
            Some(tls) => match tls.accept(&peer.to_string(), stream).await {
                Ok(tls_stream) => self.handle_connection(tls_stream).await,
                Err(e) => {
                    e.log_refused(&format!("executor @{}", self.port));
                    Ok(Signal::Continue)
                }
            },
            None => self.handle_connection(stream).await,
        }
    }

    fn handle_transport_frame(
        self: &Arc<Self>,
        frame_kind: TransportFrameKind,
        payload: Vec<u8>,
    ) -> ComputeResult<(TransportFrameKind, Vec<u8>)> {
        match frame_kind {
            TransportFrameKind::TaskEnvelope => {
                let task = TaskEnvelope::decode_wire(&payload)
                    .map_err(|err| ComputeError::InvalidTransportFrame(err.to_string()))?;
                let result = self.execute_task(&task)?;

                let bytes = result
                    .encode_wire()
                    .map_err(|err| ComputeError::InvalidTransportFrame(err.to_string()))?;

                Ok((TransportFrameKind::TaskResultEnvelope, bytes))
            }
            TransportFrameKind::WorkerCapabilities => {
                let bytes = self
                    .worker_capabilities()
                    .encode_wire()
                    .map_err(|err| ComputeError::InvalidTransportFrame(err.to_string()))?;

                Ok((TransportFrameKind::WorkerCapabilities, bytes))
            }
            other => Err(ComputeError::InvalidTransportFrame(format!(
                "unsupported request frame kind: {:?}",
                other
            ))),
        }
    }

    /// Reads one request frame, checking the declared length before allocating for it.
    ///
    /// While `auth_pending`, only an `Auth` frame within [`MAX_AUTH_FRAME_LEN`] is read;
    /// any other kind or size is refused before its payload is touched. An `Auth` frame is
    /// capped at [`MAX_AUTH_FRAME_LEN`] regardless.
    async fn read_request_frame<S>(
        &self,
        stream: &mut S,
        auth_pending: bool,
        header_timeout: Duration,
    ) -> Result<(TransportFrameKind, Vec<u8>), FrameReadError>
    where
        S: AsyncRead + Unpin,
    {
        let limit = if auth_pending {
            MAX_AUTH_FRAME_LEN
        } else {
            max_frame_len()
        };
        let (kind, len) =
            tokio::time::timeout(header_timeout, read_transport_header(stream, limit))
                .await
                .map_err(|_elapsed| std::io::Error::from(std::io::ErrorKind::TimedOut))??;
        if auth_pending && kind != TransportFrameKind::Auth {
            return Err(DataError::Other("expected an Auth frame first".to_string()).into());
        }
        if kind == TransportFrameKind::Auth && len > MAX_AUTH_FRAME_LEN {
            return Err(DataError::FrameTooLarge {
                len,
                limit: MAX_AUTH_FRAME_LEN,
            }
            .into());
        }
        let payload = read_transport_payload(stream, len).await?;
        Ok((kind, payload))
    }

    async fn write_transport_frame<S>(
        &self,
        stream: &mut S,
        frame_kind: TransportFrameKind,
        payload: &[u8],
    ) -> ComputeResult<()>
    where
        S: AsyncWrite + Unpin,
    {
        match try_encode_transport_frame(frame_kind, payload) {
            Ok(frame) => stream
                .write_all(&frame)
                .await
                .map_err(ComputeError::OutputWrite),
            // A result larger than the frame cap cannot be sent; tell the driver why
            // instead of dropping the connection.
            Err(err) => self.write_error_frame(stream, &err.to_string()).await,
        }
    }

    async fn write_error_frame<S>(&self, stream: &mut S, message: &str) -> ComputeResult<()>
    where
        S: AsyncWrite + Unpin,
    {
        stream
            .write_all(&encode_error_frame(message))
            .await
            .map_err(ComputeError::OutputWrite)
    }

    /// Listens on `port + 10` for graceful or error shutdown signals. The port is secured
    /// exactly like the task port: mutual TLS when configured, and a matching cluster token
    /// when one is set.
    async fn signal_handler(self: Arc<Self>, send_child: Sender<Signal>) -> ComputeResult<Signal> {
        let addr = SocketAddr::from(([0, 0, 0, 0], self.port + 10));
        log::debug!("signal handler port open @ {}", addr.port());
        let listener = TcpListener::bind(addr)
            .await
            .map_err(NetworkError::TcpListener)?;
        let mut signal: ComputeResult<Signal> = Err(ComputeError::ExecutorShutdown);
        loop {
            let (stream, peer) = match listener.accept().await {
                Ok(conn) => conn,
                Err(_) => break,
            };
            let received =
                tokio::time::timeout(SIGNAL_READ_TIMEOUT, self.read_signal(stream, peer)).await;
            let Ok(Some(data)) = received else {
                continue;
            };
            match data {
                Signal::ShutDownError => {
                    log::info!("received error shutdown signal @ {}", self.port);
                    send_child
                        .send(Signal::ShutDownError)
                        .map_err(|e| ComputeError::Other(e.to_string()))?;
                    signal = Err(ComputeError::ExecutorShutdown);
                    break;
                }
                Signal::ShutDownGracefully => {
                    log::info!("received graceful shutdown signal @ {}", self.port);
                    send_child
                        .send(Signal::ShutDownGracefully)
                        .map_err(|e| ComputeError::Other(e.to_string()))?;
                    signal = Ok(Signal::ShutDownGracefully);
                    break;
                }
                _ => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        signal
    }

    /// Reads one authenticated signal from `stream`, or `None` when the peer fails the TLS
    /// handshake, sends a malformed or oversized message, or lacks the cluster token.
    async fn read_signal(&self, stream: tokio::net::TcpStream, peer: SocketAddr) -> Option<Signal> {
        match self.tls() {
            Some(tls) => match tls.accept(&peer.to_string(), stream).await {
                Ok(tls_stream) => self.read_signal_frame(tls_stream).await,
                Err(e) => {
                    e.log_refused(&format!("signal handler @{}", self.port));
                    None
                }
            },
            None => self.read_signal_frame(stream).await,
        }
    }

    async fn read_signal_frame<S>(&self, mut stream: S) -> Option<Signal>
    where
        S: AsyncRead + Unpin,
    {
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await.ok()?;
        let len = u32::from_le_bytes(len_buf) as usize;
        if len > MAX_SIGNAL_LEN {
            log::warn!(
                "signal handler @{}: dropped a {len} byte message (cap {MAX_SIGNAL_LEN})",
                self.port
            );
            return None;
        }
        let mut buf = vec![0u8; len];
        stream.read_exact(&mut buf).await.ok()?;
        match serde_json::from_slice::<SignalEnvelope>(&buf) {
            Ok(envelope) => {
                let token = envelope.token.as_deref().unwrap_or("");
                if !atomic_data::env::auth_token_matches(token.as_bytes()) {
                    log::warn!(
                        "signal handler @{}: rejected signal with bad token",
                        self.port
                    );
                    return None;
                }
                Some(envelope.signal)
            }
            // Bare `Signal` payload: valid only while auth is disabled.
            Err(_) => match serde_json::from_slice::<Signal>(&buf) {
                Ok(signal) if atomic_data::env::get_auth_token().is_none() => Some(signal),
                Ok(_) => {
                    log::warn!(
                        "signal handler @{}: rejected unauthenticated signal",
                        self.port
                    );
                    None
                }
                Err(_) => None,
            },
        }
    }
}

/// Text of a caught panic payload; `panic!` carries a `&str` or a `String`.
fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| (*s).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "non-string panic payload".to_string())
}

/// Resolves when the peer closes its end of `stream` or the stream fails.
async fn peer_closed<S: AsyncRead + Unpin>(stream: &mut S) {
    let mut buf = [0_u8; 64];
    loop {
        match stream.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

/// Inspect one completed `JoinSet` result.
/// Disconnections are logged and swallowed; other errors propagate.
fn propagate_task_result(
    result: Result<ComputeResult<Signal>, tokio::task::JoinError>,
    port: u16,
) -> ComputeResult<()> {
    match result {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(ComputeError::InputRead(_))) | Ok(Err(ComputeError::OutputWrite(_))) => {
            log::debug!("[worker-{}] peer disconnected, resuming listen", port);
            Ok(())
        }
        Ok(Err(e)) => Err(e),
        Err(_join_err) => Ok(()),
    }
}

crate::cfg_python! {
    fn python_op() -> Option<&'static str> {
        Some("atomic::task::python")
    }
}
crate::cfg_not_python! {
    fn python_op() -> Option<&'static str> {
        None
    }
}

crate::cfg_js! {
    fn js_op() -> Option<&'static str> {
        Some("atomic::task::js")
    }
}
crate::cfg_not_js! {
    fn js_op() -> Option<&'static str> {
        None
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub enum Signal {
    ShutDownError,
    ShutDownGracefully,
    Continue,
}

/// Wire form of a shutdown signal. `token` must match the cluster auth token
/// when one is configured; a bare `Signal` payload is accepted only with auth
/// disabled.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct SignalEnvelope {
    pub token: Option<String>,
    pub signal: Signal,
}

#[cfg(test)]
mod tests {
    #![allow(unused_must_use)]

    use super::*;
    use atomic_data::distributed::{
        TRANSPORT_HEADER_LEN, TransportFrameKind, parse_transport_header,
        try_encode_transport_frame,
    };
    use atomic_utils::get_dynamic_port;
    use core::time;
    use crossbeam::channel::{Receiver, Sender, unbounded};
    use std::io::Write;
    use std::thread;
    use std::time::{Duration, Instant};

    type Port = u16;

    fn initialize_exec() -> Arc<Executor> {
        let port = get_dynamic_port();
        Arc::new(Executor::new(port, num_cpus::get().max(1) as u16))
    }

    fn connect_to_executor(
        mut port: u16,
        signal_handler: bool,
    ) -> ComputeResult<std::net::TcpStream> {
        use std::net::TcpStream;

        let mut i: usize = 0;
        if signal_handler {
            port += 10;
        }

        let addr: SocketAddr = SocketAddr::from(([0, 0, 0, 0], port));
        loop {
            if let Ok(stream) = TcpStream::connect(addr) {
                return Ok(stream);
            }
            thread::sleep(time::Duration::from_millis(10));
            i += 1;
            if i > 10 {
                break;
            }
        }
        Err(ComputeError::Other(format!(
            "timed out after 10 retries connecting to executor at port {}",
            port
        )))
    }

    fn shutdown_msg(stream: &mut std::net::TcpStream) -> ComputeResult<()> {
        let json = serde_json::to_vec(&Signal::ShutDownGracefully)?;
        let len = (json.len() as u32).to_le_bytes();
        stream.write_all(&len).map_err(ComputeError::OutputWrite)?;
        stream.write_all(&json).map_err(ComputeError::OutputWrite)?;
        Ok(())
    }

    fn read_transport_response(
        stream: &mut std::net::TcpStream,
    ) -> ComputeResult<(TransportFrameKind, Vec<u8>)> {
        let mut header = [0_u8; TRANSPORT_HEADER_LEN];
        std::io::Read::read_exact(stream, &mut header).map_err(ComputeError::InputRead)?;
        let (kind, payload_len) = parse_transport_header(&header)
            .map_err(|err| ComputeError::InvalidTransportFrame(err.to_string()))?;
        let mut payload = vec![0_u8; payload_len];
        std::io::Read::read_exact(stream, &mut payload).map_err(ComputeError::InputRead)?;
        Ok((kind, payload))
    }

    async fn _start_test<TF, CF>(test_func: TF, checker_func: CF) -> ComputeResult<()>
    where
        TF: FnOnce(Receiver<ComputeResult<()>>, Port) -> ComputeResult<()> + Send + 'static,
        CF: FnOnce(Sender<ComputeResult<()>>, ComputeResult<Signal>) -> ComputeResult<()>,
    {
        let executor = initialize_exec();
        let port = executor.port;
        let (send_exec, client_rcv) = unbounded::<ComputeResult<()>>();

        let test_fut = spawn_blocking(move || test_func(client_rcv, port));
        let worker_fut = spawn_blocking(move || executor.worker());
        let (test_res, worker_res) = tokio::join!(test_fut, worker_fut);
        checker_func(send_exec, worker_res?)?;
        test_res?
    }

    #[tokio::test]
    async fn send_shutdown_signal() -> ComputeResult<()> {
        fn test(client_rcv: Receiver<ComputeResult<()>>, port: Port) -> ComputeResult<()> {
            let end = Instant::now() + Duration::from_millis(150);
            while Instant::now() < end {
                match client_rcv.try_recv() {
                    Ok(Ok(_)) => return Ok(()),
                    Ok(Err(_)) => return Err(ComputeError::Other("test failure".to_string())),
                    _ => {}
                }
                if let Ok(mut stream) = connect_to_executor(port, true) {
                    shutdown_msg(&mut stream)?;
                    return Ok(());
                }
                thread::sleep(time::Duration::from_millis(5));
            }
            Err(ComputeError::Other("unexpected error".to_string()))
        }

        fn result_checker(
            sender: Sender<ComputeResult<()>>,
            result: ComputeResult<Signal>,
        ) -> ComputeResult<()> {
            match result {
                Ok(Signal::ShutDownGracefully) => {
                    sender.send(Ok(()));
                    Ok(())
                }
                Ok(_) | Err(_) => {
                    sender.send(Err(ComputeError::Other("unexpected error".to_string())));
                    Err(ComputeError::Other("unexpected error".to_string()))
                }
            }
        }

        _start_test(test, result_checker).await
    }

    #[tokio::test]
    async fn reports_worker_capabilities() -> ComputeResult<()> {
        fn test(client_rcv: Receiver<ComputeResult<()>>, port: Port) -> ComputeResult<()> {
            let frame =
                try_encode_transport_frame(TransportFrameKind::WorkerCapabilities, &[]).unwrap();

            let end = Instant::now() + Duration::from_millis(150);
            while Instant::now() < end {
                match client_rcv.try_recv() {
                    Ok(Ok(_)) => return Ok(()),
                    Ok(Err(_)) => return Err(ComputeError::Other("test failure".to_string())),
                    _ => {}
                }

                if let Ok(mut stream) = connect_to_executor(port, false) {
                    stream
                        .write_all(&frame)
                        .map_err(ComputeError::OutputWrite)?;
                    let (kind, payload) = read_transport_response(&mut stream)?;
                    assert_eq!(kind, TransportFrameKind::WorkerCapabilities);
                    let capabilities = WorkerCapabilities::decode_wire(&payload)
                        .map_err(|err| ComputeError::InvalidTransportFrame(err.to_string()))?;
                    assert!(!capabilities.worker_id.is_empty());
                    assert!(capabilities.max_tasks >= 1);
                    if let Ok(mut signal) = connect_to_executor(port, true) {
                        let _ = shutdown_msg(&mut signal);
                    }
                    return Ok(());
                }
            }

            Err(ComputeError::Other("unexpected error".to_string()))
        }

        fn result_checker(
            sender: Sender<ComputeResult<()>>,
            result: ComputeResult<Signal>,
        ) -> ComputeResult<()> {
            match result {
                Ok(Signal::ShutDownGracefully) => Ok(()),
                Ok(_) => {
                    sender.send(Err(ComputeError::Other("unexpected error".to_string())));
                    Err(ComputeError::Other("unexpected error".to_string()))
                }
                Err(err) => {
                    sender.send(Err(ComputeError::Other("unexpected error".to_string())));
                    Err(err)
                }
            }
        }

        _start_test(test, result_checker).await
    }
}
