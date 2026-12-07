use std::io::ErrorKind;
use std::net::SocketAddrV4;
use std::time::Duration;

use atomic_data::distributed::{
    FrameReadError, TaskEnvelope, TaskResultEnvelope, TransportFrameKind, WireDecode, WireEncode,
    max_frame_len, read_transport_frame, try_encode_transport_frame,
};
use atomic_data::local_resource::is_local_resource_error;
use atomic_data::tls::{TlsError, classify_io, looks_like_tls_record};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::error::{LibResult, SchedulerError};

use super::DistributedScheduler;
use super::connection_pool::WorkerConn;

/// Bytes needed to tell a TLS record from a transport frame (`ATOM`).
const TLS_SNIFF_LEN: usize = 3;

impl DistributedScheduler {
    /// Send `task` to the worker at `target` and wait for its result.
    ///
    /// The request goes over an idle connection to that worker when one is pooled, and over a
    /// new one otherwise; a connection that carried a result back goes into the pool. When a
    /// pooled connection turns out to be dead before the worker has sent a byte of its reply,
    /// the worker closed it while idle and never saw this request, so it is sent again on a
    /// new connection.
    ///
    /// With a TLS identity configured the connection is mutual TLS and nothing is written
    /// before the handshake succeeds; a worker that does not speak TLS fails with
    /// [`SchedulerError::Tls`]. Without one the connection is plaintext, and a worker that
    /// requires TLS is reported the same way.
    ///
    /// # Errors
    ///
    /// [`SchedulerError::LocalResourceExhausted`] when this process has no free port or
    /// descriptor to dial with: that says nothing about the worker. Any other error is a
    /// transport or worker failure.
    pub async fn submit_task_to_worker(
        &self,
        task: &TaskEnvelope,
        target: SocketAddrV4,
    ) -> LibResult<TaskResultEnvelope> {
        let peer = target.to_string();
        if let Some(mut conn) = self.connections.take(target) {
            match Self::round_trip(&mut conn, task, target, false).await {
                Ok(reply) => {
                    self.connections.put(target, conn);
                    return Ok(reply);
                }
                Err(err) if conn.received() == 0 && is_connection_loss(&err) => {
                    log::debug!("pooled connection to {target} was closed; reconnecting");
                }
                Err(err) => return Err(tls_failure(&peer, err)),
            }
        }
        let mut conn = self.open_connection(target).await?;
        let reply = Self::round_trip(&mut conn, task, target, true)
            .await
            .map_err(|e| tls_failure(&peer, e))?;
        self.connections.put(target, conn);
        Ok(reply)
    }

    /// Dial `target`, riding out a shortage of local ports or descriptors.
    ///
    /// Such a shortage is not the worker's fault and usually passes within seconds as
    /// sockets leave `TIME_WAIT`, so the dial backs off and retries before it gives up with
    /// [`SchedulerError::LocalResourceExhausted`]. Any other connect error is returned at once.
    async fn open_connection(&self, target: SocketAddrV4) -> LibResult<WorkerConn> {
        let mut backoff = self.local_backoff;
        let tcp = loop {
            match TcpStream::connect(target).await {
                Ok(tcp) => break tcp,
                Err(err) if is_local_resource_error(&err) => match backoff.next_delay() {
                    Some(delay) => {
                        log::warn!(
                            "connect to {target} failed for lack of a local resource ({err}); \
                             retrying in {delay:?}"
                        );
                        crate::dispatch_rt::sleep(delay).await;
                    }
                    None => {
                        return Err(SchedulerError::LocalResourceExhausted(format!(
                            "cannot connect to {target}: {err}"
                        )));
                    }
                },
                Err(err) => return Err(err.into()),
            }
        };
        // Tasks are small request/response exchanges; waiting to coalesce writes only adds
        // latency.
        if let Err(err) = tcp.set_nodelay(true) {
            log::debug!("set_nodelay on connection to {target} failed: {err}");
        }
        match self.tls_context() {
            Some(tls) => {
                let stream = tls.connect(&target.ip().to_string(), tcp).await?;
                Ok(WorkerConn::tls(stream))
            }
            None => Ok(WorkerConn::plain(tcp)),
        }
    }

    /// One request and its reply on `conn`. A connection that was just opened carries the
    /// cluster token first and, in plaintext, is checked for a TLS-only worker; a pooled
    /// one is already authenticated.
    async fn round_trip(
        conn: &mut WorkerConn,
        task: &TaskEnvelope,
        target: SocketAddrV4,
        fresh: bool,
    ) -> LibResult<TaskResultEnvelope> {
        Self::send_request(conn, task, fresh).await?;
        if fresh && let Some(tcp) = conn.as_plain() {
            Self::refuse_tls_reply(tcp, &target.to_string()).await?;
        }
        Self::read_reply(conn, target).await
    }

    async fn send_request<S>(stream: &mut S, task: &TaskEnvelope, with_auth: bool) -> LibResult<()>
    where
        S: AsyncWrite + Unpin,
    {
        if with_auth && let Some(token) = atomic_data::env::get_auth_token() {
            Self::write_transport_frame(stream, TransportFrameKind::Auth, token.as_bytes()).await?;
        }
        let payload = task.encode_wire()?;
        Self::write_transport_frame(stream, TransportFrameKind::TaskEnvelope, &payload).await?;
        stream.flush().await?;
        Ok(())
    }

    async fn read_reply<S>(stream: &mut S, target: SocketAddrV4) -> LibResult<TaskResultEnvelope>
    where
        S: AsyncRead + Unpin,
    {
        let (kind, payload) = Self::read_transport_frame(stream).await?;
        match kind {
            TransportFrameKind::TaskResultEnvelope => {
                Ok(TaskResultEnvelope::decode_wire(&payload)?)
            }
            TransportFrameKind::Error => Err(SchedulerError::Transport(format!(
                "worker {target} refused the task: {}",
                String::from_utf8_lossy(&payload)
            ))),
            other => Err(SchedulerError::Transport(format!(
                "unexpected response frame kind: {other:?}"
            ))),
        }
    }

    /// A plaintext driver that reaches a TLS-only worker gets a TLS alert back instead of a
    /// transport frame; say so rather than report a garbled frame.
    async fn refuse_tls_reply(stream: &TcpStream, peer: &str) -> LibResult<()> {
        let mut head = [0_u8; TLS_SNIFF_LEN];
        for _ in 0..20 {
            let n = stream.peek(&mut head).await?;
            if n >= TLS_SNIFF_LEN {
                if looks_like_tls_record(&head) {
                    return Err(TlsError::PeerRequiresTls {
                        peer: peer.to_string(),
                    }
                    .into());
                }
                return Ok(());
            }
            if n == 0 {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    }

    async fn write_transport_frame<S>(
        stream: &mut S,
        frame_kind: TransportFrameKind,
        payload: &[u8],
    ) -> LibResult<()>
    where
        S: AsyncWrite + Unpin,
    {
        let frame = try_encode_transport_frame(frame_kind, payload)?;
        stream.write_all(&frame).await?;
        Ok(())
    }

    /// Reads one frame, refusing a declared length above the frame cap before allocating
    /// for it, so a misbehaving worker cannot make the driver allocate gigabytes.
    async fn read_transport_frame<S>(stream: &mut S) -> LibResult<(TransportFrameKind, Vec<u8>)>
    where
        S: AsyncRead + Unpin,
    {
        read_transport_frame(stream, max_frame_len())
            .await
            .map_err(|err| match err {
                FrameReadError::Io(io) => SchedulerError::from(io),
                FrameReadError::Malformed(data) => SchedulerError::from(data),
            })
    }
}

/// Whether `err` says the connection was closed under the request, as opposed to the worker
/// refusing or failing it.
fn is_connection_loss(err: &SchedulerError) -> bool {
    match err {
        SchedulerError::Io(io) => matches!(
            io.kind(),
            ErrorKind::UnexpectedEof
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::BrokenPipe
        ),
        _ => false,
    }
}

/// An I/O failure on a TLS stream that is really a TLS failure (an alert from the worker,
/// or bytes that are not TLS) becomes [`SchedulerError::Tls`].
fn tls_failure(peer: &str, err: SchedulerError) -> SchedulerError {
    match &err {
        SchedulerError::Io(io) => classify_io(peer, io).map_or(err, SchedulerError::Tls),
        _ => err,
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use atomic_data::distributed::{
        TRANSPORT_HEADER_LEN, encode_error_frame, try_encode_transport_frame,
    };
    use atomic_data::error::DataError;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    use super::*;

    fn task() -> TaskEnvelope {
        TaskEnvelope::new(1, 2, 3, 0, 0, "t".to_string(), vec![], vec![1, 2, 3])
    }

    /// Accepts one connection, drains the request frame, then runs `reply` on the socket.
    async fn serve_once<F, Fut>(reply: F) -> SocketAddrV4
    where
        F: FnOnce(TcpStream) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send,
    {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut header = [0_u8; TRANSPORT_HEADER_LEN];
            socket
                .read_exact(&mut header)
                .await
                .expect("request header");
            let len = u32::from_be_bytes([header[6], header[7], header[8], header[9]]) as usize;
            let mut body = vec![0_u8; len];
            socket.read_exact(&mut body).await.expect("request body");
            reply(socket).await;
        });
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)
    }

    async fn submit(addr: SocketAddrV4) -> LibResult<TaskResultEnvelope> {
        let scheduler = DistributedScheduler::new(4);
        tokio::time::timeout(
            Duration::from_secs(10),
            scheduler.submit_task_to_worker(&task(), addr),
        )
        .await
        .expect("submit must not hang")
    }

    /// How a [`serve_sessions`] server treats a connection.
    #[derive(Clone, Copy)]
    enum Session {
        /// Answer requests until the peer closes.
        Persistent,
        /// Close after the first reply, as a worker that predates connection reuse does.
        OneShot,
        /// Answer requests, but close the connection once it has been idle this long.
        IdleClose(Duration),
    }

    /// A worker stand-in that answers every task with a success result; returns its address
    /// and how many connections it has accepted.
    async fn serve_sessions(session: Session) -> (SocketAddrV4, Arc<AtomicUsize>) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let accepted = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&accepted);
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    loop {
                        let mut header = [0_u8; TRANSPORT_HEADER_LEN];
                        let read = socket.read_exact(&mut header);
                        let read = match session {
                            Session::IdleClose(idle) => {
                                match tokio::time::timeout(idle, read).await {
                                    Ok(read) => read,
                                    Err(_) => return,
                                }
                            }
                            _ => read.await,
                        };
                        if read.is_err() {
                            return;
                        }
                        let len = u32::from_be_bytes([header[6], header[7], header[8], header[9]]);
                        let mut body = vec![0_u8; len as usize];
                        if socket.read_exact(&mut body).await.is_err() {
                            return;
                        }
                        let Ok(task) = TaskEnvelope::decode_wire(&body) else {
                            return;
                        };
                        let reply = TaskResultEnvelope::ok(
                            task.run_id,
                            task.stage_id,
                            task.task_id,
                            task.attempt_id,
                            task.partition_id,
                            "w".to_string(),
                            vec![7],
                            None,
                        );
                        let bytes = reply.encode_wire().expect("encode reply");
                        let frame = try_encode_transport_frame(
                            TransportFrameKind::TaskResultEnvelope,
                            &bytes,
                        )
                        .unwrap();
                        if socket.write_all(&frame).await.is_err() {
                            return;
                        }
                        if matches!(session, Session::OneShot) {
                            return;
                        }
                    }
                });
            }
        });
        (SocketAddrV4::new(Ipv4Addr::LOCALHOST, port), accepted)
    }

    #[tokio::test]
    async fn test_conn_reused() {
        let (addr, accepted) = serve_sessions(Session::Persistent).await;
        let scheduler = DistributedScheduler::new(4);
        for _ in 0..20 {
            submit_on(&scheduler, addr).await.expect("task");
        }
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
        assert_eq!(scheduler.connections.idle_count(&addr), 1);
    }

    #[tokio::test]
    async fn test_one_shot_server() {
        let (addr, accepted) = serve_sessions(Session::OneShot).await;
        let scheduler = DistributedScheduler::new(4);
        for _ in 0..6 {
            submit_on(&scheduler, addr).await.expect("task");
        }
        assert_eq!(accepted.load(Ordering::SeqCst), 6);
    }

    #[tokio::test]
    async fn test_idle_close() {
        let idle = Duration::from_millis(40);
        let (addr, accepted) = serve_sessions(Session::IdleClose(idle)).await;
        let scheduler = DistributedScheduler::new(4);
        submit_on(&scheduler, addr).await.expect("first task");
        tokio::time::sleep(idle * 4).await;
        submit_on(&scheduler, addr)
            .await
            .expect("task after idle close");
        assert_eq!(accepted.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_concurrent_conns() {
        let (addr, accepted) = serve_sessions(Session::Persistent).await;
        let scheduler = DistributedScheduler::new(4);
        for _ in 0..3 {
            let runs: Vec<_> = (0..8).map(|_| submit_on(&scheduler, addr)).collect();
            for result in futures::future::join_all(runs).await {
                result.expect("task");
            }
        }
        assert!(accepted.load(Ordering::SeqCst) <= 8);
    }

    #[tokio::test]
    async fn test_pool_cleared() {
        let (addr, _accepted) = serve_sessions(Session::Persistent).await;
        let scheduler = DistributedScheduler::new(4);
        submit_on(&scheduler, addr).await.expect("task");
        scheduler.connections.clear(&addr);
        assert_eq!(scheduler.connections.idle_count(&addr), 0);
    }

    async fn submit_on(
        scheduler: &DistributedScheduler,
        addr: SocketAddrV4,
    ) -> LibResult<TaskResultEnvelope> {
        tokio::time::timeout(
            Duration::from_secs(10),
            scheduler.submit_task_to_worker(&task(), addr),
        )
        .await
        .expect("submit must not hang")
    }

    #[tokio::test]
    async fn test_reply_oversized() {
        let addr = serve_once(|mut socket| async move {
            let mut header =
                try_encode_transport_frame(TransportFrameKind::TaskResultEnvelope, &[]).unwrap();
            header[6..10].copy_from_slice(&u32::MAX.to_be_bytes());
            socket.write_all(&header).await.expect("write header");
            // Keep the socket open: a driver that allocated from the header would wait here.
            tokio::time::sleep(Duration::from_secs(5)).await;
        })
        .await;
        assert!(matches!(
            submit(addr).await,
            Err(SchedulerError::Base(DataError::FrameTooLarge { .. }))
        ));
    }

    #[tokio::test]
    async fn test_reply_error_frame() {
        let addr = serve_once(|mut socket| async move {
            socket
                .write_all(&encode_error_frame("worker is refusing"))
                .await
                .expect("write error frame");
        })
        .await;
        match submit(addr).await {
            Err(SchedulerError::Transport(message)) => {
                assert!(message.contains("worker is refusing"), "{message}");
            }
            other => panic!("expected a transport error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_reply_truncated() {
        let addr = serve_once(|mut socket| async move {
            let frame =
                try_encode_transport_frame(TransportFrameKind::TaskResultEnvelope, &[7; 64])
                    .unwrap();
            socket
                .write_all(&frame[..frame.len() - 10])
                .await
                .expect("write partial frame");
        })
        .await;
        assert!(matches!(submit(addr).await, Err(SchedulerError::Io(_))));
    }

    #[tokio::test]
    async fn test_reply_undecodable() {
        let addr = serve_once(|mut socket| async move {
            let frame =
                try_encode_transport_frame(TransportFrameKind::TaskResultEnvelope, &[0xAB; 40])
                    .unwrap();
            socket.write_all(&frame).await.expect("write junk result");
        })
        .await;
        assert!(submit(addr).await.is_err());
    }
}
