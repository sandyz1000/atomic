use std::net::SocketAddrV4;
use std::time::Duration;

use atomic_data::distributed::{
    FrameReadError, TaskEnvelope, TaskResultEnvelope, TransportFrameKind, WireDecode, WireEncode,
    max_frame_len, read_transport_frame, try_encode_transport_frame,
};
use atomic_data::tls::{TlsError, classify_io, looks_like_tls_record};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::error::{LibResult, SchedulerError};

use super::DistributedScheduler;

/// Bytes needed to tell a TLS record from a transport frame (`ATOM`).
const TLS_SNIFF_LEN: usize = 3;

impl DistributedScheduler {
    /// Send `task` to the worker at `target` and wait for its result.
    ///
    /// With a TLS identity configured the connection is mutual TLS and nothing is written
    /// before the handshake succeeds; a worker that does not speak TLS fails with
    /// [`SchedulerError::Tls`]. Without one the connection is plaintext, and a worker that
    /// requires TLS is reported the same way.
    pub async fn submit_task_to_worker(
        &self,
        task: &TaskEnvelope,
        target: SocketAddrV4,
    ) -> LibResult<TaskResultEnvelope> {
        let tcp = TcpStream::connect(target).await?;
        let peer = target.to_string();
        match self.tls_context() {
            Some(tls) => {
                let mut stream = tls.connect(&target.ip().to_string(), tcp).await?;
                Self::round_trip(&mut stream, task, target)
                    .await
                    .map_err(|e| tls_failure(&peer, e))
            }
            None => {
                let mut stream = tcp;
                Self::send_request(&mut stream, task).await?;
                Self::refuse_tls_reply(&stream, &peer).await?;
                Self::read_reply(&mut stream, target).await
            }
        }
    }

    async fn round_trip<S>(
        stream: &mut S,
        task: &TaskEnvelope,
        target: SocketAddrV4,
    ) -> LibResult<TaskResultEnvelope>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        Self::send_request(stream, task).await?;
        Self::read_reply(stream, target).await
    }

    async fn send_request<S>(stream: &mut S, task: &TaskEnvelope) -> LibResult<()>
    where
        S: AsyncWrite + Unpin,
    {
        if let Some(token) = atomic_data::env::get_auth_token() {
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
    use std::time::Duration;

    use atomic_data::distributed::{
        TRANSPORT_HEADER_LEN, encode_error_frame, encode_transport_frame,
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

    #[tokio::test]
    async fn test_reply_oversized() {
        let addr = serve_once(|mut socket| async move {
            let mut header = encode_transport_frame(TransportFrameKind::TaskResultEnvelope, &[]);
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
            let frame = encode_transport_frame(TransportFrameKind::TaskResultEnvelope, &[7; 64]);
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
            let frame = encode_transport_frame(TransportFrameKind::TaskResultEnvelope, &[0xAB; 40]);
            socket.write_all(&frame).await.expect("write junk result");
        })
        .await;
        assert!(submit(addr).await.is_err());
    }
}
