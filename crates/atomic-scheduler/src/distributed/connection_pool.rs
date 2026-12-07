//! Idle connections from the driver to each worker's task port.
//!
//! Opening a connection per task leaves one socket in `TIME_WAIT` per task, and a driver that
//! dispatches thousands of small tasks a second runs out of ephemeral ports. A connection
//! that finished a request cleanly goes back here and carries the next task to the same
//! worker; with TLS this also saves the handshake. The worker serves any number of requests
//! on one connection and closes it after its own idle timeout, which is longer than
//! [`IDLE_TIMEOUT`], so in steady state the driver retires idle connections.

use std::io;
use std::net::SocketAddrV4;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use dashmap::DashMap;
use futures::FutureExt;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;

/// How long a connection may sit unused before the driver closes it.
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Idle connections kept per worker; a task that finds the pool full closes its connection.
const MAX_IDLE_PER_WORKER: usize = 64;

enum Transport {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

/// A connection to a worker's task port, plaintext or mutual TLS.
pub(crate) struct WorkerConn {
    transport: Transport,
    received: u64,
}

impl WorkerConn {
    pub(crate) fn plain(stream: TcpStream) -> Self {
        Self {
            transport: Transport::Plain(stream),
            received: 0,
        }
    }

    pub(crate) fn tls(stream: TlsStream<TcpStream>) -> Self {
        Self {
            transport: Transport::Tls(Box::new(stream)),
            received: 0,
        }
    }

    /// The plaintext socket, for the check that tells a TLS alert from a transport frame.
    pub(crate) fn as_plain(&self) -> Option<&TcpStream> {
        match &self.transport {
            Transport::Plain(stream) => Some(stream),
            Transport::Tls(_) => None,
        }
    }

    /// Bytes read from the worker since this was last cleared.
    pub(crate) fn received(&self) -> u64 {
        self.received
    }

    pub(crate) fn clear_received(&mut self) {
        self.received = 0;
    }

    fn socket(&self) -> &TcpStream {
        match &self.transport {
            Transport::Plain(stream) => stream,
            Transport::Tls(stream) => stream.get_ref().0,
        }
    }

    /// Whether the worker has closed the connection (or sent anything unprompted, which an
    /// idle connection never expects).
    fn is_unusable(&self) -> bool {
        let mut probe = [0_u8; 1];
        self.socket().peek(&mut probe).now_or_never().is_some()
    }
}

impl AsyncRead for WorkerConn {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let polled = match &mut self.transport {
            Transport::Plain(stream) => Pin::new(stream).poll_read(cx, buf),
            Transport::Tls(stream) => Pin::new(stream).poll_read(cx, buf),
        };
        if polled.is_ready() {
            self.received += (buf.filled().len() - before) as u64;
        }
        polled
    }
}

impl AsyncWrite for WorkerConn {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut self.transport {
            Transport::Plain(stream) => Pin::new(stream).poll_write(cx, data),
            Transport::Tls(stream) => Pin::new(stream).poll_write(cx, data),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.transport {
            Transport::Plain(stream) => Pin::new(stream).poll_flush(cx),
            Transport::Tls(stream) => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.transport {
            Transport::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            Transport::Tls(stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }
}

struct Idle {
    conn: WorkerConn,
    since: Instant,
}

/// Idle [`WorkerConn`]s by worker endpoint.
#[derive(Default)]
pub(crate) struct ConnectionPool {
    idle: DashMap<SocketAddrV4, Vec<Idle>>,
}

impl ConnectionPool {
    /// The most recently used live connection to `target`, if any. Connections that sat past
    /// the idle timeout or that the worker has closed are dropped on the way.
    pub(crate) fn take(&self, target: SocketAddrV4) -> Option<WorkerConn> {
        let mut entry = self.idle.get_mut(&target)?;
        while let Some(idle) = entry.pop() {
            if idle.since.elapsed() < IDLE_TIMEOUT && !idle.conn.is_unusable() {
                return Some(idle.conn);
            }
        }
        None
    }

    /// Keep `conn` for the next task to `target`, or close it when enough are idle already.
    pub(crate) fn put(&self, target: SocketAddrV4, mut conn: WorkerConn) {
        conn.clear_received();
        let mut entry = self.idle.entry(target).or_default();
        if entry.len() < MAX_IDLE_PER_WORKER {
            entry.push(Idle {
                conn,
                since: Instant::now(),
            });
        }
    }

    /// Close every idle connection to `target`.
    pub(crate) fn clear(&self, target: &SocketAddrV4) {
        self.idle.remove(target);
    }

    /// Idle connections currently held for `target`.
    #[cfg(test)]
    pub(crate) fn idle_count(&self, target: &SocketAddrV4) -> usize {
        self.idle.get(target).map_or(0, |entry| entry.len())
    }
}
