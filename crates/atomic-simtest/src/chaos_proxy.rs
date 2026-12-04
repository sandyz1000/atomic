//! An in-process TCP proxy that injects faults between a client and a target.
//!
//! [`ChaosProxy`] relays whole transport frames in both directions. For every frame it asks
//! its [`FaultScript`] whether to interfere: delay it, drop the connection, truncate it,
//! duplicate it or corrupt a byte. Production transport code is untouched; the client just
//! connects to the proxy's address instead of the target's.
//!
//! Event indices count frames per direction across all connections the proxy has served,
//! in the order the proxy reads them. Sequential traffic therefore replays identically for
//! a given script; concurrent connections interleave in scheduler order.

use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};

use crate::fault_script::{EventKind, Fault, FaultScript};
use crate::wire_frame::{RawFrame, read_frame, write_bytes};

/// A fault the proxy applied, for assertions and replay comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppliedFault {
    pub kind: EventKind,
    pub index: u64,
    pub fault: Fault,
}

struct ProxyState {
    script: FaultScript,
    requests: AtomicU64,
    responses: AtomicU64,
    applied: Mutex<Vec<AppliedFault>>,
}

impl ProxyState {
    /// Claims the next event index for `kind` and records the fault, if any.
    fn next_fault(&self, kind: EventKind) -> Option<Fault> {
        let counter = match kind {
            EventKind::Request => &self.requests,
            EventKind::Response => &self.responses,
        };
        let index = counter.fetch_add(1, Ordering::SeqCst);
        let fault = self.script.fault_for(kind, index)?;
        self.applied
            .lock()
            .push(AppliedFault { kind, index, fault });
        Some(fault)
    }
}

/// A fault-injecting TCP proxy. Dropping it stops the listener and every relayed
/// connection.
///
/// ```
/// use atomic_simtest::{
///     Behavior, ChaosProxy, EventKind, FakeWorker, Fault, FaultScript, noop_task, round_trip,
/// };
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let worker = FakeWorker::spawn(Behavior::succeed()).await.expect("bind");
/// let script = FaultScript::none().with_fault_at(EventKind::Response, 0, Fault::DropConnection);
/// let proxy = ChaosProxy::spawn(worker.addr(), script).await.expect("bind");
///
/// // The first response is dropped; the retry goes through.
/// assert!(round_trip(proxy.addr(), &noop_task(0)).await.is_err());
/// assert!(round_trip(proxy.addr(), &noop_task(0)).await.is_ok());
/// # }
/// ```
pub struct ChaosProxy {
    addr: SocketAddrV4,
    state: Arc<ProxyState>,
    accept_loop: JoinHandle<()>,
}

impl ChaosProxy {
    /// Starts a proxy on a free loopback port that forwards to `target`.
    ///
    /// # Errors
    ///
    /// Fails if no loopback port can be bound.
    pub async fn spawn(target: SocketAddrV4, script: FaultScript) -> std::io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, listener.local_addr()?.port());
        let state = Arc::new(ProxyState {
            script,
            requests: AtomicU64::new(0),
            responses: AtomicU64::new(0),
            applied: Mutex::new(Vec::new()),
        });
        let accept_loop = tokio::spawn(accept_loop(listener, target, Arc::clone(&state)));
        Ok(Self {
            addr,
            state,
            accept_loop,
        })
    }

    /// Address clients connect to.
    pub fn addr(&self) -> SocketAddrV4 {
        self.addr
    }

    /// Faults applied so far, in the order they fired.
    pub fn applied(&self) -> Vec<AppliedFault> {
        self.state.applied.lock().clone()
    }

    /// Frames read from clients so far.
    pub fn requests_seen(&self) -> u64 {
        self.state.requests.load(Ordering::SeqCst)
    }

    /// Frames read from the target so far.
    pub fn responses_seen(&self) -> u64 {
        self.state.responses.load(Ordering::SeqCst)
    }
}

impl Drop for ChaosProxy {
    fn drop(&mut self) {
        // Aborting the accept loop drops its `JoinSet`, which aborts every relay.
        self.accept_loop.abort();
    }
}

async fn accept_loop(listener: TcpListener, target: SocketAddrV4, state: Arc<ProxyState>) {
    let mut relays = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((client, _peer)) => {
                    relays.spawn(relay(client, target, Arc::clone(&state)));
                }
                Err(_) => return,
            },
            Some(_) = relays.join_next() => {}
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum PumpEnd {
    /// The source closed cleanly; the sink's write side has been shut down.
    Eof,
    /// A fault or an I/O error ended the connection; both directions must stop.
    Closed,
}

async fn relay(client: TcpStream, target: SocketAddrV4, state: Arc<ProxyState>) {
    let Ok(upstream) = TcpStream::connect(target).await else {
        return;
    };
    let (client_read, client_write) = client.into_split();
    let (upstream_read, upstream_write) = upstream.into_split();

    let requests = pump(client_read, upstream_write, EventKind::Request, &state);
    let responses = pump(upstream_read, client_write, EventKind::Response, &state);
    tokio::pin!(requests, responses);

    // On a clean EOF the other direction may still be carrying a reply, so let it finish.
    // On a fault, returning drops both pumps and closes all four socket halves.
    tokio::select! {
        end = &mut requests => if end == PumpEnd::Eof { (&mut responses).await; },
        end = &mut responses => if end == PumpEnd::Eof { (&mut requests).await; },
    }
}

async fn pump<R, W>(mut source: R, mut sink: W, kind: EventKind, state: &ProxyState) -> PumpEnd
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    loop {
        let frame = match read_frame(&mut source).await {
            Ok(Some(frame)) => frame,
            Ok(None) => {
                let _ = sink.shutdown().await;
                return PumpEnd::Eof;
            }
            Err(_) => return PumpEnd::Closed,
        };
        let fault = state.next_fault(kind);
        if !forward(&mut sink, &frame, fault).await {
            return PumpEnd::Closed;
        }
    }
}

/// Writes `frame` to `sink` under `fault`. Returns whether the connection stays usable.
async fn forward<W>(sink: &mut W, frame: &RawFrame, fault: Option<Fault>) -> bool
where
    W: AsyncWrite + Unpin,
{
    let bytes = frame.as_bytes();
    let written = match fault {
        None => write_bytes(sink, bytes).await,
        Some(Fault::Delay(duration)) => {
            tokio::time::sleep(duration).await;
            write_bytes(sink, bytes).await
        }
        Some(Fault::DropConnection) => return false,
        Some(Fault::Truncate { keep }) => {
            let keep = keep.min(bytes.len().saturating_sub(1));
            let _ = write_bytes(sink, &bytes[..keep]).await;
            return false;
        }
        Some(Fault::Duplicate) => match write_bytes(sink, bytes).await {
            Ok(()) => write_bytes(sink, bytes).await,
            Err(e) => Err(e),
        },
        Some(Fault::Corrupt { offset, xor }) => {
            let mut corrupted = bytes.to_vec();
            let at = offset % corrupted.len();
            corrupted[at] ^= xor;
            write_bytes(sink, &corrupted).await
        }
    };
    written.is_ok()
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use atomic_data::distributed::{
        ResultStatus, TaskResultEnvelope, TransportFrameKind, WireDecode, WireEncode,
    };

    use super::*;
    use crate::fake_worker::{Behavior, FakeWorker};
    use crate::fault_script::SimSeed;
    use crate::task_fixture::noop_task;
    use crate::wire_frame::{FrameError, round_trip};

    async fn proxied(script: FaultScript) -> (FakeWorker, ChaosProxy) {
        let worker = FakeWorker::spawn(Behavior::succeed()).await.expect("bind");
        let proxy = ChaosProxy::spawn(worker.addr(), script)
            .await
            .expect("bind");
        (worker, proxy)
    }

    #[tokio::test]
    async fn test_clean_forwarding() {
        let (worker, proxy) = proxied(FaultScript::none()).await;
        for partition in 0..3 {
            let result = round_trip(proxy.addr(), &noop_task(partition))
                .await
                .expect("reply");
            assert_eq!(result.status, ResultStatus::Success);
            assert_eq!(result.partition_id, partition);
        }
        assert_eq!(worker.task_count(), 3);
        assert_eq!(proxy.requests_seen(), 3);
        assert_eq!(proxy.responses_seen(), 3);
        assert!(proxy.applied().is_empty());
    }

    #[tokio::test]
    async fn test_delay_applied() {
        let delay = Duration::from_millis(150);
        let script = FaultScript::none().with_fault_at(EventKind::Response, 0, Fault::Delay(delay));
        let (_worker, proxy) = proxied(script).await;
        let started = Instant::now();
        let result = round_trip(proxy.addr(), &noop_task(0)).await;
        assert!(result.is_ok());
        assert!(started.elapsed() >= delay);
    }

    #[tokio::test]
    async fn test_drop_response() {
        let script =
            FaultScript::none().with_fault_at(EventKind::Response, 0, Fault::DropConnection);
        let (worker, proxy) = proxied(script).await;
        let outcome = round_trip(proxy.addr(), &noop_task(0)).await;
        assert!(matches!(outcome, Err(FrameError::Io(_))));
        assert_eq!(worker.task_count(), 1, "the task still reached the worker");
    }

    #[tokio::test]
    async fn test_drop_request() {
        let script =
            FaultScript::none().with_fault_at(EventKind::Request, 0, Fault::DropConnection);
        let (worker, proxy) = proxied(script).await;
        assert!(round_trip(proxy.addr(), &noop_task(0)).await.is_err());
        assert_eq!(worker.task_count(), 0, "the task never reached the worker");
    }

    #[tokio::test]
    async fn test_truncate_response() {
        let script =
            FaultScript::none().with_fault_at(EventKind::Response, 0, Fault::Truncate { keep: 12 });
        let (_worker, proxy) = proxied(script).await;
        let outcome = round_trip(proxy.addr(), &noop_task(0)).await;
        assert!(matches!(outcome, Err(FrameError::Io(_))));
    }

    /// Sends one task and returns the first raw frame the peer answers with, plus a reader
    /// positioned for further frames.
    async fn first_reply(addr: SocketAddrV4) -> (TcpStream, RawFrame) {
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        let payload = noop_task(0).encode_wire().expect("encode");
        let request = RawFrame::new(TransportFrameKind::TaskEnvelope, &payload);
        write_bytes(&mut stream, request.as_bytes())
            .await
            .expect("write");
        let reply = read_frame(&mut stream).await.expect("read").expect("frame");
        (stream, reply)
    }

    #[tokio::test]
    async fn test_duplicate_response() {
        let script = FaultScript::none().with_fault_at(EventKind::Response, 0, Fault::Duplicate);
        let (_worker, proxy) = proxied(script).await;
        let (mut stream, first) = first_reply(proxy.addr()).await;
        let second = read_frame(&mut stream).await.expect("read").expect("frame");
        assert_eq!(first, second);
        assert!(TaskResultEnvelope::decode_wire(&first.to_payload()).is_ok());
    }

    #[tokio::test]
    async fn test_corrupt_payload() {
        // Offset 20 lands inside the payload, past the 10-byte header.
        let script = FaultScript::none().with_fault_at(
            EventKind::Response,
            0,
            Fault::Corrupt {
                offset: 20,
                xor: 0xFF,
            },
        );
        let (_worker, corrupting) = proxied(script).await;
        let (_clean_worker, clean) = proxied(FaultScript::none()).await;

        let (_s1, corrupted) = first_reply(corrupting.addr()).await;
        let (_s2, expected) = first_reply(clean.addr()).await;

        let differing = corrupted
            .as_bytes()
            .iter()
            .zip(expected.as_bytes())
            .filter(|(a, b)| a != b)
            .count();
        assert_eq!(differing, 1, "exactly one byte is corrupted");
        assert_eq!(corrupted.as_bytes()[20] ^ expected.as_bytes()[20], 0xFF);
    }

    #[tokio::test]
    async fn test_same_seed_same_faults() {
        async fn run(seed: u64) -> Vec<AppliedFault> {
            let script = FaultScript::from_seed(SimSeed::new(seed))
                .with_fault_per_mille(600)
                .with_max_delay(Duration::from_millis(5));
            let (_worker, proxy) = proxied(script).await;
            for partition in 0..12 {
                let _ = tokio::time::timeout(
                    Duration::from_millis(500),
                    round_trip(proxy.addr(), &noop_task(partition)),
                )
                .await;
            }
            proxy.applied()
        }
        let first = run(2024).await;
        let second = run(2024).await;
        assert!(!first.is_empty(), "a 60% rate must inject something");
        assert_eq!(first, second);
    }
}
