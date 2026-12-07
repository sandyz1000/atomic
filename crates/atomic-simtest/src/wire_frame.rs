//! Whole transport frames on an async stream.
//!
//! [`FakeWorker`](crate::FakeWorker) and [`ChaosProxy`](crate::ChaosProxy) both work in
//! units of `atomic_data::distributed` transport frames (10-byte header plus payload).
//! This module reads and writes those units without interpreting the payload.

use std::net::SocketAddrV4;

use atomic_data::distributed::{
    TRANSPORT_HEADER_LEN, TaskEnvelope, TaskResultEnvelope, TransportFrameKind, WireDecode,
    WireEncode, WorkerCapabilities, parse_transport_header, try_encode_transport_frame,
};
use atomic_data::error::DataError;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

/// Largest payload this harness will allocate for. Keeps a corrupted length field from
/// turning into a multi-gigabyte allocation inside a test.
pub const MAX_FRAME_PAYLOAD: usize = 64 * 1024 * 1024;

/// Failure while reading, writing or decoding a frame.
#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    #[error("frame i/o failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("frame payload of {0} bytes exceeds the harness cap")]
    TooLarge(usize),
    #[error("malformed frame: {0}")]
    Wire(#[from] DataError),
    #[error("expected a {expected:?} frame, got {actual:?}")]
    UnexpectedKind {
        expected: TransportFrameKind,
        actual: TransportFrameKind,
    },
}

pub type FrameResult<T> = Result<T, FrameError>;

/// One transport frame as it appears on the wire: header bytes followed by the payload.
///
/// The header is kept verbatim so a proxy can forward, truncate or corrupt a frame
/// without re-encoding it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawFrame {
    bytes: Vec<u8>,
}

impl RawFrame {
    /// Builds a well-formed frame around `payload`.
    pub fn new(kind: TransportFrameKind, payload: &[u8]) -> Self {
        Self {
            bytes: try_encode_transport_frame(kind, payload).unwrap(),
        }
    }

    /// Wraps bytes that are already a header plus payload.
    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self { bytes }
    }

    /// Header and payload, exactly as sent.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    /// Total length on the wire.
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// Payload bytes after the fixed header.
    pub fn payload(&self) -> &[u8] {
        self.bytes.get(TRANSPORT_HEADER_LEN..).unwrap_or_default()
    }

    /// Payload copied into its own allocation. Decode with this, not [`payload`](Self::payload):
    /// rkyv needs aligned input, and the payload sits at offset 10 inside the frame.
    pub fn to_payload(&self) -> Vec<u8> {
        self.payload().to_vec()
    }

    /// Parses the header. Fails on a corrupted magic, version or kind.
    pub fn kind(&self) -> FrameResult<TransportFrameKind> {
        let header: &[u8; TRANSPORT_HEADER_LEN] = self
            .bytes
            .get(..TRANSPORT_HEADER_LEN)
            .and_then(|h| h.try_into().ok())
            .ok_or_else(|| DataError::Other("frame shorter than its header".to_string()))?;
        Ok(parse_transport_header(header)?.0)
    }
}

/// Reads one whole frame. Returns `Ok(None)` on a clean end of stream before any byte of
/// the next frame, so callers can tell a closed peer from a half-sent frame.
pub async fn read_frame<R>(reader: &mut R) -> FrameResult<Option<RawFrame>>
where
    R: AsyncRead + Unpin,
{
    let mut header = [0_u8; TRANSPORT_HEADER_LEN];
    match reader.read(&mut header[..1]).await? {
        0 => return Ok(None),
        _ => reader.read_exact(&mut header[1..]).await.map(|_| ())?,
    }
    // Read the length straight from the header: a proxy must forward frames whose
    // magic or kind it does not understand.
    let payload_len = u32::from_be_bytes([header[6], header[7], header[8], header[9]]) as usize;
    if payload_len > MAX_FRAME_PAYLOAD {
        return Err(FrameError::TooLarge(payload_len));
    }
    let mut bytes = Vec::with_capacity(TRANSPORT_HEADER_LEN + payload_len);
    bytes.extend_from_slice(&header);
    bytes.resize(TRANSPORT_HEADER_LEN + payload_len, 0);
    reader
        .read_exact(&mut bytes[TRANSPORT_HEADER_LEN..])
        .await?;
    Ok(Some(RawFrame { bytes }))
}

/// Writes `bytes` and flushes.
pub async fn write_bytes<W>(writer: &mut W, bytes: &[u8]) -> FrameResult<()>
where
    W: AsyncWrite + Unpin,
{
    writer.write_all(bytes).await?;
    writer.flush().await?;
    Ok(())
}

/// One driver-style exchange: connect, send `task` as a frame, read one frame back and
/// decode it as a [`TaskResultEnvelope`].
///
/// # Errors
///
/// Fails if the peer closes early, sends a truncated frame, or answers with a frame of
/// another kind.
pub async fn round_trip(
    addr: SocketAddrV4,
    task: &TaskEnvelope,
) -> FrameResult<TaskResultEnvelope> {
    let mut stream = TcpStream::connect(addr).await?;
    let payload = task.encode_wire()?;
    let frame = RawFrame::new(TransportFrameKind::TaskEnvelope, &payload);
    write_bytes(&mut stream, frame.as_bytes()).await?;

    let reply = read_frame(&mut stream)
        .await?
        .ok_or_else(|| FrameError::Io(std::io::Error::from(std::io::ErrorKind::UnexpectedEof)))?;
    let kind = reply.kind()?;
    if kind != TransportFrameKind::TaskResultEnvelope {
        return Err(FrameError::UnexpectedKind {
            expected: TransportFrameKind::TaskResultEnvelope,
            actual: kind,
        });
    }
    Ok(TaskResultEnvelope::decode_wire(&reply.to_payload())?)
}

/// The driver's handshake: connect, send a `WorkerCapabilities` request frame and decode
/// the worker's answer.
///
/// # Errors
///
/// Fails if the peer closes early or answers with a frame of another kind.
pub async fn probe_capabilities(addr: SocketAddrV4) -> FrameResult<WorkerCapabilities> {
    let mut stream = TcpStream::connect(addr).await?;
    let request = RawFrame::new(TransportFrameKind::WorkerCapabilities, &[]);
    write_bytes(&mut stream, request.as_bytes()).await?;

    let reply = read_frame(&mut stream)
        .await?
        .ok_or_else(|| FrameError::Io(std::io::Error::from(std::io::ErrorKind::UnexpectedEof)))?;
    let kind = reply.kind()?;
    if kind != TransportFrameKind::WorkerCapabilities {
        return Err(FrameError::UnexpectedKind {
            expected: TransportFrameKind::WorkerCapabilities,
            actual: kind,
        });
    }
    Ok(WorkerCapabilities::decode_wire(&reply.to_payload())?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_frame_roundtrip() {
        let frame = RawFrame::new(TransportFrameKind::Auth, b"token");
        let mut reader: &[u8] = frame.as_bytes();
        let read = read_frame(&mut reader).await.expect("read").expect("frame");
        assert_eq!(read, frame);
        assert_eq!(read.payload(), b"token");
    }

    #[tokio::test]
    async fn test_clean_eof() {
        let mut reader: &[u8] = &[];
        assert!(read_frame(&mut reader).await.expect("read").is_none());
    }

    #[tokio::test]
    async fn test_truncated_errors() {
        let frame = RawFrame::new(TransportFrameKind::Auth, b"token");
        let mut reader: &[u8] = &frame.as_bytes()[..frame.len() - 1];
        assert!(matches!(
            read_frame(&mut reader).await,
            Err(FrameError::Io(_))
        ));
    }

    #[tokio::test]
    async fn test_oversized_rejected() {
        let mut header = RawFrame::new(TransportFrameKind::Auth, &[]).into_bytes();
        header[6..10].copy_from_slice(&u32::MAX.to_be_bytes());
        let mut reader: &[u8] = &header;
        assert!(matches!(
            read_frame(&mut reader).await,
            Err(FrameError::TooLarge(_))
        ));
    }
}
