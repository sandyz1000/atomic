use std::sync::OnceLock;

use tokio::io::{AsyncRead, AsyncReadExt};

use crate::error::{DataError, DataResult};

pub const TRANSPORT_FRAME_MAGIC: [u8; 4] = *b"ATOM";
pub const TRANSPORT_FRAME_VERSION_V1: u8 = 1;
pub const TRANSPORT_HEADER_LEN: usize = 10;

/// Default upper bound on one frame's payload: 64 MiB.
///
/// The effective bound is [`max_frame_len`], which an operator can raise or lower with the
/// `ATOMIC_MAX_FRAME_LEN` environment variable (a byte count). Every reader checks the
/// declared length against it before allocating, so a peer cannot force a multi-gigabyte
/// allocation by lying in the 4-byte length field.
pub const MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

/// Environment variable that overrides [`MAX_FRAME_LEN`], in bytes.
pub const MAX_FRAME_LEN_ENV: &str = "ATOMIC_MAX_FRAME_LEN";

/// Payload cap for the connection-opening [`TransportFrameKind::Auth`] frame. A cluster token
/// is a short string, so an unauthenticated peer gets no more than this much of the worker's
/// memory before the token is checked.
pub const MAX_AUTH_FRAME_LEN: usize = 4 * 1024;

/// Payload cap for a [`TransportFrameKind::Error`] frame; longer messages are truncated.
pub const MAX_ERROR_FRAME_LEN: usize = 1024;

/// Largest buffer reserved before any payload byte has arrived.
const INITIAL_PAYLOAD_RESERVE: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportFrameKind {
    TaskEnvelope = 3,
    TaskResultEnvelope = 4,
    WorkerCapabilities = 5,
    /// Connection-opening auth frame; payload is the raw cluster token bytes.
    /// Required as the first frame when the receiver has an auth token configured.
    Auth = 6,
    /// A worker's refusal to process a request on this connection; the payload is a UTF-8
    /// message of at most [`MAX_ERROR_FRAME_LEN`] bytes. The worker closes the connection
    /// after sending it and keeps serving other connections.
    Error = 7,
}

impl TryFrom<u8> for TransportFrameKind {
    type Error = DataError;

    fn try_from(value: u8) -> Result<Self, <Self as TryFrom<u8>>::Error> {
        match value {
            3 => Ok(Self::TaskEnvelope),
            4 => Ok(Self::TaskResultEnvelope),
            5 => Ok(Self::WorkerCapabilities),
            6 => Ok(Self::Auth),
            7 => Ok(Self::Error),
            _ => Err(DataError::Other(format!(
                "unknown transport frame kind: {}",
                value
            ))),
        }
    }
}

/// Effective frame payload cap: `ATOMIC_MAX_FRAME_LEN` if set to a valid byte count,
/// otherwise [`MAX_FRAME_LEN`]. Read once per process.
pub fn max_frame_len() -> usize {
    static LIMIT: OnceLock<usize> = OnceLock::new();
    *LIMIT.get_or_init(|| parse_frame_limit(std::env::var(MAX_FRAME_LEN_ENV).ok().as_deref()))
}

fn parse_frame_limit(raw: Option<&str>) -> usize {
    match raw.map(str::trim) {
        None | Some("") => MAX_FRAME_LEN,
        Some(value) => match value.parse::<usize>() {
            // The length field is a u32, so a larger limit could never be reached anyway.
            Ok(limit) if limit > 0 => limit.min(u32::MAX as usize),
            _ => {
                log::warn!(
                    "ignoring invalid {MAX_FRAME_LEN_ENV}={value:?}; using {MAX_FRAME_LEN} bytes"
                );
                MAX_FRAME_LEN
            }
        },
    }
}

/// Builds one frame: header plus `payload`.
///
/// # Panics
///
/// Panics if `payload` exceeds [`max_frame_len`]. Use it only for payloads that are small by
/// construction (an auth token, an empty request); anything sized by user data goes through
/// [`try_encode_transport_frame`].
pub fn encode_transport_frame(kind: TransportFrameKind, payload: &[u8]) -> Vec<u8> {
    try_encode_transport_frame(kind, payload).unwrap_or_else(|err| panic!("{err}"))
}

/// Builds one frame: header plus `payload`.
///
/// # Errors
///
/// Returns [`DataError::FrameTooLarge`] if `payload` exceeds [`max_frame_len`]; the length
/// field is a `u32`, so a longer payload could not be framed faithfully.
pub fn try_encode_transport_frame(kind: TransportFrameKind, payload: &[u8]) -> DataResult<Vec<u8>> {
    let limit = max_frame_len();
    let too_large = || DataError::FrameTooLarge {
        len: payload.len(),
        limit,
    };
    if payload.len() > limit {
        return Err(too_large());
    }
    let len = u32::try_from(payload.len()).map_err(|_| too_large())?;
    let mut frame = Vec::with_capacity(TRANSPORT_HEADER_LEN + payload.len());
    frame.extend_from_slice(&TRANSPORT_FRAME_MAGIC);
    frame.push(TRANSPORT_FRAME_VERSION_V1);
    frame.push(kind as u8);
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(payload);
    Ok(frame)
}

/// Builds an [`TransportFrameKind::Error`] frame carrying `message`, truncated to
/// [`MAX_ERROR_FRAME_LEN`] bytes on a character boundary.
pub fn encode_error_frame(message: &str) -> Vec<u8> {
    let mut end = message.len().min(MAX_ERROR_FRAME_LEN);
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    let payload = &message.as_bytes()[..end];
    let mut frame = Vec::with_capacity(TRANSPORT_HEADER_LEN + payload.len());
    frame.extend_from_slice(&TRANSPORT_FRAME_MAGIC);
    frame.push(TRANSPORT_FRAME_VERSION_V1);
    frame.push(TransportFrameKind::Error as u8);
    // `payload.len() <= MAX_ERROR_FRAME_LEN`, which fits a u32.
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}

/// Parses a frame header, rejecting a declared payload longer than [`max_frame_len`].
pub fn parse_transport_header(
    header: &[u8; TRANSPORT_HEADER_LEN],
) -> DataResult<(TransportFrameKind, usize)> {
    parse_transport_header_with_limit(header, max_frame_len())
}

/// Like [`parse_transport_header`] with an explicit payload cap, for readers that accept
/// only small frames at a given point (for example the first frame of an unauthenticated
/// connection).
pub fn parse_transport_header_with_limit(
    header: &[u8; TRANSPORT_HEADER_LEN],
    limit: usize,
) -> DataResult<(TransportFrameKind, usize)> {
    if header[..4] != TRANSPORT_FRAME_MAGIC {
        return Err(DataError::Other(
            "invalid transport frame magic".to_string(),
        ));
    }

    if header[4] != TRANSPORT_FRAME_VERSION_V1 {
        return Err(DataError::Other(format!(
            "unsupported transport frame version: {}",
            header[4]
        )));
    }

    let kind = TransportFrameKind::try_from(header[5])?;
    let payload_len = u32::from_be_bytes([header[6], header[7], header[8], header[9]]) as usize;
    if payload_len > limit {
        return Err(DataError::FrameTooLarge {
            len: payload_len,
            limit,
        });
    }
    Ok((kind, payload_len))
}

/// Failure to read a frame from a stream.
#[derive(Debug, thiserror::Error)]
pub enum FrameReadError {
    /// The peer closed the stream or the read failed; there is nothing to answer.
    #[error("frame read failed: {0}")]
    Io(#[from] std::io::Error),
    /// The bytes read are not a valid frame (bad magic, unknown kind, over-size length).
    #[error("malformed frame: {0}")]
    Malformed(#[from] DataError),
}

/// Reads and validates one frame header; no payload byte is read.
///
/// # Errors
///
/// [`FrameReadError::Io`] on a short or failed read, [`FrameReadError::Malformed`] when the
/// header is invalid or declares more than `limit` bytes.
pub async fn read_transport_header<R>(
    reader: &mut R,
    limit: usize,
) -> Result<(TransportFrameKind, usize), FrameReadError>
where
    R: AsyncRead + Unpin,
{
    let mut header = [0_u8; TRANSPORT_HEADER_LEN];
    reader.read_exact(&mut header).await?;
    Ok(parse_transport_header_with_limit(&header, limit)?)
}

/// Reads exactly `len` payload bytes.
///
/// The buffer grows with the bytes that actually arrive instead of being sized from the
/// declared length, so a peer that announces a large frame and then stalls costs at most
/// 64 KiB, not `len`.
///
/// # Errors
///
/// [`FrameReadError::Io`] with `UnexpectedEof` if the stream ends before `len` bytes.
pub async fn read_transport_payload<R>(
    reader: &mut R,
    len: usize,
) -> Result<Vec<u8>, FrameReadError>
where
    R: AsyncRead + Unpin,
{
    let mut payload = Vec::with_capacity(len.min(INITIAL_PAYLOAD_RESERVE));
    let read = reader.take(len as u64).read_to_end(&mut payload).await?;
    if read != len {
        return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
    }
    Ok(payload)
}

/// Reads one whole frame, rejecting a payload longer than `limit` before reading it.
///
/// # Errors
///
/// See [`read_transport_header`] and [`read_transport_payload`].
pub async fn read_transport_frame<R>(
    reader: &mut R,
    limit: usize,
) -> Result<(TransportFrameKind, Vec<u8>), FrameReadError>
where
    R: AsyncRead + Unpin,
{
    let (kind, len) = read_transport_header(reader, limit).await?;
    let payload = read_transport_payload(reader, len).await?;
    Ok((kind, payload))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header_with_len(len: u32) -> [u8; TRANSPORT_HEADER_LEN] {
        let frame = encode_transport_frame(TransportFrameKind::TaskEnvelope, &[]);
        let mut header = [0_u8; TRANSPORT_HEADER_LEN];
        header.copy_from_slice(&frame[..TRANSPORT_HEADER_LEN]);
        header[6..10].copy_from_slice(&len.to_be_bytes());
        header
    }

    #[test]
    fn test_header_over_limit() {
        let header = header_with_len(u32::MAX);
        assert!(matches!(
            parse_transport_header(&header),
            Err(DataError::FrameTooLarge { .. })
        ));
    }

    #[test]
    fn test_header_at_limit() {
        let header = header_with_len(MAX_FRAME_LEN as u32);
        assert_eq!(
            parse_transport_header(&header).expect("at limit").1,
            MAX_FRAME_LEN
        );
    }

    #[test]
    fn test_zero_length_ok() {
        let header = header_with_len(0);
        assert_eq!(parse_transport_header(&header).expect("zero").1, 0);
    }

    #[test]
    fn test_explicit_small_limit() {
        let header = header_with_len(MAX_AUTH_FRAME_LEN as u32 + 1);
        assert!(parse_transport_header_with_limit(&header, MAX_AUTH_FRAME_LEN).is_err());
    }

    #[test]
    fn test_limit_env_parse() {
        assert_eq!(parse_frame_limit(None), MAX_FRAME_LEN);
        assert_eq!(parse_frame_limit(Some(" 1024 ")), 1024);
        assert_eq!(parse_frame_limit(Some("0")), MAX_FRAME_LEN);
        assert_eq!(parse_frame_limit(Some("lots")), MAX_FRAME_LEN);
        assert_eq!(parse_frame_limit(Some("99999999999")), u32::MAX as usize);
    }

    #[test]
    fn test_encode_roundtrip() {
        let frame = encode_transport_frame(TransportFrameKind::Auth, b"tok");
        let header: [u8; TRANSPORT_HEADER_LEN] =
            frame[..TRANSPORT_HEADER_LEN].try_into().expect("header");
        assert_eq!(
            parse_transport_header(&header).expect("parse"),
            (TransportFrameKind::Auth, 3)
        );
        assert_eq!(&frame[TRANSPORT_HEADER_LEN..], b"tok");
    }

    #[test]
    fn test_encode_over_limit() {
        let err = try_encode_transport_frame(
            TransportFrameKind::TaskEnvelope,
            &vec![0_u8; MAX_FRAME_LEN + 1],
        )
        .expect_err("over the cap");
        assert!(matches!(err, DataError::FrameTooLarge { .. }));
    }

    #[test]
    fn test_error_frame_truncates() {
        let long = "é".repeat(MAX_ERROR_FRAME_LEN);
        let frame = encode_error_frame(&long);
        let header: [u8; TRANSPORT_HEADER_LEN] =
            frame[..TRANSPORT_HEADER_LEN].try_into().expect("header");
        let (kind, len) = parse_transport_header(&header).expect("parse");
        assert_eq!(kind, TransportFrameKind::Error);
        assert!(len <= MAX_ERROR_FRAME_LEN);
        assert!(std::str::from_utf8(&frame[TRANSPORT_HEADER_LEN..]).is_ok());
    }

    #[tokio::test]
    async fn test_read_truncated() {
        let frame = encode_transport_frame(TransportFrameKind::Auth, b"token");
        let mut reader: &[u8] = &frame[..frame.len() - 1];
        assert!(matches!(
            read_transport_frame(&mut reader, MAX_FRAME_LEN).await,
            Err(FrameReadError::Io(_))
        ));
    }

    #[tokio::test]
    async fn test_read_oversized() {
        let header = header_with_len(u32::MAX);
        let mut reader: &[u8] = &header;
        assert!(matches!(
            read_transport_frame(&mut reader, MAX_FRAME_LEN).await,
            Err(FrameReadError::Malformed(DataError::FrameTooLarge { .. }))
        ));
    }

    #[tokio::test]
    async fn test_read_empty_payload() {
        let frame = encode_transport_frame(TransportFrameKind::WorkerCapabilities, &[]);
        let mut reader: &[u8] = &frame;
        let (kind, payload) = read_transport_frame(&mut reader, MAX_FRAME_LEN)
            .await
            .expect("read");
        assert_eq!(kind, TransportFrameKind::WorkerCapabilities);
        assert!(payload.is_empty());
    }
}
