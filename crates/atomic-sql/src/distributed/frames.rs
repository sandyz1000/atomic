//! Framing of the Arrow IPC blobs a stage task stores under one `(shuffle, task, bucket)` key.
//!
//! A stage writer may emit several blobs for one bucket (it flushes when its buffer fills), but
//! the shuffle store holds one value per key. A value is the blobs back to back, each preceded
//! by its length as eight little-endian bytes. An empty value is an empty bucket.

use thiserror::Error;

const LEN_BYTES: usize = 8;

/// A bucket value that does not parse as frames.
#[derive(Debug, Error)]
#[error("corrupt bucket: {0}")]
pub struct FrameError(String);

/// Concatenate `blobs` into one bucket value.
pub fn pack_frames<'a>(blobs: impl IntoIterator<Item = &'a [u8]>) -> Vec<u8> {
    let mut out = Vec::new();
    for blob in blobs {
        out.extend_from_slice(&(blob.len() as u64).to_le_bytes());
        out.extend_from_slice(blob);
    }
    out
}

/// Split a bucket value back into its blobs.
pub fn unpack_frames(mut bytes: &[u8]) -> Result<Vec<&[u8]>, FrameError> {
    let mut blobs = Vec::new();
    while !bytes.is_empty() {
        let (len, rest) = bytes
            .split_first_chunk::<LEN_BYTES>()
            .ok_or_else(|| FrameError("truncated length".to_string()))?;
        let len = usize::try_from(u64::from_le_bytes(*len))
            .map_err(|_| FrameError("length exceeds usize".to_string()))?;
        if len > rest.len() {
            return Err(FrameError(format!(
                "frame of {len} bytes but {} remain",
                rest.len()
            )));
        }
        let (blob, rest) = rest.split_at(len);
        blobs.push(blob);
        bytes = rest;
    }
    Ok(blobs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let packed = pack_frames([&b"ab"[..], &b""[..], &b"cde"[..]]);
        assert_eq!(
            unpack_frames(&packed).unwrap(),
            vec![&b"ab"[..], &b""[..], &b"cde"[..]]
        );
    }

    #[test]
    fn empty_bucket() {
        assert!(unpack_frames(&[]).unwrap().is_empty());
        assert!(pack_frames(std::iter::empty()).is_empty());
    }

    #[test]
    fn truncated_rejected() {
        let packed = pack_frames([&b"abcd"[..]]);
        assert!(unpack_frames(&packed[..packed.len() - 1]).is_err());
        assert!(unpack_frames(&packed[..3]).is_err());
    }

    #[test]
    fn oversized_rejected() {
        let mut packed = u64::MAX.to_le_bytes().to_vec();
        packed.extend_from_slice(b"x");
        assert!(unpack_frames(&packed).is_err());
    }
}
