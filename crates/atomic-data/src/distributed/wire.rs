use std::cell::Cell;
use std::marker::PhantomData;

use rkyv::{
    Archive, Deserialize as RkyvDeserialize, Place, Serialize as RkyvSerialize,
    munge::munge,
    primitive::{ArchivedU16, ArchivedU64},
    rancor::{Error, Fallible, Source},
    tuple::ArchivedTuple2,
    util::AlignedVec,
    with::{ArchiveWith, DeserializeWith, SerializeWith},
};

use super::{RkyvWireSerializer, RkyvWireStrategy, RkyvWireValidator, WIRE_SCHEMA_VERSION};
use crate::error::{DataError, DataResult};

/// Encodes a value into the distributed wire format.
pub trait WireEncode {
    fn encode_wire(&self) -> DataResult<Vec<u8>>;
}

/// Decodes a value from the distributed wire format.
pub trait WireDecode: Sized {
    fn decode_wire(bytes: &[u8]) -> DataResult<Self>;
}

impl<T> WireEncode for T
where
    T: for<'a> RkyvSerialize<RkyvWireSerializer<'a>>,
{
    fn encode_wire(&self) -> DataResult<Vec<u8>> {
        Ok(rkyv::to_bytes::<Error>(self)?.to_vec())
    }
}

impl<T> WireDecode for T
where
    T: Archive,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<RkyvWireValidator<'a>>
        + RkyvDeserialize<T, RkyvWireStrategy>,
{
    fn decode_wire(bytes: &[u8]) -> DataResult<Self> {
        REJECTED_VERSION.set(None);
        let decoded = if is_wire_aligned(bytes) {
            rkyv::from_bytes::<T, Error>(bytes)
        } else {
            // A slice cut out of a larger buffer (a frame payload at offset 10, a network
            // read at an arbitrary offset) is rarely aligned for the archived root; rkyv
            // rejects it rather than reading unaligned. Copy it into an aligned buffer.
            let mut aligned = AlignedVec::<WIRE_ALIGNMENT>::with_capacity(bytes.len());
            aligned.extend_from_slice(bytes);
            rkyv::from_bytes::<T, Error>(&aligned)
        };
        decoded.map_err(|err| match REJECTED_VERSION.take() {
            Some((found, supported)) => DataError::UnsupportedWireVersion { found, supported },
            None => DataError::WireError(err),
        })
    }
}

/// Alignment guaranteed to satisfy every archived root type on the wire.
const WIRE_ALIGNMENT: usize = 16;

fn is_wire_aligned(bytes: &[u8]) -> bool {
    bytes.as_ptr().align_offset(WIRE_ALIGNMENT) == 0
}

/// Bound bundle exposing the raw rkyv supertraits needed for encode + decode.
///
/// Unlike [`WireEncode`]/[`WireDecode`] (blanket-impl'd, so their underlying
/// rkyv bounds are invisible to the compiler), `WireSerde`'s supertraits are
/// the raw `Archive + Serialize + …` bounds. This lets the compiler derive
/// composed-type bounds automatically: `K: WireSerde` + `V: WireSerde`
/// ⇒ `Vec<(K, V)>: WireEncode + WireDecode`.
///
/// Use `WireSerde` wherever a generic type participates in composed-type
/// serialization (shuffle buckets, partitioner bounds, disk cache). Use the
/// simpler `WireEncode`/`WireDecode` when the type is encoded/decoded on its
/// own (envelope structs, checkpoint payloads) and composition is unnecessary.
pub trait WireSerde:
    Archive<
        Archived: for<'a> rkyv::bytecheck::CheckBytes<RkyvWireValidator<'a>>
                      + RkyvDeserialize<Self, RkyvWireStrategy>,
    > + for<'a> RkyvSerialize<RkyvWireSerializer<'a>>
    + Sized
{
}

impl<T> WireSerde for T
where
    T: Archive + for<'a> RkyvSerialize<RkyvWireSerializer<'a>>,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<RkyvWireValidator<'a>>
        + RkyvDeserialize<T, RkyvWireStrategy>,
{
}

/// The schema `version` field of an envelope, checked while the envelope is decoded.
///
/// Apply it with `#[rkyv(with = WireVersion)]` on a `u16` field. Decoding an envelope whose
/// version differs from [`WIRE_SCHEMA_VERSION`] fails with
/// [`DataError::UnsupportedWireVersion`], on every decode path, instead of reading a layout
/// this build does not know.
#[derive(Debug)]
pub struct WireVersion;

thread_local! {
    /// `(found, supported)` of the version [`WireVersion`] rejected during the decode in
    /// progress on this thread. rkyv's error type drops detail in release builds, so the
    /// typed error travels beside it; `decode_wire` clears and reads it around one decode.
    static REJECTED_VERSION: Cell<Option<(u16, u16)>> = const { Cell::new(None) };
}

#[derive(Debug, thiserror::Error)]
#[error("unsupported wire schema version {found}; this build speaks version {supported}")]
struct WireVersionMismatch {
    found: u16,
    supported: u16,
}

impl ArchiveWith<u16> for WireVersion {
    type Archived = ArchivedU16;
    type Resolver = ();

    fn resolve_with(field: &u16, _: (), out: Place<Self::Archived>) {
        out.write(ArchivedU16::from_native(*field));
    }
}

impl<S: Fallible + ?Sized> SerializeWith<u16, S> for WireVersion {
    fn serialize_with(_: &u16, _: &mut S) -> Result<(), S::Error> {
        Ok(())
    }
}

impl<D> DeserializeWith<ArchivedU16, u16, D> for WireVersion
where
    D: Fallible + ?Sized,
    D::Error: Source,
{
    fn deserialize_with(field: &ArchivedU16, _: &mut D) -> Result<u16, D::Error> {
        let found = field.to_native();
        if found == WIRE_SCHEMA_VERSION {
            Ok(found)
        } else {
            REJECTED_VERSION.set(Some((found, WIRE_SCHEMA_VERSION)));
            Err(D::Error::new(WireVersionMismatch {
                found,
                supported: WIRE_SCHEMA_VERSION,
            }))
        }
    }
}

/// A `usize` archived as a fixed 64-bit integer.
///
/// rkyv's own `usize` archives as 32 bits and truncates larger values without an error, and
/// that width depends on a crate feature rather than on the wire contract. Ids on the wire
/// (run, stage, task, partition, shuffle, rdd) go through this wrapper so the layout is the
/// same on every platform and a value above `u32::MAX` survives the round trip.
///
/// Apply it with `#[rkyv(with = WireUsize)]`; wrap it for containers, for example
/// `Map<WireUsize>` for `Vec<usize>` or `Option<usize>`, and `Map<Pair<WireUsize, Identity>>`
/// for `Vec<(usize, Vec<u8>)>`.
#[derive(Debug)]
pub struct WireUsize;

/// A wire id that does not fit this platform's `usize` (only possible on a 32-bit target).
#[derive(Debug, thiserror::Error)]
#[error("wire id {0} does not fit in usize on this platform")]
struct WireIdOverflow(u64);

impl ArchiveWith<usize> for WireUsize {
    type Archived = ArchivedU64;
    type Resolver = ();

    fn resolve_with(field: &usize, _: (), out: Place<Self::Archived>) {
        out.write(ArchivedU64::from_native(*field as u64));
    }
}

impl<S: Fallible + ?Sized> SerializeWith<usize, S> for WireUsize {
    fn serialize_with(_: &usize, _: &mut S) -> Result<(), S::Error> {
        Ok(())
    }
}

impl<D> DeserializeWith<ArchivedU64, usize, D> for WireUsize
where
    D: Fallible + ?Sized,
    D::Error: Source,
{
    fn deserialize_with(field: &ArchivedU64, _: &mut D) -> Result<usize, D::Error> {
        let value = field.to_native();
        usize::try_from(value).map_err(|_| D::Error::new(WireIdOverflow(value)))
    }
}

/// Applies one `with` wrapper to each element of a 2-tuple.
#[derive(Debug)]
pub struct Pair<A, B>(PhantomData<(A, B)>);

impl<A, B, WA, WB> ArchiveWith<(A, B)> for Pair<WA, WB>
where
    WA: ArchiveWith<A>,
    WB: ArchiveWith<B>,
{
    type Archived = ArchivedTuple2<WA::Archived, WB::Archived>;
    type Resolver = (WA::Resolver, WB::Resolver);

    fn resolve_with(field: &(A, B), resolver: Self::Resolver, out: Place<Self::Archived>) {
        munge!(let ArchivedTuple2(out_a, out_b) = out);
        WA::resolve_with(&field.0, resolver.0, out_a);
        WB::resolve_with(&field.1, resolver.1, out_b);
    }
}

impl<A, B, WA, WB, S> SerializeWith<(A, B), S> for Pair<WA, WB>
where
    S: Fallible + ?Sized,
    WA: ArchiveWith<A> + SerializeWith<A, S>,
    WB: ArchiveWith<B> + SerializeWith<B, S>,
{
    fn serialize_with(field: &(A, B), serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        Ok((
            WA::serialize_with(&field.0, serializer)?,
            WB::serialize_with(&field.1, serializer)?,
        ))
    }
}

impl<A, B, WA, WB, D> DeserializeWith<ArchivedTuple2<WA::Archived, WB::Archived>, (A, B), D>
    for Pair<WA, WB>
where
    D: Fallible + ?Sized,
    WA: ArchiveWith<A> + DeserializeWith<WA::Archived, A, D>,
    WB: ArchiveWith<B> + DeserializeWith<WB::Archived, B, D>,
{
    fn deserialize_with(
        field: &ArchivedTuple2<WA::Archived, WB::Archived>,
        deserializer: &mut D,
    ) -> Result<(A, B), D::Error> {
        Ok((
            WA::deserialize_with(&field.0, deserializer)?,
            WB::deserialize_with(&field.1, deserializer)?,
        ))
    }
}
