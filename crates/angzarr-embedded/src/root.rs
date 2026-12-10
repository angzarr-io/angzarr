//! The stream an input's `(root)` field names (angzarr-project decision
//! 14.150): read from the upcast payload by the field's number, as its
//! descriptor lists it, with no schema. The kernel is business-blind: it
//! walks the protobuf wire format to the field and derives the root, a
//! `string`'s natural key under the stream's aggregate
//! ([`compute_root`]) or an `io.angzarr.v1.UUID`'s value. An input
//! addressed to any other stream is malformed: INVALID_ARGUMENT
//! `ANGZARR_REASON_NOT_ITS_STREAM`, before business code.

use angzarr_proto::ids::compute_root;
use angzarr_proto::v1::{reason_args as args, AngzarrReason, Cover, RootField, RootKind, Uuid};
use prost::Message as _;

use super::error::{cover_text, Failure, KernelError};
use super::payload::type_name;
use super::route::{self, Rejected};
use super::Any;

/// `current`, the upcast payload of an input to `cover`, refused when its
/// type marks a root field (`root`) naming another stream than `cover`'s.
pub(crate) fn its_stream(
    cover: &Cover,
    current: &Any,
    root: &RootField,
) -> Result<(), Failure<Rejected>> {
    let value = last_field(&current.value, root.number);
    let (named, key) = match root.kind() {
        RootKind::Uuid => {
            let uuid = value.and_then(|bytes| Uuid::decode(bytes).ok());
            let key = uuid.as_ref().map(Uuid::to_string).unwrap_or_default();
            (uuid, key)
        }
        // A natural key; unspecified is read as one, the only other kind.
        _ => {
            let key = String::from_utf8_lossy(value.unwrap_or_default()).into_owned();
            (compute_root(&cover.aggregate, &key).ok(), key)
        }
    };
    if named.is_some() && named.as_ref() == cover.root.as_ref() {
        return Ok(());
    }
    Err(Failure::Kernel(KernelError::Router(route::spec_coded(
        AngzarrReason::NotItsStream,
        [
            (args::STREAM.to_string(), cover_text(cover)),
            (
                args::INPUT_TYPE.to_string(),
                type_name(&current.type_url).to_string(),
            ),
            (args::KEY.to_string(), key),
        ],
    ))))
}

/// The bytes of the last length-delimited occurrence of field `number` in
/// the encoded message `bytes` (the last of a singular field's
/// occurrences is its value); `None` when it is absent, or the bytes end
/// mid-field.
fn last_field(bytes: &[u8], number: u32) -> Option<&[u8]> {
    let mut rest = bytes;
    let mut found = None;
    while !rest.is_empty() {
        let key = varint(&mut rest)?;
        let length = match key & 0x7 {
            0 => {
                varint(&mut rest)?;
                0
            }
            1 => 8,
            2 => usize::try_from(varint(&mut rest)?).ok()?,
            5 => 4,
            // Groups are not proto3's: the payload is read no further.
            _ => return found,
        };
        let field = rest.get(..length)?;
        if key & 0x7 == 2 && key >> 3 == u64::from(number) {
            found = Some(field);
        }
        rest = &rest[length..];
    }
    found
}

/// The varint at the front of `bytes`, consumed.
fn varint(bytes: &mut &[u8]) -> Option<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = bytes.split_first()?;
        *bytes = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

#[cfg(test)]
#[path = "root.test.rs"]
mod tests;
