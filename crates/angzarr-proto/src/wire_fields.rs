//! The protobuf wire, read by hand one field at a time, for the build
//! scripts' descriptor reader (`build_descriptor.rs`, which includes this file
//! by `#[path]`, so a build script compiles no dependency for it) and for a fact's
//! id ([`crate::ids::marked_fact_id`]), read of a type that no code here knows.

/// The wire type of a varint.
pub const VARINT: u8 = 0;
/// The wire type of a fixed-width value of eight bytes.
pub const FIXED64: u8 = 1;
/// The wire type of a string, bytes, a message or a packed repeated field.
pub const LENGTH_DELIMITED: u8 = 2;
/// The wire type that a group's fields follow, up to its [`END_GROUP`].
const START_GROUP: u8 = 3;
/// The wire type that ends a group.
const END_GROUP: u8 = 4;
/// The wire type of a fixed-width value of four bytes.
pub const FIXED32: u8 = 5;

/// A field off the wire: its number, its wire type, its value's bytes if it
/// is length-delimited, fixed-width or a group (the fields it holds), and its
/// value if it is a varint (else 0).
pub type Field<'a> = (u64, u8, Option<&'a [u8]>, u64);

/// The field at the front of `buf`, `buf` moved past it. `None` when `buf`
/// starts with no field: one cut short, a varint past ten bytes, a group
/// without its own end, an end without its group, or a wire type that there is
/// none of (6 and 7).
pub fn field<'a>(buf: &mut &'a [u8]) -> Option<Field<'a>> {
    let (number, wire) = key(buf)?;
    let (body, varint) = match wire {
        START_GROUP => (Some(group(buf, number)?), 0),
        wire => value(buf, wire)?,
    };
    Some((number, wire, body, varint))
}

/// The number and the wire type at the front of `buf`, `buf` moved past them.
fn key(buf: &mut &[u8]) -> Option<(u64, u8)> {
    let key = varint(buf)?;
    Some((key >> 3, (key & 7) as u8))
}

/// The value of a field of `wire`, no group's, at the front of `buf`, `buf`
/// moved past it: its bytes, or the varint it is.
fn value<'a>(buf: &mut &'a [u8], wire: u8) -> Option<(Option<&'a [u8]>, u64)> {
    let width = match wire {
        VARINT => return Some((None, varint(buf)?)),
        FIXED64 => 8,
        LENGTH_DELIMITED => usize::try_from(varint(buf)?).ok()?,
        FIXED32 => 4,
        _ => return None,
    };
    let value = buf.get(..width)?;
    *buf = &buf[width..];
    Some((Some(value), 0))
}

/// The fields of the group `number`, which `buf` is at the first of, `buf` moved
/// past its end. The groups open in it are a list, not calls: a sender may nest
/// as many as it likes.
fn group<'a>(buf: &mut &'a [u8], number: u64) -> Option<&'a [u8]> {
    let whole = *buf;
    let mut open = vec![number];
    loop {
        let held = whole.len() - buf.len();
        let (number, wire) = key(buf)?;
        match wire {
            START_GROUP => open.push(number),
            END_GROUP => {
                if open.pop() != Some(number) {
                    return None;
                }
                if open.is_empty() {
                    return Some(&whole[..held]);
                }
            }
            wire => {
                value(buf, wire)?;
            }
        }
    }
}

/// The varint at the front of `buf`, `buf` moved past it; `None` if it is
/// cut short or runs past ten bytes. Ten groups of seven bits cover 64: a
/// tenth byte's excess bits are shifted out.
fn varint(buf: &mut &[u8]) -> Option<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = buf.split_first()?;
        *buf = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

#[cfg(test)]
#[path = "wire_fields.test.rs"]
mod tests;
