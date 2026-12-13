//! The protobuf wire, read by hand one field at a time: the one reader
//! under the stored-row detector (`wire::top_level`) and the build scripts'
//! descriptor reader (`build_descriptor.rs`, which includes this file by
//! `#[path]`, so a build script compiles no dependency for it). Each caller
//! says what of it it refuses: the detector a field numbered 0, the
//! descriptor reader a fixed-width field.

/// A field off the wire: its number, its wire type, its value's bytes if it
/// is length-delimited or fixed-width, and its value if it is a varint
/// (else 0).
pub type Field<'a> = (u64, u8, Option<&'a [u8]>, u64);

/// The field at the front of `buf`, `buf` moved past it. `None` when `buf`
/// starts with no field: one cut short, a varint past ten bytes, or a wire
/// type with no length to skip by (3 and 4, a group's; 6 and 7, none).
pub fn field<'a>(buf: &mut &'a [u8]) -> Option<Field<'a>> {
    let key = varint(buf)?;
    let (number, wire) = (key >> 3, (key & 7) as u8);
    let width = match wire {
        0 => return Some((number, wire, None, varint(buf)?)),
        1 => 8,
        2 => usize::try_from(varint(buf)?).ok()?,
        5 => 4,
        _ => return None,
    };
    let value = buf.get(..width)?;
    *buf = &buf[width..];
    Some((number, wire, Some(value), 0))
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
