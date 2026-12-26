//! Reading a compiled `FileDescriptorSet` off its wire bytes, for what
//! prost does not generate: the custom options (`extend`) whose values a
//! build script reads (`build_reasons.rs`'s `(io.angzarr.v1.reason)` args,
//! angzarr-proto-transport-embedded's `(child_protocol)` constants). Shared
//! by the proto crates' build scripts (`#[path]`), which compile no
//! dependency for it.

#[path = "src/wire_fields.rs"]
mod wire_fields;

/// Each wire field: its number, its bytes if length-delimited, and its
/// value if a varint, split by the library's own reader
/// (`src/wire_fields.rs`). A compiled descriptor holds no fixed-width field
/// (an uninterpreted option's double never survives compilation) and no group, so
/// one is refused rather than skipped unread, and bytes that are no field fail the
/// build.
pub fn fields(mut buf: &[u8]) -> Vec<(u64, Option<&[u8]>, u64)> {
    let mut out = Vec::new();
    while !buf.is_empty() {
        let Some((number, wire, body, value)) = wire_fields::field(&mut buf) else {
            panic!(
                "a malformed field in the descriptor set: cut short, past 64 bits or of no wire type"
            );
        };
        match wire {
            0 | 2 => out.push((number, body, value)),
            wire => panic!("descriptor wire type {wire}: not a varint or length-delimited field"),
        }
    }
    out
}

/// The length-delimited fields of `buf` numbered `number`.
pub fn messages(buf: &[u8], number: u64) -> impl Iterator<Item = &[u8]> {
    fields(buf)
        .into_iter()
        .filter(move |(n, _, _)| *n == number)
        .filter_map(|(_, body, _)| body)
}

pub fn text(buf: &[u8], number: u64) -> String {
    messages(buf, number)
        .last()
        .map(|b| String::from_utf8(b.to_vec()).expect("a UTF-8 name"))
        .unwrap_or_default()
}

/// The varint fields of `buf` numbered `number`.
pub fn varints(buf: &[u8], number: u64) -> impl Iterator<Item = u64> + '_ {
    fields(buf)
        .into_iter()
        .filter(move |(n, body, _)| *n == number && body.is_none())
        .map(|(_, _, v)| v)
}

/// The `FileDescriptorProto` of `path` (field 1 of the set, name 1).
pub fn file<'a>(set: &'a [u8], path: &str) -> &'a [u8] {
    messages(set, 1)
        .find(|file| text(file, 1) == path)
        .unwrap_or_else(|| panic!("{path} is not in the descriptor set"))
}

#[cfg(test)]
#[path = "build_descriptor.test.rs"]
mod tests;
