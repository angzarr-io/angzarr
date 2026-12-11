//! The wire walk that finds a root field: every wire type skipped by its
//! own length, so a field after a varint, a fixed64 or a fixed32 is still
//! found, and a truncated payload names no field rather than panicking or
//! reading past its end.

use super::last_field;

fn key(number: u32, wire: u8) -> u8 {
    u8::try_from(number << 3).unwrap() | wire
}

/// A field after one of each other wire type is found by its number.
#[test]
fn a_field_after_every_wire_type_is_found() {
    let mut bytes = vec![key(1, 0), 0x96, 0x01];
    bytes.extend([key(2, 1)].iter().chain(&[0; 8]));
    bytes.extend([key(3, 5)].iter().chain(&[0; 4]));
    bytes.extend([key(4, 2), 2, b'h', b'i']);
    assert_eq!(last_field(&bytes, 4), Some(&b"hi"[..]));
}

/// A singular field's value is its last occurrence, as protobuf merges it.
#[test]
fn the_last_occurrence_is_the_value() {
    let bytes = [key(1, 2), 1, b'a', key(1, 2), 1, b'b'];
    assert_eq!(last_field(&bytes, 1), Some(&b"b"[..]));
}

/// An absent field, or another field of the number with a varint's wire
/// type, is no value.
#[test]
fn an_absent_or_non_length_delimited_field_is_none() {
    let bytes = [key(1, 0), 7, key(2, 2), 1, b'x'];
    assert_eq!(last_field(&bytes, 1), None);
    assert_eq!(last_field(&bytes, 3), None);
}

/// A length running past the end, or a varint cut short, names nothing.
#[test]
fn a_truncated_payload_is_none() {
    assert_eq!(last_field(&[key(1, 2), 5, b'a'], 1), None);
    assert_eq!(last_field(&[key(1, 0), 0x80], 1), None);
}
