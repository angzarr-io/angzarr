//! The one hand reader of the protobuf wire. Why: the build scripts'
//! descriptor reader splits bytes with it, so a field misread here is a
//! message misread there.

use super::*;

/// Each field of `bytes`, in order, or `None` where one is no field.
fn all(mut bytes: &[u8]) -> Vec<Option<Field<'_>>> {
    let mut read = Vec::new();
    while !bytes.is_empty() {
        let next = field(&mut bytes);
        read.push(next);
        if next.is_none() {
            break;
        }
    }
    read
}

/// A varint's value, a length-delimited body, and a fixed-width value's
/// bytes, each with its number and wire type; a multi-byte tag, length or
/// varint read whole, and the bytes after each field left for the next.
#[test]
fn each_wire_type_is_read_whole() {
    let mut bytes = vec![0x08, 0x96, 0x01]; // field 1, varint 150
    bytes.extend([0x82, 0x01, 0x03, 1, 2, 3]); // field 16, three bytes
    bytes.extend([0x19, 1, 2, 3, 4, 5, 6, 7, 8]); // field 3, fixed64
    bytes.extend([0x25, 9, 8, 7, 6]); // field 4, fixed32
    bytes.push(0x28); // field 5, varint u64::MAX: ten bytes
    bytes.extend([0xff; 9]);
    bytes.push(0x01);
    assert_eq!(
        all(&bytes),
        [
            Some((1, 0, None, 150)),
            Some((16, 2, Some(&[1u8, 2, 3][..]), 0)),
            Some((3, 1, Some(&[1u8, 2, 3, 4, 5, 6, 7, 8][..]), 0)),
            Some((4, 5, Some(&[9u8, 8, 7, 6][..]), 0)),
            Some((5, 0, None, u64::MAX)),
        ]
    );
}

/// A group's fields are its value, up to the end that is its own, and what is
/// after it is left for the next. One that ends as another, or never, is no
/// field; one of many groups, each in the other, is read without a stack that a
/// sender could exhaust.
#[test]
fn a_group_is_read_to_its_own_end() {
    // Field 9, holding field 10, a group of its own, then field 1.
    let nested = [0x4b, 0x53, 0x08, 1, 0x54, 0x0d, 1, 2, 3, 4, 0x4c, 0x08, 7];
    assert_eq!(
        all(&nested),
        [Some((9, 3, Some(&nested[1..10]), 0)), Some((1, 0, None, 7))]
    );
    let cases: [&[u8]; 4] = [
        &[0x4b, 0x54],
        &[0x4b, 0x08, 1],
        &[0x4b, 0x53, 0x4c, 0x54],
        &[0x4b, 0x0a, 2, 1],
    ];
    for bytes in cases {
        assert_eq!(field(&mut &bytes[..]), None, "{bytes:?}");
    }
    let deep = 1_000_000;
    let deep = [vec![0x4b; deep], vec![0x4c; deep]].concat();
    assert_eq!(all(&deep).len(), 1);
}

/// Bytes that start with no field: a varint cut short (tag or value), one
/// past ten bytes, a value shorter than its length or width, and the wire
/// types with no length to skip by.
#[test]
fn bytes_that_start_with_no_field_are_none() {
    let mut long = vec![0x08];
    long.extend([0xff; 10]);
    long.push(0x01);
    let cases: [&[u8]; 6] = [
        &[0x80],
        &[0x08, 0x80],
        &long,
        &[0x0a, 0x02, 1],
        &[0x09, 1, 2, 3],
        &[0x0d, 1, 2],
    ];
    for bytes in cases {
        assert_eq!(field(&mut &bytes[..]), None, "{bytes:?}");
    }
    for kind in [3u8, 4, 6, 7] {
        assert_eq!(field(&mut &[0x08 | kind, 0][..]), None, "wire type {kind}");
    }
}
