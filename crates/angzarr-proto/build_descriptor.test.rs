//! The build scripts' descriptor reader. Why: what a build script
//! generates from protoc's descriptor set (reason args, the child
//! protocol's constants) is only as right as this reader's split of the
//! wire, and a set it cannot read must fail the build, never be read as
//! other fields.

use super::*;

/// Whether reading `bytes` panics.
fn refused(bytes: &[u8]) -> bool {
    std::panic::catch_unwind(|| fields(bytes)).is_err()
}

/// Each varint and length-delimited field, in order: its number, its body
/// or its value, a multi-byte tag, length or value read whole.
#[test]
fn each_field_is_read_whole_in_order() {
    // field 1, varint 150 (two bytes).
    let mut bytes = vec![0x08, 0x96, 0x01];
    // field 16, length-delimited: tag 130 (0x82 0x01), length 200 (0xc8 0x01).
    bytes.extend([0x82, 0x01, 0xc8, 0x01]);
    let body = [7u8; 200];
    bytes.extend(body);
    // field 2, varint u64::MAX: ten bytes.
    bytes.push(0x10);
    bytes.extend([0xff; 9]);
    bytes.push(0x01);
    assert_eq!(
        fields(&bytes),
        vec![
            (1, None, 150),
            (16, Some(&body[..]), 0),
            (2, None, u64::MAX)
        ]
    );
    assert!(fields(&[]).is_empty());
}

/// The helpers built on it pick their fields by number, the last text of
/// a number winning, as protobuf reads a repeated scalar.
#[test]
fn the_helpers_pick_fields_by_number() {
    let bytes = [
        0x0a, 0x01, b'a', // field 1: "a"
        0x10, 0x05, // field 2: 5
        0x0a, 0x01, b'b', // field 1: "b"
        0x10, 0x06, // field 2: 6
    ];
    assert_eq!(
        messages(&bytes, 1).collect::<Vec<_>>(),
        [&b"a"[..], &b"b"[..]]
    );
    assert_eq!(text(&bytes, 1), "b");
    assert_eq!(text(&bytes, 3), "");
    assert_eq!(varints(&bytes, 2).collect::<Vec<_>>(), [5, 6]);
    assert_eq!(varints(&bytes, 1).count(), 0);
}

/// A fixed-width field and a group, which no compiled descriptor holds, are refused by
/// their wire type, not skipped unread.
#[test]
fn a_fixed_width_field_is_refused_by_its_wire_type() {
    let message = |bytes: &[u8]| {
        let panic = std::panic::catch_unwind(|| fields(bytes)).unwrap_err();
        panic.downcast::<String>().map(|text| *text).unwrap()
    };
    let mut fixed64 = vec![0x09];
    fixed64.extend([0xff; 8]);
    assert_eq!(
        message(&fixed64),
        "descriptor wire type 1: not a varint or length-delimited field"
    );
    let mut fixed32 = vec![0x0d];
    fixed32.extend([0xff; 4]);
    assert_eq!(
        message(&fixed32),
        "descriptor wire type 5: not a varint or length-delimited field"
    );
    assert_eq!(
        message(&[0x0b, 0x0c]),
        "descriptor wire type 3: not a varint or length-delimited field",
        "a group"
    );
}

/// Bytes that are no message fail the build: a field cut short, a varint
/// past ten bytes, a group without an end.
#[test]
fn bytes_that_are_no_message_are_refused() {
    // a length-delimited body one byte short.
    assert!(refused(&[0x0a, 0x02, b'a']));
    // a varint cut short, as a value and as a tag.
    assert!(refused(&[0x08, 0x80]));
    assert!(refused(&[0x80]));
    // an eleventh continuation byte.
    let mut long = vec![0x08];
    long.extend([0xff; 10]);
    long.push(0x01);
    assert!(refused(&long));
    // wire types 3 and 4 (a group's), 6 and 7 (none).
    for kind in [3u8, 4, 6, 7] {
        assert!(refused(&[0x08 | kind, 0]), "wire type {kind}");
    }
}
