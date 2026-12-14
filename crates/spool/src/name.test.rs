//! The Maildir's names: written, read back, and told from other files.

use super::*;

/// WHY: a consumer orders and blocks by the name alone, never opening a
/// file: what a name is written with, it reads back.
#[test]
fn a_name_reads_back_what_it_was_written_with() {
    let name = Name {
        sequence: 42,
        group: group_of(Some("projects/a b")).expect("short"),
        attempt: 3,
        not_before: 1_765_584_000_123_456_789,
    };
    assert_eq!(
        name.waiting(),
        "00000000000000000042.projects%2Fa%20b.3.1765584000123456789"
    );
    assert_eq!(Name::parse_waiting(&name.waiting()), Some(name.clone()));
    assert_eq!(name.ordering_key().as_deref(), Some("projects/a b"));
    let consumer = "0123456789abcdef0123456789abcdef";
    assert_eq!(
        Name::parse_claimed(&name.claimed(consumer)),
        Some((name, consumer.to_string()))
    );
}

/// WHY: the sequence is zero-padded to a u64's digits, so names sort as
/// the entries were put.
#[test]
fn names_sort_as_their_sequences() {
    let names: Vec<String> = [9, 10, 100, u64::MAX]
        .into_iter()
        .map(|sequence| Name::new(sequence, "").waiting())
        .collect();
    let mut sorted = names.clone();
    sorted.sort();
    assert_eq!(names, sorted);
    assert_eq!(Name::new(1, "").waiting(), "00000000000000000001..0.0");
}

/// WHY: entries with no ordering key are one sequence: an empty field,
/// read back as none.
#[test]
fn no_ordering_key_is_the_empty_field() {
    assert_eq!(group_of(None), Ok(String::new()));
    assert_eq!(Name::new(1, "").ordering_key(), None);
}

/// WHY: only `[A-Za-z0-9_-]` stand for themselves, so no ordering key can
/// write a `.` (the fields' separator) or a `/` into a name.
#[test]
fn every_byte_but_the_plain_ones_is_escaped() {
    assert_eq!(group_of(Some("aZ09-_")), Ok("aZ09-_".to_string()));
    assert_eq!(group_of(Some("a.b/c%")), Ok("a%2Eb%2Fc%25".to_string()));
    assert_eq!(group_of(Some("\u{e9}")), Ok("%C3%A9".to_string()));
}

/// WHY: an empty ordering key would read back as none, and a long one
/// would not fit a name: both refused, by length escaped.
#[test]
fn an_empty_or_too_long_ordering_key_is_refused() {
    assert_eq!(group_of(Some("")), Err(QueueError::OrderingKeyEmpty));
    let fits = "/".repeat(ORDERING_KEY_MAX / 3);
    assert_eq!(group_of(Some(&fits)).map(|g| g.len()), Ok(ORDERING_KEY_MAX));
    assert_eq!(
        group_of(Some(&format!("{fits}a"))),
        Err(QueueError::OrderingKeyTooLong {
            length: ORDERING_KEY_MAX as u64 + 1,
            most: ORDERING_KEY_MAX as u64
        })
    );
}

/// WHY: a file in the queue's directories that is not named exactly as
/// this module writes names (another program's, a hand-made one) is no
/// entry's: told, never guessed at.
#[test]
fn a_name_that_is_no_entrys_is_told() {
    let consumer = "0123456789abcdef0123456789abcdef";
    for raw in [
        "notes.txt",
        "",
        "00000000000000000001.a.0",
        "00000000000000000001.a.0.0.x",
        "1.a.0.0",
        "00000000000000000001.a.00.0",
        "00000000000000000001.a.0.01",
        "00000000000000000001.a.-1.0",
        "00000000000000000001.a.4294967296.0",
        "00000000000000000001.a%2f.0.0",
        "00000000000000000001.a%2.0.0",
        "00000000000000000001.%FF.0.0",
        "00000000000000000001.a b.0.0",
        "99999999999999999999.a.0.0",
    ] {
        assert_eq!(Name::parse_waiting(raw), None, "{raw:?}");
    }
    let waiting = Name::new(1, "a").waiting();
    for raw in [
        waiting.clone(),
        format!("{waiting}.0123456789ABCDEF0123456789ABCDEF"),
        format!("{waiting}.0123456789abcdef"),
        format!("{waiting}.{consumer}0"),
        format!("x.{consumer}"),
    ] {
        assert_eq!(Name::parse_claimed(&raw), None, "{raw:?}");
    }
}
