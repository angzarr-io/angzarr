//! Ruling 417: a name nobody knows, taken for main, would let a trial act as
//! the real thing.

use super::*;

/// Every name is unknown, the empty one too; main, the unset one, is not a
/// name.
#[test]
fn every_named_edition_is_unknown_and_main_names_none() {
    let naming = |edition: Option<&str>| Cover {
        aggregate: "order".to_string(),
        edition: edition.map(str::to_string),
        ..Cover::default()
    };
    for name in ["what-if", ""] {
        assert_eq!(unknown_edition(&naming(Some(name))), Some(name));
    }
    assert_eq!(unknown_edition(&naming(None)), None);
}
