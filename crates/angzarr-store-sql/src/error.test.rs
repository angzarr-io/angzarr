//! What is wrong with a stored value: a code and args, never English, and each with a
//! message in the en-US catalog.

use angzarr_ports::coded_diagnostic::{code, Diagnostic};
use angzarr_ports::{Arg, StoreError};
use coded_diagnostic::catalog;

use super::{bad_column, errors, RowError};

/// Why (decision 14.37): text is rendered only where it is shown, from the catalog.
/// The decoder's own is carried verbatim, quoted where it would not parse back.
#[test]
fn an_error_displays_its_code_and_args_never_english() {
    let shown = |detail: &str| {
        let detail = detail.to_string();
        RowError::Undecodable { detail }.to_string()
    };
    let code = code!("undecodable");
    for (detail, told) in [
        ("bad \"utf8\" at C:\\db", "\"bad \\\"utf8\\\" at C:\\\\db\""),
        ("", "\"\""),
        ("k=v", "\"k=v\""),
        ("plain", "plain"),
    ] {
        assert_eq!(shown(detail), format!("{code} ext_err_txt={told}"));
    }
}

/// Why: an operator's catalog tells errors apart by their codes, and a dashboard
/// counts by them, the same over every SQL store.
#[test]
fn every_error_has_this_crates_code_once() {
    let codes: Vec<&str> = errors().iter().map(RowError::code).collect();
    assert_eq!(
        codes,
        [
            code!("undecodable"),
            code!("bad-root"),
            code!("bad-identity"),
            code!("bad-column"),
        ]
    );
}

/// An error added without a message, or with an arg that the message does not name,
/// fails here.
#[test]
fn the_catalog_has_a_message_for_every_error_with_its_args() {
    let samples: Vec<Box<dyn Diagnostic>> = errors()
        .into_iter()
        .map(|error| Box::new(error) as Box<dyn Diagnostic>)
        .collect();
    let (krate, ftl) = crate::EN_US;
    assert_eq!(catalog::check(krate, ftl, &samples), Vec::new());
}

/// Why: damage is for an operator to repair, who is told what is wrong and where: a
/// root's length, the identity's, the column of a value.
#[test]
fn damage_names_what_is_wrong() {
    for damaged in [
        RowError::BadRoot { length: 3 },
        RowError::BadIdentity { length: 3 },
    ] {
        let StoreError::Damaged { cause } = damaged.damage() else {
            panic!("damage");
        };
        assert_eq!(cause.code, damaged.code());
        assert_eq!(cause.args, [("length", Arg::Uint(3))]);
    }
    let cause = bad_column("event");
    assert_eq!(cause.args, [("column", Arg::Str("event".to_string()))]);
}
