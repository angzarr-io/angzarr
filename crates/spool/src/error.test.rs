//! The crate's catalog against its errors.

use std::collections::BTreeSet;

use super::*;

/// WHY: a host renders a queue's errors from the catalogs it is given by
/// locale; this crate offers en-US alone, under its name.
#[test]
fn its_locales_are_the_en_us_catalog_alone() {
    let (name, table) = LOCALES;
    assert_eq!(name, EN_US.0);
    assert_eq!(table, &[("en-US", EN_US.1)]);
}

/// WHY: an error is a code and its args, rendered from the catalog: a code
/// without a message, a message using an arg the error lacks, or one
/// without an error is a broken rendering. The samples are one of every
/// variant, each once.
#[test]
fn the_catalog_has_a_message_for_every_code_with_exactly_its_args() {
    let (name, text) = EN_US;
    assert_eq!(name, env!("CARGO_PKG_NAME"));
    let samples = diagnostic_samples();
    let codes: BTreeSet<&str> = samples.iter().map(|d| d.code()).collect();
    assert_eq!(codes.len(), samples.len(), "one sample per variant");
    assert_eq!(coded_diagnostic::catalog::check(name, text, &samples), []);
}

/// WHY: an entry set aside is reported by where it is now, so an operator
/// can find it (a Maildir's `bad/`); every kind of unreadable file names
/// it.
#[test]
fn every_unreadable_file_names_where_it_is() {
    let file = "/s/bad/x".to_string();
    let all = [
        Unreadable::Name { file: file.clone() },
        Unreadable::NotOneLine { file: file.clone() },
        Unreadable::Corrupt {
            file: file.clone(),
            ext_err_txt: "eof".to_string(),
        },
        Unreadable::Version {
            file: file.clone(),
            cause: MigrateError::RootNotAMapping,
        },
        Unreadable::UnknownType {
            file: file.clone(),
            type_url: "t".to_string(),
        },
        Unreadable::Undecodable {
            file: file.clone(),
            ext_err_txt: "e".to_string(),
        },
    ];
    for unreadable in all {
        assert_eq!(unreadable.file(), file);
        assert!(unreadable.to_string().contains("/s/bad/x"), "{unreadable}");
    }
}
