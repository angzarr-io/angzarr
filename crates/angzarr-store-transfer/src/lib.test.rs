//! The crate's catalog against its errors.

use std::collections::BTreeSet;

use angzarr_ports::angzarr_proto;

use super::*;

/// The crate offers its catalogs by locale under its name: en-US alone.
#[test]
fn its_locales_are_every_catalog_under_locales_en_us_alone() {
    let (name, table) = LOCALES;
    assert_eq!(name, EN_US.0);
    assert_eq!(table, &[("en-US", EN_US.1)]);
}

/// A message for every code, using exactly its args, and no message
/// without an error; the samples are one of every variant, each once. One
/// under a key of the specification's has its message there, and exactly the
/// key's args.
#[test]
fn the_catalog_has_a_message_for_every_code_with_exactly_its_args() {
    let (name, text) = EN_US;
    assert_eq!(name, env!("CARGO_PKG_NAME"));
    let (keyed, samples): (Vec<_>, Vec<_>) = (diagnostic_samples().into_iter())
        .partition(|d| angzarr_proto::reason_key_args(d.code()).is_some());
    for error in &keyed {
        let given: Vec<_> = error.args().into_iter().map(|(name, _)| name).collect();
        let declared = angzarr_proto::reason_key_args(error.code());
        assert_eq!(Some(&*given), declared, "{}", error.code());
    }
    let codes: BTreeSet<&str> = samples.iter().map(|d| d.code()).collect();
    assert_eq!(codes.len(), samples.len(), "one sample per variant");
    assert_eq!(coded_diagnostic::catalog::check(name, text, &samples), []);
}
