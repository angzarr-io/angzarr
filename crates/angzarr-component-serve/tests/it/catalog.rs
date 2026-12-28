//! The catalog and its errors agree.

use coded_diagnostic::catalog;

/// Why: an error whose message is missing, or names an arg that it does not give,
/// tells an operator nothing.
#[test]
fn every_error_has_its_message() {
    let (name, text) = angzarr_component_serve::EN_US;
    let samples = angzarr_component_serve::diagnostic_samples();
    assert_eq!(name, "angzarr-component-serve");
    assert_eq!(samples.len(), 3);
    assert_eq!(catalog::check(name, text, &samples), []);
}
