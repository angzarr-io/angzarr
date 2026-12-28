//! What a generation reads: every file of its descriptor set, the files it
//! is given and each of their imports, with the package of each.

use crate::common;

use angzarr_codegen::files_read;
use coded_diagnostic::Diagnostic;

/// Why: a build reruns its generation when a file it read changes, and the
/// ledger projector's generation reads the orders and payments protos it
/// imports as surely as its own: each file of the set is named, its imports
/// with it, so an edit to an import is never left out of the next build. Its
/// package says whose types they are, and its imports what it names itself.
#[test]
fn test_files_read_names_each_file_of_the_set_imports_included() {
    let read = files_read(&common::descriptors(&["reactors/ledger/v1/ledger.proto"])).unwrap();
    for (file, package) in [
        ("reactors/ledger/v1/ledger.proto", "reactors.ledger.v1"),
        ("reactors/orders/v1/orders.proto", "reactors.orders.v1"),
        (
            "reactors/payments/v1/payments.proto",
            "reactors.payments.v1",
        ),
        ("io/angzarr/v1/options.proto", "io.angzarr.v1"),
    ] {
        let found = read.iter().find(|f| f.name == file);
        let found = found.unwrap_or_else(|| panic!("{file}: {read:?}"));
        assert_eq!(found.package, package, "{file}");
    }
    let ledger = read.iter().find(|f| f.package == "reactors.ledger.v1");
    assert_eq!(
        ledger.unwrap().imports,
        [
            "io/angzarr/v1/options.proto",
            "reactors/orders/v1/orders.proto",
            "reactors/payments/v1/payments.proto",
        ]
    );
    let mut unique: Vec<&str> = read.iter().map(|f| f.name.as_str()).collect();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), read.len(), "each file once: {read:?}");
}

/// Why: bytes that are no descriptor set name no file; they are refused as
/// every generator refuses them, never read as an empty set.
#[test]
fn test_files_read_refuses_what_is_no_descriptor_set() {
    let refused = files_read(b"\xff\xff\xff").unwrap_err();
    assert_eq!(refused.code(), coded_diagnostic::code!("descriptors"));
}
