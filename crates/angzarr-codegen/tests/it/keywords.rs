//! The keywords fixture (`tests/fixtures/keywords`): a package part, fields,
//! a message and an enum value named by Rust keywords, which protobuf
//! allows.

use crate::common;

use angzarr_codegen::{adapters, markup_domain, scaffold, wire_modules};
use common::*;

const KEYWORDS: &str = "keywords/type/v1/keywords.proto";

/// `source` with its whitespace runs as one space.
fn flat(source: &str) -> String {
    source.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Why: a name protobuf allows but Rust reserves made the generator panic
/// ("the emitter writes valid Rust") inside the build script, naming no
/// proto. Each is escaped as prost escapes it, so the generated code names
/// prost's own items: a raw identifier where Rust allows one (`r#type`),
/// `_` after one it does not (`self_`, `crate_`, `super_`, `Self_`).
#[test]
fn test_keyword_names_are_escaped_as_prost_escapes_them() {
    let set = descriptors(&[KEYWORDS]);
    let wire = [("keywords.type.v1", "crate::wire::keywords::r#type::v1")];
    let domain = markup_domain(&set, &[KEYWORDS], &wire).unwrap();
    let source = flat(&domain[0].source);
    for expected in [
        "pub struct Self_ {",
        "pub crate_: String",
        "pub r#type: String",
        "pub self_: String",
        "pub super_: Self_",
        "Mode::Self_ => 1i32",
        "crate::wire::keywords::r#type::v1::Self_",
    ] {
        assert!(source.contains(expected), "{expected}:\n{source}");
    }
    adapters(&set, &[KEYWORDS], &[]).unwrap();
    scaffold(&set, &[KEYWORDS]).unwrap();
}

/// Why: prost names a package's module, and the file it writes for it,
/// by its escaped parts (`keywords.r#type.v1.rs`): the wire modules nest
/// and include them by the same names, where a bare `pub mod type`
/// panicked.
#[test]
fn test_wire_modules_name_a_keyword_package_part_as_prost_does() {
    let source = wire_modules(&descriptors(&[KEYWORDS]), &[KEYWORDS]).unwrap();
    assert!(
        flat(&source).contains(
            "pub mod keywords { pub mod r#type { #[allow(clippy::excessive_nesting)] \
             pub mod v1 { include!(concat!(env!(\"OUT_DIR\"), \"/keywords.r#type.v1.rs\")); } } }"
        ),
        "{source}"
    );
}
