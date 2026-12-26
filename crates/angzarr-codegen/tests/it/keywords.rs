//! The keywords fixture (`tests/fixtures/keywords`): a package part, fields,
//! a message and an enum value named by Rust keywords, which protobuf
//! allows.

use crate::common;

use angzarr_codegen::{
    CodegenError, Generated, ProtoError, adapters, markup_domain, scaffold, wire_modules,
};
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

/// The domain layer of an aggregate whose one command, `Make`, holds `fields`, and
/// whose event is `event`.
fn layer(event: &str, fields: &str) -> Result<Vec<Generated>, CodegenError> {
    const FILE: &str = "cased/v1/cased.proto";
    let source = format!(
        r#"syntax = "proto3";
        package cased.v1;
        import "io/angzarr/v1/options.proto";
        message Thing {{
          option (io.angzarr.v1.component) = {{
            component_name: "thing"
            aggregate: {{aggregate: "thing"}}
          }};
          message Takes {{ Make make = 1; }}
        }}
        message Make {{
          option (io.angzarr.v1.command) = {{}};
          message Emits {{ {event} made = 1; }}
          {fields}
        }}
        message {event} {{}}"#
    );
    let set = descriptors_of(&[(FILE, &source)], &[FILE]);
    markup_domain(&set, &[FILE], &[("cased.v1", "crate::wire")])
}

/// Why: prost cases a type and a field by Rust's own rules, whatever the author
/// wrote, and `gen` is a keyword of the edition that a scaffolded application is
/// in: a layer that names them otherwise does not compile, and says nothing of the
/// proto. The surface app compiles a message of each (`HTTPGet`).
#[test]
fn what_prost_cases_its_own_way_is_named_as_prost_names_it() {
    let fields = "string gen = 1; string fooBar = 2; string __left = 3; string UPPER = 4; string _1st = 7; \
                  oneof PickOne { string aB = 5; int64 C__d = 6; }";
    let source = flat(&layer("HTTPMade", fields).unwrap()[0].source);
    for expected in [
        "crate::wire::HttpMade",
        "pub struct HTTPMade {",
        "pub r#gen: String",
        "pub foo_bar: String",
        "pub left: String",
        "pub upper: String",
        "pub _1st: String",
        "pub pick_one: MakePickOne",
        "crate::wire::make::PickOne::AB(",
        "crate::wire::make::PickOne::CD(",
        "pub fn r#gen(mut self",
        "\"fooBar\"",
    ] {
        assert!(source.contains(expected), "{expected}:\n{source}");
    }
}

/// Why: a layer calls Rust's own types by their names, so a message named as one
/// of them takes its place in the layer, and rustc blames code that the author
/// never wrote. He is told which message to rename.
#[test]
fn a_message_named_as_a_type_that_the_layer_names_is_refused() {
    for name in ["From", "Option", "Result", "Vec", "i64", "wire_settings"] {
        let refused = ProtoError::ReservedName {
            message: format!("cased.v1.{name}"),
            name: name.to_string(),
        };
        assert_eq!(layer(name, ""), Err(CodegenError::Proto(refused)));
    }
    for name in ["Default", "Drop", "Error", "Some"] {
        layer(name, "").unwrap_or_else(|refused| panic!("{name}: {refused}"));
    }
}

/// Why: a field and a oneof, or two messages, that prost gives one name are two
/// items of one name, which does not compile (protoc lets no two fields through),
/// and one of no letter has no name there. The author is told which.
#[test]
fn fields_and_messages_that_prost_gives_one_name_are_refused() {
    let taken = |name: &str, [first, second]: [&str; 2]| {
        Err(CodegenError::Proto(ProtoError::NameTaken {
            name: name.to_string(),
            first: format!("cased.v1.{first}"),
            second: format!("cased.v1.{second}"),
        }))
    };
    assert_eq!(
        layer("Made", "string pick = 1; oneof Pick { string a = 2; }"),
        taken("pick", ["Make.pick", "Make.Pick"])
    );
    assert_eq!(layer("MAKE", ""), taken("Make", ["Make", "MAKE"]));
    let nameless = ProtoError::ReservedName {
        message: "cased.v1.Make.__".to_string(),
        name: "__".to_string(),
    };
    for fields in ["string __ = 1;", "oneof pick { string __ = 1; }"] {
        assert_eq!(
            layer("Made", fields),
            Err(CodegenError::Proto(nameless.clone()))
        );
    }
}
