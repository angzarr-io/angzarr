//! The keywords fixture (`tests/fixtures/keywords`): a package part, fields,
//! a message and an enum value named by Rust keywords, which protobuf
//! allows.

use crate::common;

use angzarr_codegen::{
    AppSeed, CodegenError, Generated, ProtoError, RetrySeed, adapters, app, markup_domain,
    register, scaffold,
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

/// Why: prost names a package's module by its escaped parts, and names one package's
/// types from another by them: the modules that hold them are named the same, where a
/// bare `pub mod type` is no Rust.
#[test]
fn test_a_package_part_that_is_a_keyword_is_a_module_named_as_prost_names_it() {
    let nested = angzarr_codegen::module("keywords.type.v1", false);
    assert_eq!(nested, ["keywords", "r#type", "v1"]);
}

/// The domain layer of an aggregate whose one command, `Make`, holds `fields`, and
/// whose event is `event`.
fn layer(event: &str, fields: &str) -> Result<Vec<Generated>, CodegenError> {
    layer_of("Make", event, fields)
}

/// [`layer`], its command named `command`.
fn layer_of(command: &str, event: &str, fields: &str) -> Result<Vec<Generated>, CodegenError> {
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
          message Takes {{ {command} make = 1; }}
        }}
        message {command} {{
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
    let nameless = ProtoError::NoLetter {
        declared: "cased.v1.Make.__".to_string(),
        file: "cased/v1/cased.proto".to_string(),
    };
    for fields in ["string __ = 1;", "oneof pick { string __ = 1; }"] {
        assert_eq!(
            layer("Made", fields),
            Err(CodegenError::Proto(nameless.clone()))
        );
    }
}

/// The domain layer of an aggregate that takes `input`, a command or a fact by
/// `kind`, recording `event` or refused with one of `refusals`, and that keeps a
/// state if `keeps`.
fn beside(
    kind: &str,
    input: &str,
    event: &str,
    refusals: &[&str],
    keeps: bool,
) -> Result<Vec<Generated>, CodegenError> {
    const FILE: &str = "beside/v1/beside.proto";
    let state = match keeps {
        true => "message Keeps { Kept kept = 1; }",
        false => "",
    };
    let numbered = refusals.iter().zip(1..);
    let refuses: String = (numbered.map(|(name, n)| format!("{name} why{n} = {n};"))).collect();
    let refuses = match refusals {
        [] => String::new(),
        _ => format!("message Refuses {{ {refuses} }}"),
    };
    let declared: String = refusals
        .iter()
        .map(|name| format!("message {name} {{}} "))
        .collect();
    let source = format!(
        r#"syntax = "proto3";
        package beside.v1;
        import "io/angzarr/v1/options.proto";
        message Thing {{
          option (io.angzarr.v1.component) = {{
            component_name: "thing"
            aggregate: {{aggregate: "thing"}}
          }};
          message Takes {{ {input} taken = 1; }}
          {state}
        }}
        message Kept {{}}
        message {input} {{
          option (io.angzarr.v1.{kind}) = {{}};
          message Emits {{ {event} recorded = 1; }}
          {refuses}
        }}
        {declared}
        message {event} {{}}"#
    );
    let set = descriptors_of(&[(FILE, &source)], &[FILE]);
    markup_domain(&set, &[FILE], &[("beside.v1", "crate::wire")])
}

/// Why: what an input may record is a choice of its events, and of several of them
/// or, for a command, a step more on its state `S`; it is made of a list `I`. An event named as one of those
/// takes its name there, which does not compile. The author is told which event to
/// rename, and only where there is such a name.
#[test]
fn an_event_named_as_a_part_of_what_is_recorded_is_refused() {
    for (kind, event) in [
        ("command", "Each"),
        ("command", "AndEnd"),
        ("command", "Then"),
        ("command", "S"),
        ("command", "I"),
        ("fact", "Each"),
        ("fact", "AndEnd"),
        ("fact", "I"),
    ] {
        let refused = ProtoError::MemberTaken {
            declared: format!("beside.v1.{event}"),
            name: event.to_string(),
            item: "MakeEmits".to_string(),
        };
        let layer = beside(kind, "Make", event, &[], false);
        assert_eq!(layer, Err(CodegenError::Proto(refused)), "{kind}");
    }
    for event in ["Then", "S"] {
        beside("fact", "Make", event, &[], false).expect("a fact has no step more");
    }
}

/// Why: an aggregate that keeps a state has a function that gives its snapshot and
/// one that takes it back. A message whose function is of that name would be a
/// second one, which does not compile. One that keeps none has neither.
#[test]
fn a_message_named_as_a_function_of_the_snapshots_is_refused() {
    for (kind, input, name) in [
        ("command", "Snapshot", "snapshot"),
        ("fact", "Restore", "restore"),
    ] {
        let refused = ProtoError::MemberTaken {
            declared: format!("beside.v1.{input}"),
            name: name.to_string(),
            item: "Thing".to_string(),
        };
        let layer = beside(kind, input, "Made", &[], true);
        assert_eq!(layer, Err(CodegenError::Proto(refused)), "{input}");
        beside(kind, input, "Made", &[], false).expect("it keeps no state");
    }
}

/// Why: what a command may record is over its state `S`, and a step more is given
/// by a function over `O` and `F`; each also names the command's only refusal. A
/// refusal of one of those names is taken for that, which does not compile. One of
/// several is named by the choice of them alone.
#[test]
fn an_only_refusal_named_as_a_type_that_the_step_more_is_over_is_refused() {
    for name in ["S", "O", "F"] {
        let refused = ProtoError::MemberTaken {
            declared: format!("beside.v1.{name}"),
            name: name.to_string(),
            item: "MakeEmits".to_string(),
        };
        let layer = beside("command", "Make", "Made", &[name], false);
        assert_eq!(layer, Err(CodegenError::Proto(refused)));
    }
    beside("command", "Make", "Made", &["S", "O", "F"], false).expect("one of several");
}

/// Why: an aggregate's interface has functions that nobody writes, `apply` and `fold`.
/// A command of such a name would be a second one of it, which rustc would blame on
/// code that the author never wrote. He is told which message to rename.
#[test]
fn a_command_named_as_a_function_that_folds_is_refused() {
    for (command, name) in [("Apply", "apply"), ("Fold", "fold")] {
        let taken = ProtoError::NameTaken {
            name: name.to_string(),
            first: format!("cased.v1.{command}"),
            second: "cased.v1.Thing".to_string(),
        };
        let refused = layer_of(command, "Made", "");
        assert_eq!(refused, Err(CodegenError::Proto(taken)));
    }
}

/// The generation's three files of a desk called `desk`, whose enum has the value `value`.
fn of_a_desk(desk: &str, value: &str) -> Result<String, CodegenError> {
    const FILE: &str = "desk/v1/desk.proto";
    let source = format!(
        r#"syntax = "proto3"; package desk.v1;
        import "io/angzarr/v1/options.proto";
        message {desk} {{
          option (io.angzarr.v1.component) = {{component_name: "desk" aggregate: {{aggregate: "desk"}}}};
          message Takes {{ Put put = 1; }}
        }}
        enum Kind {{ KIND_UNSPECIFIED = 0; {value} = 1; KIND_OLD = 2; }}
        message Put {{ option (io.angzarr.v1.command) = {{}}; message Emits {{ Set set = 1; }} }}
        message Set {{ Kind kind = 1; }}"#
    );
    let set = descriptors_of(&[(FILE, &source)], &[FILE]);
    let layer = markup_domain(&set, &[FILE], &[("desk.v1", "crate::wire")])?;
    let adapters = adapters(&set, &[FILE], &[])?;
    let first = scaffold(&set, &[FILE])?;
    Ok(flat(
        &[&layer[0].source, &adapters, &first[0].source]
            .map(String::as_str)
            .concat(),
    ))
}

/// Why: a component named by a keyword, as `message async`, ended the build in a panic of
/// the generator, which named no proto. One that begins as a type does is escaped as any
/// message is.
#[test]
fn a_component_named_by_a_keyword_is_escaped() {
    let source = of_a_desk("Self", "KIND_NEW").unwrap();
    for expected in ["pub trait Self_:", "impl Self_ for DefaultSelf"] {
        assert!(source.contains(expected), "{expected}:\n{source}");
    }
}

/// Why: a component's adapter is a tuple struct, whose name no variable may have, and the
/// generated functions have variables such as `first`. Each of these was blamed by rustc on
/// code that the author never wrote.
#[test]
fn a_component_that_begins_with_a_lower_case_letter_is_refused() {
    for desk in ["first", "async", "_desk"] {
        let error = ProtoError::ComponentLowerCase {
            component: format!("desk.v1.{desk}"),
            file: "desk/v1/desk.proto".to_string(),
        };
        let of = of_a_desk(desk, "KIND_NEW");
        assert_eq!(of, Err(CodegenError::Proto(error)), "{desk}");
    }
}

/// Why: `message Match` gives the component a field `match` in the application's main, which
/// is a keyword there: the first build of a new application failed in a file just written.
#[test]
fn the_main_of_an_application_names_such_a_component_as_its_components_do() {
    let set = descriptors(&[KEYWORDS]);
    let seed = AppSeed {
        name: "words".to_string(),
        includes: Vec::new(),
        languages: Vec::new(),
        expose: Vec::new(),
        retry: RetrySeed::default(),
        in_memory: false,
        angzarr_build: None,
        domain: None,
    };
    let files = app(&set, &[KEYWORDS], &seed, None, None, false).unwrap();
    let main = files.iter().find(|file| file.path == "src/main.rs");
    let main = &main.unwrap().source;
    let given = "            r#match: default_match::DefaultMatch::default(),\n";
    assert!(main.contains(given), "{main}");
    let register = register(&set, &[KEYWORDS], &[], "1.0.0").unwrap();
    assert!(
        register.contains("pub r#match: crate::default_match::DefaultMatch"),
        "{register}"
    );
}

/// Why: an enum's value that has no letter beside the enum's name has no variant of its
/// own, and ended in a panic of the generator that named no proto.
#[test]
fn an_enum_value_without_a_letter_of_its_own_is_refused() {
    for value in ["KIND__", "_", "KIND_"] {
        let error = ProtoError::NoLetter {
            declared: format!("desk.v1.{value}"),
            file: "desk/v1/desk.proto".to_string(),
        };
        let of = of_a_desk("Desk", value);
        assert_eq!(of, Err(CodegenError::Proto(error)), "{value}");
    }
}
