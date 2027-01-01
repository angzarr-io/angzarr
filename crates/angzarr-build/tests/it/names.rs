//! Names that protobuf takes and Rust has none for, through the whole build: prost makes its
//! types of them too, and ends in a panic where it can make none. And what the build will
//! refuse is refused by the scaffold, before its author has written a line.

use std::path::Path;

use angzarr_build::{Existing, Generation, Includes, Protoc, app_scaffold_into, scaffold_into};
use angzarr_codegen::{AppSeed, RetrySeed};

use crate::project::Project;

const FILE: &str = "desk/v1/desk.proto";

/// A project whose protos have `name` at `at`, one of [`PLACES`].
fn named(at: &str, name: &str) -> Project {
    let of = |place: &str, usual: &str| match at == place {
        true => name.to_string(),
        false => usual.to_string(),
    };
    let (desk, put, set) = (
        of("component", "Desk"),
        of("command", "Put"),
        of("event", "Set"),
    );
    let (field, arm, choice) = (of("field", "label"), of("arm", "left"), of("oneof", "side"));
    let (kind, value, zero) = (
        of("enum", "Kind"),
        of("value", "KIND_NEW"),
        of("zero", "KIND_UNSPECIFIED"),
    );
    let package = of("package", "desk.v1");
    let project = Project::new();
    project.proto(
        "app",
        FILE,
        &package,
        &format!(
            r#"message {desk} {{
              option (io.angzarr.v1.component) = {{component_name: "desk" aggregate: {{aggregate: "desk"}}}};
              message Takes {{ {put} put = 1; }}
            }}
            message {put} {{
              option (io.angzarr.v1.command) = {{}};
              message Emits {{ {set} set = 1; }}
              string {field} = 1;
              oneof {choice} {{ string {arm} = 2; string right = 3; }}
            }}
            message {set} {{ {kind} kind = 1; }}
            enum {kind} {{ {zero} = 0; {value} = 1; }}"#
        ),
    );
    project
}

const PLACES: &[&str] = &[
    "component",
    "command",
    "event",
    "field",
    "arm",
    "oneof",
    "enum",
    "value",
    "zero",
    "package",
];

/// What the two scaffolds say of `project`, each in its own folder.
fn scaffolds(project: &Project) -> [Result<(), String>; 2] {
    let root = project.path("");
    let fs = file_system::Os::new(os::host(), &root).unwrap();
    let include = project.path("app/proto").display().to_string();
    let own = [include.as_str()];
    let protoc = Protoc {
        includes: Includes::embedded(&own),
        scratch: &root,
        program: Path::new("protoc"),
    };
    let seed = AppSeed {
        name: "app".to_string(),
        includes: vec!["proto".to_string()],
        languages: Vec::new(),
        expose: Vec::new(),
        retry: RetrySeed::default(),
        in_memory: false,
        angzarr_build: None,
        domain: None,
    };
    let app = app_scaffold_into(&fs, &project.path("whole"), &[FILE], &protoc, &seed);
    let src = project.path("part/src");
    let part = scaffold_into(&fs, &src, &[FILE], &protoc, Existing::Keep);
    let said = [app, part].map(|done| done.map(|_| ()).map_err(|refused| format!("{refused:?}")));
    for (folder, said) in ["whole", "part"].iter().zip(&said) {
        assert_eq!(
            said.is_ok(),
            project.path(folder).exists(),
            "{folder}: {said:?}"
        );
    }
    said
}

/// Why: the check was after prost, which ended the build in a panic that names nothing:
/// "Ident is not allowed to be empty". The author is told what, and in which file.
#[test]
fn a_name_without_a_letter_is_refused_before_prost_makes_a_type_of_it() {
    for at in PLACES {
        let project = named(at, "_");
        let refused = format!("{:?}", project.refusal("app", &[]));
        let says = |text: &str| text.contains("without a letter") && text.contains(FILE);
        assert!(says(&refused), "{at}: {refused}");
        for said in scaffolds(&project) {
            assert!(
                said.as_ref().is_err_and(|said| says(said)),
                "{at}: {said:?}"
            );
        }
    }
    let usual = named("", "");
    usual.generate("app", &[]);
    assert_eq!(scaffolds(&usual), [Ok(()), Ok(())]);
}

/// Why: types alone are prost's work too, without a component to check.
#[test]
fn a_crate_of_types_alone_is_refused_such_a_name_too() {
    let project = named("field", "__");
    let made = project.build("app", Generation::new().wire_only(), &[]);
    let refused = made.map(|_| ()).unwrap_err();
    assert!(
        format!("{refused:?}").contains("desk.v1.Put.__"),
        "{refused:?}"
    );
}

/// Why: a project that its first build refuses was written with 0, and its author found out
/// after he had put his work in it.
#[test]
fn a_scaffold_refuses_what_the_build_will() {
    for (at, name) in [
        ("value", "KIND_"),
        ("event", "Option"),
        ("event", "Context"),
        ("component", "first"),
        ("command", "Apply"),
    ] {
        let project = named(at, name);
        let build = format!("{:?}", project.refusal("app", &[]));
        for said in scaffolds(&project) {
            assert_eq!(said, Err(build.clone()), "{name}");
        }
    }
}
