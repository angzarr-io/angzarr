//! A whole application in Python, as `angzarr scaffold app --lang python` has it written:
//! its parts are in one project, each of them code, whatever the names of its protos are.
//! That it runs is the weekly test's in angzarr-app-program.

use std::num::NonZeroU32;
use std::path::Path;

use angzarr_codegen::{
    AppSeed, CodegenError, Exposure, Owner, PYTHON_EXAMPLE_PROTOS, RetrySeed, ScaffoldFile,
    UseError, python_app, python_app_modules, python_app_protos, python_example,
};
use coded_diagnostic::Diagnostic;
use test_dir::TestDir;

use crate::common::{descriptors, descriptors_of};
use crate::python_names::{boxed, sets, told, write, write_message_types};

fn seed(name: &str) -> AppSeed {
    AppSeed {
        name: name.to_string(),
        includes: Vec::new(),
        languages: Vec::new(),
        expose: Vec::new(),
        retry: RetrySeed::default(),
        in_memory: false,
        angzarr_build: None,
        domain: None,
    }
}

/// The application `seed` of `files`, fixtures.
fn app(files: &[&str], seed: &AppSeed) -> Result<Vec<ScaffoldFile>, CodegenError> {
    python_app(&descriptors(files), files, seed, "0.1.0", None)
}

/// The application of the protos `sources`, each by its name and its text.
fn app_of(sources: &[(&str, &str)]) -> Result<Vec<ScaffoldFile>, CodegenError> {
    let files: Vec<&str> = sources.iter().map(|(name, _)| *name).collect();
    python_app(
        &descriptors_of(sources, &files),
        &files,
        &seed("shop"),
        "0.1.0",
        None,
    )
}

fn source<'a>(files: &'a [ScaffoldFile], path: &str) -> &'a str {
    let file = files.iter().find(|file| file.path == path);
    let paths = || files.iter().map(|f| f.path.as_str()).collect::<Vec<_>>();
    &file
        .unwrap_or_else(|| panic!("{path} in {:?}", paths()))
        .source
}

/// `project`, the application `name` of `protos`, `sources` among them, below `root` as its
/// author has it, with protoc's modules in their place.
fn lay(root: &Path, name: &str, of: (&[(&str, &str)], Vec<String>), project: &[ScaffoldFile]) {
    write(root, project);
    write_message_types(root, &python_app_modules(name), of, project);
}

/// What is wrong with the applications below `root`.
fn wrong(root: &Path) -> Vec<String> {
    [told("names.py", root), told("run.py", root)].concat()
}

/// Why: an application has the names of all its components in one project, where each had
/// one of its own: a name that two of them have, or that two packages have, made one of
/// them the other. Each fixture is written as one application, read, put together
/// component by component, and each method of its clients called; or it is refused, by
/// name here.
#[test]
fn every_application_that_is_written_defines_each_name_that_it_uses() {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-python-apps"));
    let (mut refused, mut written) = (Vec::new(), 0);
    for (at, set) in sets().into_iter().enumerate() {
        let files: Vec<&str> = set.iter().map(String::as_str).collect();
        let bytes = descriptors(&files);
        let seed = seed("shop");
        match python_app(&bytes, &files, &seed, "0.1.0", None) {
            Ok(project) => {
                written += 1;
                let protos = python_app_protos(&bytes, &files).unwrap();
                lay(&dir.join(at.to_string()), "shop", (&[], protos), &project);
            }
            Err(error) => refused.push(format!("{}: {}", set[0], error.code())),
        }
    }
    assert_eq!(wrong(&dir), Vec::<String>::new());
    refused.sort();
    assert_eq!(refused, REFUSED);
    assert!(written > 20, "{written}");
}

/// Those without a component are protos that others import.
const REFUSED: &[&str] = &[
    "foreign/other/v1/other.proto: angzarr-codegen-python-no-component",
    "handled/notes/v1/notes.proto: angzarr-codegen-python-unsendable",
    "homeless/ledger/v1/command.proto: angzarr-codegen-python-no-component",
    "homeless/ledger/v1/fact.proto: angzarr-codegen-python-no-component",
    "homeless/wallet/v1/events.proto: angzarr-codegen-python-no-component",
    "homeless/wallet/v1/purse.proto: ANGZARR_REASON_OUTSIDE_AGGREGATE_PACKAGE",
    "homeless/wallet/v1/wallet.proto: ANGZARR_REASON_OUTSIDE_AGGREGATE_PACKAGE",
    "homonym/ledger/v1/ledger.proto: ANGZARR_REASON_GENERATED_NAME_TAKEN",
    "json/v1/json.proto: angzarr-codegen-python-no-component",
    "multi/v1/multi.proto: ANGZARR_REASON_TWO_INPUT_AGGREGATES",
    "pytypes/v1/unwritten.proto: angzarr-codegen-python-type-unwritten",
    "twin/left/v1/left.proto: angzarr-codegen-python-name-taken",
    "wiring/orphan/v1/orphan.proto: ANGZARR_REASON_EVENT_SOURCE_UNKNOWN",
    "wiring/policies/v1/policies.proto: angzarr-codegen-python-no-component",
    "wiring/reactors/v1/reactors.proto: angzarr-codegen-python-no-component",
];

/// Why: the example is the first code of angzarr's that a Python author reads and runs; one
/// that is not code, or that leaves a place of its texts unfilled, is the last one.
#[test]
fn the_example_is_an_application_of_one_component_of_each_kind() {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-python-example"));
    let files: Vec<&str> = PYTHON_EXAMPLE_PROTOS
        .iter()
        .map(|(name, _)| *name)
        .collect();
    let bytes = descriptors_of(PYTHON_EXAMPLE_PROTOS, &files);
    let project = python_example(&bytes, &seed("My Shop"), "0.1.0").unwrap();
    let protos = python_app_protos(&bytes, &files).unwrap();
    lay(
        &dir.join("my-shop"),
        "My Shop",
        (PYTHON_EXAMPLE_PROTOS, protos),
        &project,
    );
    assert_eq!(wrong(&dir), Vec::<String>::new());
    for file in project.iter().filter(|file| file.owner == Owner::User) {
        let unfilled = [
            "{package}",
            "{name}",
            "{PACKAGE}",
            "{data",
            "{about}",
            "{try}",
            "{own}",
            "{again}",
        ];
        let left = unfilled.iter().find(|place| file.source.contains(**place));
        assert_eq!(left, None, "{}", file.path);
        let mine = file.path.starts_with("src/my_shop/");
        assert!(
            !mine || !file.source.contains("NotImplementedError"),
            "{}",
            file.path
        );
    }
    assert_eq!(
        source(&project, "angzarr.yaml"),
        "# Generated by angzarr-cli; you may license this file as you choose.\n\
         # The application: each component by its name, and the line that starts it.\n\
         # Written once by `angzarr scaffold app` and yours from then on. `angzarr-app`\n\
         # reads it, `angzarr lint app` checks it against the protos.\n\
         schema_version: 7\n\
         components:\n\
         \x20 agg-order:\n\
         \x20   launch: [uv, run, --locked, python, -m, my_shop, agg-order]\n\
         \x20 policy-order-deadline:\n\
         \x20   launch: [uv, run, --locked, python, -m, my_shop, policy-order-deadline]\n\
         \x20 projector-order-list:\n\
         \x20   launch: [uv, run, --locked, python, -m, my_shop, projector-order-list]\n\
         \x20 reactor-order-receipt:\n\
         \x20   launch: [uv, run, --locked, python, -m, my_shop, reactor-order-receipt]\n\
         \x20 agg-scheduler: {}\n\
         store:\n\
         \x20 path: angzarr.db\n"
    );
}

/// Why: a folder `domain/`, `logic/` or `main/` of an author's protos took the place of a
/// generated module, a component `CommandContext` that of the library's class, and a
/// message that two packages have that of the other.
#[test]
fn protos_of_any_names_make_one_application() {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-python-app-names"));
    let of = |package: &str, name: &str| {
        boxed(
            package,
            "message BoxState { Lid lid = 1; } message Lid { int32 at = 1; }",
        )
        .replace("message Box {", &format!("message {name} {{"))
        .replace("\"box\"", &format!("\"{}\"", name.to_lowercase()))
    };
    let (one, two) = (of("domain.v1", "CommandContext"), of("logic.v1", "Pod"));
    let (three, four) = (of("main.v1", "Class"), of("p._gen", "Messages"));
    let sources: &[(&str, &str)] = &[
        ("domain/box.proto", &one),
        ("logic/box.proto", &two),
        ("main/box.proto", &three),
        ("gen/box.proto", &four),
    ];
    let files: Vec<&str> = sources.iter().map(|(name, _)| *name).collect();
    let bytes = descriptors_of(sources, &files);
    let project = python_app(&bytes, &files, &seed("calendar"), "0.1.0", None).unwrap();
    let protos = python_app_protos(&bytes, &files).unwrap();
    lay(&dir.join("shop"), "calendar", (sources, protos), &project);
    assert_eq!(wrong(&dir), Vec::<String>::new());
    let of_one = source(&project, "src/calendar_app/_gen/command_context/domain.py");
    assert!(of_one.contains("    DomainV1Lid as Lid,\n"), "{of_one}");
}

/// Why: what the generator cannot write rightly it is to refuse, and never to write half
/// of an application: an ingester, which nothing in Python serves, protos without a
/// component, and two components that would have one module.
#[test]
fn what_no_application_in_python_has_is_refused() {
    let refused = |sources: &[(&str, &str)], error: UseError| {
        assert_eq!(app_of(sources).unwrap_err(), CodegenError::Use(error));
    };
    let none = "syntax = \"proto3\"; package p; message Held {}";
    refused(&[("p/held.proto", none)], UseError::PythonNoComponent);
    let (one, two) = (
        boxed("p.v1", "message BoxState {}"),
        boxed("q.v1", "message BoxState {}").replace(
            "component_name: \"box\" aggregate: {aggregate: \"box\"}",
            "component_name: \"case\" aggregate: {aggregate: \"case\"}",
        ),
    );
    refused(
        &[("p/box.proto", &one), ("q/box.proto", &two)],
        UseError::PythonNameTaken {
            name: "box".to_string(),
            first: "p.v1.Box".to_string(),
            second: "q.v1.Box".to_string(),
        },
    );
}

/// Why: what the command line says of the application belongs in its `angzarr.yaml`, which
/// is the author's from then on: a word of it that is lost is a port open to the network.
#[test]
fn what_is_said_of_the_application_is_in_its_file() {
    let seed = AppSeed {
        expose: vec![("agg-parcel".to_string(), Exposure::Loopback)],
        retry: RetrySeed {
            max_retries: Some(7),
            max_race_runs: NonZeroU32::new(3),
        },
        in_memory: true,
        includes: vec!["../protos".to_string()],
        ..seed("post")
    };
    let files = app(&["parcel/v1/parcel.proto"], &seed).unwrap();
    let config = source(&files, "angzarr.yaml");
    for line in [
        "    expose: loopback\n",
        "  max_retries: 7\n",
        "  in_memory: true\n",
    ] {
        assert!(config.contains(line), "{line} in {config}");
    }
    // Protos that are not below its own folder it does not find itself when it is written
    // again, so its README has the line whole.
    let readme = source(&files, "README.md");
    let again = "scaffold app --lang python --missing -I ../protos parcel/v1/parcel.proto";
    assert!(readme.contains(&format!("{again}\n")), "{readme}");
    assert!(readme.contains("`../protos/`"), "{readme}");
    // The doc of his own class has the command that holds in this project, and no other.
    let logic = source(&files, "src/post/_gen/parcel_board/logic.py");
    assert!(logic.contains(again), "{logic}");
    assert!(!logic.contains("scaffold python"), "{logic}");
    let main = source(&files, "src/post/_gen/_main.py");
    assert!(main.contains("``agg-parcel``, an aggregate."), "{main}");
    assert!(
        main.contains("``projector-parcel-board``, a projector."),
        "{main}"
    );
}

/// Why: a new component is refused until `angzarr.yaml` lists it, and a reader who is told
/// no more than that copies a neighbour's lines and hopes.
#[test]
fn a_component_that_is_not_listed_is_told_with_the_line_to_add() {
    let files = ["parcel/v1/parcel.proto"];
    let whole = app(&files, &seed("post")).unwrap();
    let config = source(&whole, "angzarr.yaml");
    let launch = |name: &str| format!("[uv, run, --locked, python, -m, post, {name}]");
    let entry = |name: &str| format!("  {name}:\n    launch: {}\n", launch(name));
    let (board, policy) = ("projector-parcel-board", "policy-parcel-deadline");
    let without = config
        .replace(&entry(board), "")
        .replace(&entry(policy), "");
    assert_ne!(config, without);
    let of = |config: &str| {
        python_app(
            &descriptors(&files),
            &files,
            &seed("post"),
            "0.1.0",
            Some(config),
        )
    };
    let lines = [policy, board].map(|name| format!("\n  {name}: {{launch: {}}}", launch(name)));
    let error = UseError::PythonUnlisted {
        lines: lines.concat(),
    };
    assert_eq!(of(&without).unwrap_err(), CodegenError::Use(error));
    // The line is one that the file takes as it stands.
    let added = without.replace("components:", &format!("components:{}", lines.concat()));
    of(&added).unwrap();
}
