//! A policy that sets alarms, in the crate of the aggregate that it follows: the scheduler
//! is the one aggregate that an application has and does not declare.

use angzarr_codegen::{
    AppError, AppSeed, CodegenError, Exposure, RetrySeed, ScaffoldFile, Warning, adapters_with,
    app, in_process_components, lint_app, markup_domain_with, register_only, scaffold_with,
    skipped,
};

use crate::common::{descriptors, descriptors_of, squash};

const OFFER: &str = "offer/v1/offer.proto";
const WIRE: &[(&str, &str)] = &[
    ("offer.v1", "crate::wire"),
    ("io.angzarr.scheduler.v1", "::angzarr_scheduler::wire"),
];
/// Where a build that depends on angzarr-scheduler has the types of both.
const DOMAIN: &[(&str, &str)] = &[
    ("offer.v1", "crate::domain"),
    ("io.angzarr.scheduler.v1", "::angzarr_scheduler::domain"),
];
const POLICY: &str = "policy-offer-deadline";

fn seed() -> AppSeed {
    AppSeed {
        name: "offers".to_string(),
        includes: Vec::new(),
        languages: Vec::new(),
        expose: Vec::new(),
        retry: RetrySeed::default(),
        in_memory: false,
        angzarr_build: None,
        domain: None,
    }
}

fn source<'a>(files: &'a [ScaffoldFile], path: &str) -> &'a str {
    let found = files.iter().find(|file| file.path == path);
    &found.unwrap_or_else(|| panic!("no {path}")).source
}

/// Why: an author who writes only his logic has one crate. Left out of it, his policy never
/// runs, and no alarm is ever set.
#[test]
fn a_policy_that_sets_alarms_is_generated_beside_the_aggregate_it_follows() {
    let set = descriptors(&[OFFER]);
    assert_eq!(skipped(&set, &[OFFER]).unwrap(), Vec::<Warning>::new());
    let here = in_process_components(None, &set, &[OFFER]).unwrap();
    assert_eq!(here, ["offer", POLICY]);

    let layers = markup_domain_with(&set, &[OFFER], WIRE, DOMAIN).unwrap();
    let layer = layers.iter().find(|layer| layer.package == "offer.v1");
    let layer = squash(&layer.expect("its layer").source);
    assert!(layer.contains("traitOfferDeadline"), "{layer}");
    let arm = "Sends<::angzarr_scheduler::domain::ArmAlarm>forOfferDeadlineSends";
    assert!(layer.contains(arm), "{layer}");
    let adapters = adapters_with(&set, &[OFFER], &[], DOMAIN).unwrap();
    assert!(adapters.contains("OfferDeadline"), "{adapters}");
    let register = register_only(&set, &[OFFER], &[POLICY], "1.0.0", DOMAIN).unwrap();
    let register = squash(&register);
    assert!(
        register.contains("I:crate::domain::OfferDeadline"),
        "{register}"
    );
}

/// Why: what he starts from imports the one layer that he has: his own, not that of the
/// first aggregate that the policy sends to, which is the scheduler's.
#[test]
fn the_first_implementation_of_one_imports_the_applications_own_layer() {
    let set = descriptors(&[OFFER]);
    let files = scaffold_with(&set, &[OFFER], &WIRE[..1], &DOMAIN[..1]).unwrap();
    let policy = source(&files, "default_offer_deadline.rs");
    assert!(policy.contains("use crate::domain::*;"), "{policy}");
}

/// Why: an alarm that is set goes off by the scheduler alone. The lines that an application
/// takes it by, and the crate that has it, are written, or the first thing that an author
/// learns of alarms is what he forgot.
#[test]
fn an_application_with_such_a_policy_takes_the_scheduler() {
    let files = app(&descriptors(&[OFFER]), &[OFFER], &seed(), None, None, false).unwrap();
    let main = source(&files, "src/main.rs");
    assert!(
        main.contains("        .with_package(angzarr_scheduler::package)\n"),
        "{main}"
    );
    // An aggregate is its state, whose fields its author adds: `main` goes on compiling.
    assert!(
        main.contains("offer: default_offer::DefaultOffer::default(),"),
        "{main}"
    );
    let warned = "such as that an\n/// alarm went off";
    assert!(main.contains(warned), "{main}");
    let manifest = source(&files, "Cargo.toml");
    assert!(manifest.contains("\nangzarr-scheduler = {"), "{manifest}");
    // The time in its messages, which the generated code names as prost's.
    assert!(manifest.contains("\nprost-types = "), "{manifest}");

    // Of an application that sets none, neither.
    let wallet = "buyin/v1/wallet.proto";
    let files = app(
        &descriptors(&[wallet]),
        &[wallet],
        &seed(),
        None,
        None,
        false,
    )
    .unwrap();
    for path in ["src/main.rs", "Cargo.toml"] {
        let written = source(&files, path);
        assert!(!written.contains("scheduler"), "{written}");
        assert!(!written.contains("alarm"), "{written}");
        assert!(!written.contains("prost-types"), "{written}");
    }
}

/// Why: the main of an application with alarms is compiled in this workspace, which a
/// scaffolded one is not before its commits are on main (angzarr-build-alarms-app).
#[test]
fn the_main_with_alarms_is_code_this_workspace_compiles() {
    let of = |main: &str| {
        let from = main.find("\nuse ").expect("what it takes of the library");
        main[from..].to_string()
    };
    let seed = AppSeed {
        name: "angzarr-build-alarms-app".to_string(),
        ..seed()
    };
    let files = app(&descriptors(&[OFFER]), &[OFFER], &seed, None, None, false).unwrap();
    let main = source(&files, "src/main.rs");
    let compiled = include_str!("../../../angzarr-build-alarms-app/src/main.rs");
    assert_eq!(of(main), of(compiled));
}

/// Why: the scheduler is the one exception. A policy that sends to any other aggregate that
/// the crate does not have is still left out, and named with what it is missing, and that
/// is not the scheduler.
#[test]
fn another_aggregate_that_is_elsewhere_still_leaves_the_policy_out() {
    let text = crate::common::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/offer/v1/offer.proto"
    ));
    let text = text
        .unwrap()
        .replace(
            "import \"io/angzarr/v1/options.proto\";",
            "import \"io/angzarr/v1/options.proto\";\nimport \"desk/v1/desk.proto\";",
        )
        .replace(
            "    io.angzarr.scheduler.v1.CancelAlarm cancel_alarm = 2;",
            "    io.angzarr.scheduler.v1.CancelAlarm cancel_alarm = 2;\n    desk.v1.Tell tell = 3;",
        );
    let desk = r#"syntax = "proto3";
package desk.v1;
import "io/angzarr/v1/options.proto";
message Desk {
  option (io.angzarr.v1.component) = {component_name: "desk" aggregate: {aggregate: "desk"}};
  message Takes { Tell tell = 1; }
}
message Tell {
  option (io.angzarr.v1.command) = {};
  message Emits { Told told = 1; }
}
message Told {}
"#;
    let sources = [(OFFER, text.as_str()), ("desk/v1/desk.proto", desk)];
    let set = descriptors_of(&sources, &[OFFER, "desk/v1/desk.proto"]);
    let left_out = Warning::PolicySkipped {
        policy: "offer.v1.OfferDeadline".to_string(),
        aggregate: "desk".to_string(),
    };
    assert_eq!(skipped(&set, &[OFFER]).unwrap(), [left_out]);
}

const PARCEL: &str = "parcel/v1/parcel.proto";

/// The application of the parcel's protos in Rust, with each of `parts` in Python.
fn mixed(parts: &[&str]) -> Vec<ScaffoldFile> {
    let in_python = |part: &&str| (part.to_string(), "python".to_string());
    let seed = AppSeed {
        languages: parts.iter().map(in_python).collect(),
        ..seed()
    };
    app(&descriptors(&[PARCEL]), &[PARCEL], &seed, None, None, false).unwrap()
}

/// Why: the scheduler runs in the application's own program, whatever language the policy is
/// in that sets the alarm. Without it the alarm is never known of, and nothing says so.
#[test]
fn an_application_has_the_scheduler_for_a_policy_in_python_too() {
    let files = mixed(&["policy-parcel-deadline"]);
    let main = source(&files, "src/main.rs");
    assert!(
        main.contains(".with_package(angzarr_scheduler::package)"),
        "{main}"
    );
    assert!(source(&files, "Cargo.toml").contains("angzarr-scheduler = "));
    let config = source(&files, "angzarr.yaml");
    assert!(config.contains("\n  agg-scheduler: {}\n"), "{config}");
    let linted = lint_app("angzarr.yaml", config, &descriptors(&[PARCEL]), &[PARCEL]).unwrap();
    assert_eq!(linted.lints, []);
    assert!(!linted.warnings.contains(&unscheduled()), "{linted:?}");
}

/// Why: a reactor may be in Python as any other part: its author has his library there.
#[test]
fn a_reactor_of_an_application_in_rust_may_be_in_python() {
    let files = mixed(&["reactor-parcel-label"]);
    let config = source(&files, "angzarr.yaml");
    let entry = "  reactor-parcel-label:\n    \
                 launch: [uv, run, --locked, angzarr-reactor-parcel-label]\n    \
                 dir: reactor-parcel-label\n";
    assert!(config.contains(entry), "{config}");
    assert!(!config.contains("reactor-parcel-bell"), "{config}");
    let main = source(&files, "src/main.rs");
    assert!(
        main.contains("parcel_bell:") && !main.contains("parcel_label:"),
        "{main}"
    );
    let linted = lint_app("angzarr.yaml", config, &descriptors(&[PARCEL]), &[PARCEL]).unwrap();
    assert_eq!(linted.lints, []);
}

fn unscheduled() -> Warning {
    Warning::NoScheduler {
        component: POLICY_OF_PARCEL.to_string(),
        entry: "agg-scheduler: {}",
    }
}

const POLICY_OF_PARCEL: &str = "policy-parcel-deadline";

/// Why: an alarm that nothing lets go off is missed long after it was set. The file does not
/// show whether a program in Rust has the scheduler; once it is listed, a program without it
/// does not start.
#[test]
fn a_file_that_does_not_list_the_scheduler_is_warned_of_where_alarms_are_set() {
    let files = mixed(&[POLICY_OF_PARCEL]);
    let config = source(&files, "angzarr.yaml").replace("  agg-scheduler: {}\n", "");
    let linted = lint_app("angzarr.yaml", &config, &descriptors(&[PARCEL]), &[PARCEL]).unwrap();
    assert!(linted.warnings.contains(&unscheduled()), "{linted:?}");
}

/// Why: an application is warned of the alarms that it sets itself. One that only imports
/// the messages of another, or leaves its policy out, would be told of a scheduler that it
/// has no use for.
#[test]
fn a_policy_that_the_application_does_not_run_asks_for_no_scheduler() {
    let config = |name: &str| {
        format!("schema_version: 7\ncomponents:\n  {name}: {{}}\nstore: {{in_memory: true}}\n")
    };
    let asked = |text: &str, set: &[u8], file: &str| {
        let linted = lint_app("angzarr.yaml", text, set, &[file]).unwrap();
        let mut warnings = linted.warnings.iter();
        warnings.any(|w| matches!(w, Warning::NoScheduler { .. }))
    };
    let desk = format!(
        "syntax = \"proto3\"; package desk.v1; import \"{OFFER}\"; {}",
        r#"import "io/angzarr/v1/options.proto"; import "io/angzarr/scheduler/v1/scheduler.proto";
        message Desk {
          option (io.angzarr.v1.component) = {component_name: "desk" aggregate: {aggregate: "desk"}};
          message Takes { Tell tell = 1; }
        }
        message Tell {
          option (io.angzarr.v1.command) = {};
          message Emits { Told told = 1; }
          offer.v1.OfferMade offer = 1;
        }
        message Told {}
        message DeskDeadline {
          option (io.angzarr.v1.component) = {component_name: "policy-desk-deadline" policy: {}};
          message Follows { offer.v1.OfferMade offer_made = 1; }
          message Sends { io.angzarr.scheduler.v1.ArmAlarm arm_alarm = 1; }
        }"#
    );
    const DESK: &str = "desk/v1/desk.proto";
    let set = descriptors_of(&[(DESK, &desk)], &[DESK]);
    assert!(!asked(&config("desk"), &set, DESK));
    // The offer's own application, which runs such a policy, is asked.
    assert!(asked(&config("offer"), &set, OFFER));
}

/// Why: a reactor in Rust needs no entry, and one that is listed without a launch line has
/// its author look for what starts it. To say of it what holds anyway changes nothing.
#[test]
fn a_reactor_said_to_be_in_rust_is_listed_no_more_than_one_not_spoken_of() {
    let seed = AppSeed {
        languages: vec![("reactor-parcel-label".to_string(), "rust".to_string())],
        // What only the file can say, so that there is one.
        retry: RetrySeed {
            max_retries: Some(7),
            ..RetrySeed::default()
        },
        ..seed()
    };
    let parcel = descriptors(&[PARCEL]);
    let files = app(&parcel, &[PARCEL], &seed, None, None, false).unwrap();
    let config = source(&files, "angzarr.yaml");
    assert!(!config.contains("\n  reactor-"), "{config}");
}

/// Why: nobody calls a reactor, so a port that is opened for one serves nobody, and its
/// author believes that it does.
#[test]
fn a_reactor_is_never_exposed() {
    let seed = AppSeed {
        expose: vec![("reactor-parcel-label".to_string(), Exposure::Loopback)],
        ..seed()
    };
    let refused = app(&descriptors(&[PARCEL]), &[PARCEL], &seed, None, None, false);
    let refused = refused.unwrap_err();
    let is_it = matches!(&refused, CodegenError::App(AppError::NoSuchComponent { name, known })
        if name == "reactor-parcel-label" && !known.contains("reactor"));
    assert!(is_it, "{refused}");
}
