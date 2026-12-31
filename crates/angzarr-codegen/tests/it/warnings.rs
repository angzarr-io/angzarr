//! What the build warns of: a policy left out of its generation, each
//! aggregate it is missing named.

use crate::common;

use angzarr_codegen::Warning;

const WALLET: &str = "buyin/v1/wallet.proto";
const BUY_IN: &str = "buyin/v1/buy_in.proto";
const POLICIES: &str = "buyin/v1/policies.proto";
const NAMING: &str = "naming/v1/naming.proto";
const NOWHERE: &str = "naming/v1/policy.proto";

/// What `skipped` names for `files`.
fn skipped(files: &[&str]) -> Vec<Warning> {
    angzarr_codegen::skipped(&common::descriptors(files), files).unwrap()
}

/// A policy whose source, or the taker of what it sends, no component of
/// this generation owns is left out of it (component-options.md §8, decision 14.50: a
/// reference, not an error, so one aggregate's protos generate alone), but
/// never silently: `skipped` names each such policy and each aggregate it
/// is missing, for the build to warn of. With every end generated, nothing
/// is skipped.
#[test]
fn a_policy_missing_an_end_of_its_generation_is_named_as_skipped() {
    assert_eq!(
        skipped(&[NAMING, NOWHERE]),
        [Warning::PolicySkipped {
            policy: "naming.v1.BooksNowherePolicy".to_string(),
            aggregate: "shelves".to_string(),
        }]
    );
    assert_eq!(skipped(&[WALLET, BUY_IN, POLICIES]), Vec::<Warning>::new());
}

const HALFWAY: &str = "halfway/v1/halfway.proto";

/// A policy following an event of another crate's aggregate (`returns`) is
/// skipped, never registered: registered, it named an adapter that the
/// generation never emitted. The build is told of the event and of the
/// aggregate it is missing.
#[test]
fn a_policy_missing_the_source_of_its_generation_is_skipped_and_not_registered() {
    let set = common::descriptors(&[HALFWAY]);
    let domain = [("halfway.returns.v1", "::returns::domain")];
    let adapters = angzarr_codegen::adapters_with(&set, &[HALFWAY], &[], &domain).unwrap();
    assert!(!adapters.contains("ToInventory"), "{adapters}");
    let register = angzarr_codegen::register_with(&set, &[HALFWAY], &[], "1.0.0", &domain).unwrap();
    assert!(!register.contains("ToInventory"), "{register}");
    assert!(!register.contains("to_inventory"), "{register}");
    assert_eq!(
        skipped(&[HALFWAY]),
        [
            Warning::EventElsewhere {
                handler: "halfway.v1.ToInventory".to_string(),
                event: "halfway.returns.v1.ReturnReceived".to_string(),
            },
            Warning::PolicySkipped {
                policy: "halfway.v1.ToInventory".to_string(),
                aggregate: "returns".to_string(),
            }
        ]
    );
}

/// Why: a projector may stand in a crate of its own, over aggregates that other
/// crates generate: with those in the set nothing is wrong, and nothing is said.
/// Events that no aggregate of the set emits may be a mistake: that is one note,
/// which names them all.
#[test]
fn a_projector_of_another_crates_events_is_named_once_and_only_where_nothing_emits_them() {
    const LEDGER: &str = "reactors/ledger/v1/ledger.proto";
    assert_eq!(skipped(&[LEDGER]), Vec::<Warning>::new());

    const VIEW: &str = "view/v1/view.proto";
    let view = r#"syntax = "proto3";
        package view.v1;
        import "io/angzarr/v1/options.proto";
        import "gone/v1/gone.proto";
        message GoneView {
          option (io.angzarr.v1.component) = {component_name: "gone-view" projector: {}};
          message Follows { gone.v1.Left left = 1; gone.v1.Lost lost = 2; }
        }"#;
    let gone = r#"syntax = "proto3";
        package gone.v1;
        message Left {}
        message Lost {}"#;
    let set = common::descriptors_of(&[(VIEW, view), ("gone/v1/gone.proto", gone)], &[VIEW]);
    assert_eq!(
        angzarr_codegen::skipped(&set, &[VIEW]).unwrap(),
        [Warning::EventElsewhere {
            handler: "view.v1.GoneView".to_string(),
            event: "gone.v1.Left, gone.v1.Lost".to_string(),
        }]
    );
}

/// An application listing a policy and not its source is told of it.
#[test]
fn an_application_lacking_the_source_of_a_policy_it_lists_is_told() {
    let config = "schema_version: 7\
                  \ncomponent:\
                  \n  - name: order\
                  \n    kind: aggregate\
                  \n    language: rust\
                  \n  - name: inventory\
                  \n    kind: aggregate\
                  \n    language: rust\
                  \n  - name: policy-to-inventory\
                  \n    kind: policy\
                  \n    language: rust\
                  \n";
    let set = common::descriptors(&[HALFWAY]);
    let linted = angzarr_codegen::lint_app("angzarr.yaml", config, &set, &[HALFWAY]).unwrap();
    assert_eq!(
        linted.lints,
        [angzarr_codegen::AppLint::PolicySourceAbsent {
            policy: "policy-to-inventory".to_string(),
            aggregate: "returns".to_string(),
        }]
    );
}

/// Why: an aggregate in Python has the state that its protos declare and no other, where
/// one in Rust may keep its author's own. One that records events and declares none is
/// named, in its own project alone; one that declares it, one that records nothing to
/// know again, and a policy have nothing to be told.
#[test]
fn an_aggregate_in_python_that_records_events_and_declares_no_state_is_named() {
    let told = |file: &str, name: &str| {
        let app = angzarr_codegen::PythonApp {
            aggregate: name.to_string(),
            protos: angzarr_codegen::ProtoInput::Includes,
            program_version: "0.1.0".to_string(),
        };
        angzarr_codegen::python_warnings(&common::descriptors(&[file]), &[file], &app).unwrap()
    };
    let stateless = |component: &str| {
        vec![Warning::PythonStateless {
            component: component.to_string(),
        }]
    };
    assert_eq!(
        told("lone/v1/lone.proto", "slots"),
        stateless("lone.v1.Slot")
    );
    assert_eq!(told("pyimport/v1/lone.proto", "lone"), []);
    assert_eq!(told("bare/v1/bare.proto", "bare"), []);
}
