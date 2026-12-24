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

/// A policy of several sources (decision 14.118) is generated only where
/// each of them is: its adapter names every source's events, so one whose
/// second source is another crate's (`returns`) is skipped, never judged by
/// its first alone. Judged by its first, it was registered, naming an
/// adapter the generation never emitted, and the build skipping it named
/// no missing source.
#[test]
fn a_policy_missing_any_source_of_its_generation_is_skipped_and_not_registered() {
    let set = common::descriptors(&[HALFWAY]);
    let domain = [("halfway.returns.v1", "::returns::domain")];
    let adapters = angzarr_codegen::adapters_with(&set, &[HALFWAY], &[], &domain).unwrap();
    assert!(!adapters.contains("ToInventory"), "{adapters}");
    let register = angzarr_codegen::register_with(&set, &[HALFWAY], &[], "1.0.0", &domain).unwrap();
    assert!(!register.contains("ToInventory"), "{register}");
    assert!(!register.contains("to_inventory"), "{register}");
    assert_eq!(
        skipped(&[HALFWAY]),
        [Warning::PolicySkipped {
            policy: "halfway.v1.ToInventory".to_string(),
            aggregate: "returns".to_string(),
        }]
    );
}

/// An application listing a policy of several sources and only some of
/// them is told of each source it lacks, the second as the first.
#[test]
fn an_application_lacking_any_source_of_a_policy_it_lists_is_told() {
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
    let linted = angzarr_codegen::lint_app(config, &set, &[HALFWAY]).unwrap();
    assert_eq!(
        linted.lints,
        [angzarr_codegen::AppLint::PolicySourceAbsent {
            policy: "policy-to-inventory".to_string(),
            aggregate: "returns".to_string(),
        }]
    );
}
