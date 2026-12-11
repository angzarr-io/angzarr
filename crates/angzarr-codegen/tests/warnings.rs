//! The declarations' lint warnings that the codegen tier's scenarios state
//! only for the kind they warn of: no other kind, and no process manager
//! that lists a starting type, gets the warning of a process manager that
//! lists none (C-0611).

mod common;

use angzarr_codegen::{Warning, warnings};

const ORDERS: &str = "orders/v1/orders.proto";
const FULFILLMENT: &str = "fulfillment/fulfillment.proto";
const INTAKE: &str = "intake/v1/intake.proto";

/// The components that `files`' warnings say could never start an instance.
fn unstartable(files: &[&str]) -> Vec<String> {
    warnings(&common::descriptors(files), files)
        .unwrap()
        .into_iter()
        .filter_map(|w| match w {
            Warning::NoStartingInput { component } => Some(component),
            _ => None,
        })
        .collect()
}

#[test]
fn only_a_process_manager_listing_no_starting_type_is_warned_of() {
    // An aggregate, a policy and two projectors list none, and a process
    // manager lists one: none is warned of.
    assert_eq!(
        unstartable(&[ORDERS, FULFILLMENT, INTAKE]),
        Vec::<String>::new()
    );
}

const WALLET: &str = "buyin/v1/wallet.proto";
const BUY_IN: &str = "buyin/v1/buy_in.proto";
const POLICIES: &str = "buyin/v1/policies.proto";
const NAMING: &str = "naming/v1/naming.proto";
const NOWHERE: &str = "naming/v1/policy.proto";

/// What `skipped` names for `files`.
fn skipped(files: &[&str]) -> Vec<Warning> {
    angzarr_codegen::skipped(&common::descriptors(files), files).unwrap()
}

/// A policy whose input or output aggregate no component of this generation
/// owns is left out of it (component-options.md §8, decision 14.50: a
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
            aggregate: "nowhere".to_string(),
        }]
    );
    assert_eq!(skipped(&[WALLET, BUY_IN, POLICIES]), Vec::<Warning>::new());
}

/// A process manager's adapter names each of its sources by its type, so
/// one handling an event of an aggregate no component of this generation
/// owns is left out of it as such a policy is, and `skipped` names it and
/// each source it is missing: the fulfillment handles the payment's and
/// the inventory's events, generated elsewhere.
#[test]
fn a_process_manager_missing_a_source_of_its_generation_is_named_as_skipped() {
    const FULFILLMENT: &str = "fulfillment/fulfillment.proto";
    let skipped_of = |aggregate: &str| Warning::ProcessManagerSkipped {
        process_manager: "fulfillment.FulfillmentState".to_string(),
        aggregate: aggregate.to_string(),
    };
    assert_eq!(
        skipped(&[FULFILLMENT]),
        [skipped_of("payment"), skipped_of("inventory")]
    );
}
