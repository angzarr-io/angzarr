//! The resolver's rules at the edges the codegen tier's scenarios do not
//! state: one function holds them for the lint, the descriptors and the
//! generators alike, and each rule refuses only what it names.

use angzarr_codegen::{CodegenError, MarkupError, Warning, descriptors, warnings};
use prost::Message as _;

// The tier's own builder of protos; the scenarios' naming helpers it holds
// are not used here.
#[path = "spec/protos.rs"]
#[allow(dead_code)]
mod protos;

use protos::{Component, Input, Protos, compile};

const VERSION: &str = "1.0.0";

fn aggregate(aggregate: &str) -> Component {
    Component {
        kind: "AGGREGATE".to_string(),
        component_name: Some(format!("{aggregate}-state")),
        aggregate: Some(aggregate.to_string()),
        ..Default::default()
    }
}

fn policy(name: &str, output: &str) -> Component {
    Component {
        kind: "POLICY".to_string(),
        component_name: Some(name.to_string()),
        output_aggregate: Some(output.to_string()),
        ..Default::default()
    }
}

fn input(component: &str) -> Input {
    Input {
        component: component.to_string(),
        ..Default::default()
    }
}

/// The set of `protos`, compiled; the file names, `imports` after.
fn set(protos: &Protos) -> (Vec<u8>, Vec<String>) {
    let files = protos.files();
    let names = files.keys().cloned().collect();
    (compile(&files), names)
}

fn lint(protos: &Protos) -> Result<Vec<Warning>, CodegenError> {
    let (set, names) = set(protos);
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    warnings(&set, &names)
}

fn describe(protos: &Protos) -> Result<usize, CodegenError> {
    let (set, names) = set(protos);
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    descriptors(&set, &names, VERSION).map(|d| d.len())
}

/// An order aggregate: its aggregate folding `OrderPlaced` and `OrderShipped`.
fn orders() -> Protos {
    let mut p = Protos::default();
    p.message("order.OrderState").component = Some(aggregate("order"));
    for event in ["order.OrderPlaced", "order.OrderShipped"] {
        p.message(event)
            .events
            .push(("order.OrderState".to_string(), None));
    }
    p
}

#[test]
fn a_policy_naming_no_event_is_refused_by_the_descriptors_as_by_the_lint() {
    let mut p = orders();
    p.message("policies.Idle").component = Some(policy("idle", "order"));
    let refused = CodegenError::Markup(MarkupError::NoEvent {
        component: "policies.Idle".to_string(),
        kind: "COMPONENT_KIND_POLICY".to_string(),
    });
    assert_eq!(describe(&p), Err(refused.clone()));
    assert_eq!(lint(&p), Err(refused));
}

#[test]
fn a_policy_naming_an_event_is_not_refused() {
    let mut p = orders();
    p.message("policies.Ship").component = Some(policy("ship", "order"));
    p.message("order.OrderPlaced")
        .events
        .push(("policies.Ship".to_string(), None));
    assert_eq!(describe(&p), Ok(2));
    assert_eq!(lint(&p).map(|w| w.len()), Ok(0));
}

#[test]
fn an_event_naming_a_policy_with_no_owner_and_no_aggregate_has_no_source() {
    let mut p = Protos::default();
    p.message("policies.Ship").component = Some(policy("ship", "order"));
    p.message("order.OrderPlaced")
        .events
        .push(("policies.Ship".to_string(), None));
    assert_eq!(
        describe(&p),
        Err(CodegenError::Markup(MarkupError::EventWithoutSource {
            component: "policies.Ship".to_string(),
            event: "order.OrderPlaced".to_string(),
        }))
    );
    // With the entry's aggregate, the event needs no owner in the set.
    let mut p = Protos::default();
    p.message("policies.Ship").component = Some(policy("ship", "order"));
    p.message("order.OrderPlaced")
        .events
        .push(("policies.Ship".to_string(), Some("order".to_string())));
    assert_eq!(describe(&p), Ok(1));
}

#[test]
fn an_aggregate_folding_its_event_twice_is_one_consumer() {
    let mut p = orders();
    p.message("order.OrderPlaced")
        .events
        .push(("order.OrderState".to_string(), None));
    assert_eq!(describe(&p), Ok(1));
}

/// One component folds an event: a second aggregate naming it would split
/// its stream's history between two states.
#[test]
fn an_event_two_aggregates_fold_names_the_first_two() {
    let mut p = orders();
    p.message("audit.AuditState").component = Some(aggregate("audit"));
    p.message("order.OrderPlaced")
        .events
        .push(("audit.AuditState".to_string(), None));
    assert_eq!(
        describe(&p),
        Err(CodegenError::Markup(MarkupError::EventFoldedTwice {
            event: "order.OrderPlaced".to_string(),
            first: "order.OrderState".to_string(),
            second: "audit.AuditState".to_string(),
        }))
    );
}

/// The process manager `pm.PmState`, owning `pm`, starting from `starting`.
fn pm(starting: &[&str]) -> Component {
    Component {
        kind: "PROCESS_MANAGER".to_string(),
        component_name: Some("pm".to_string()),
        aggregate: Some("pm".to_string()),
        starting_types: starting.iter().map(ToString::to_string).collect(),
        ..Default::default()
    }
}

/// The process manager arm of the descriptor of `pm.PmState` in `p`.
fn pm_arm(p: &Protos) -> angzarr_proto::v1::ProcessManagerDescriptor {
    let (set, names) = set(p);
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let all = descriptors(&set, &names, VERSION).unwrap();
    let found = all.iter().find(|d| d.component == "pm.PmState").unwrap();
    let decoded = angzarr_proto::v1::ComponentDescriptor::decode(found.encoded.as_slice()).unwrap();
    let Some(angzarr_proto::v1::component_descriptor::Kind::ProcessManager(arm)) = decoded.kind
    else {
        panic!("{decoded:?}");
    };
    arm
}

/// A process manager's entry for an event an aggregate folds handles it
/// (decision 14.118): the event is a trigger, never folded twice, and its
/// aggregate is a source of the manager's.
#[test]
fn a_process_manager_naming_an_aggregates_event_handles_it() {
    let mut p = orders();
    p.message("pm.PmState").component = Some(pm(&[]));
    p.message("order.OrderPlaced")
        .events
        .push(("pm.PmState".to_string(), None));
    let arm = pm_arm(&p);
    assert_eq!(arm.input_aggregates, ["order"]);
    assert!(arm.events.is_empty(), "{:?}", arm.events);
}

/// An entry with an override handles the event of an owner outside the
/// set: the override names its source, and the manager folds nothing of it
/// (component-options.md section 4).
#[test]
fn a_process_manager_entry_with_an_override_handles_the_event() {
    let mut p = Protos::default();
    p.message("pm.PmState").component = Some(pm(&[]));
    p.message("remote.Shipped")
        .events
        .push(("pm.PmState".to_string(), Some("remote".to_string())));
    let arm = pm_arm(&p);
    assert_eq!(arm.input_aggregates, ["remote"]);
    assert!(arm.events.is_empty(), "{:?}", arm.events);
}

/// A process manager's entry for an event no aggregate folds, with no
/// override, folds it: its own event, in its descriptor's events, and no
/// source of its.
#[test]
fn a_process_manager_folds_an_event_no_aggregate_folds() {
    let mut p = orders();
    p.message("pm.PmState").component = Some(pm(&[]));
    p.message("order.OrderPlaced")
        .events
        .push(("pm.PmState".to_string(), None));
    p.message("pm.Tracked")
        .events
        .push(("pm.PmState".to_string(), None));
    let arm = pm_arm(&p);
    assert_eq!(arm.events, ["pm.Tracked"]);
    assert_eq!(arm.input_aggregates, ["order"]);
}

/// Two process managers each naming as its own an event no aggregate folds
/// would both fold it: refused as an aggregate's event folded twice is.
#[test]
fn an_unowned_event_two_process_managers_name_is_folded_twice() {
    let mut p = orders();
    p.message("pm.PmState").component = Some(pm(&[]));
    p.message("other.OtherState").component = Some(Component {
        component_name: Some("other".to_string()),
        aggregate: Some("other".to_string()),
        ..pm(&[])
    });
    for manager in ["pm.PmState", "other.OtherState"] {
        p.message("order.OrderPlaced")
            .events
            .push((manager.to_string(), None));
        p.message("pm.Tracked")
            .events
            .push((manager.to_string(), None));
    }
    assert_eq!(
        describe(&p),
        Err(CodegenError::Markup(MarkupError::EventFoldedTwice {
            event: "pm.Tracked".to_string(),
            first: "pm.PmState".to_string(),
            second: "other.OtherState".to_string(),
        }))
    );
}

#[test]
fn an_override_is_refused_on_the_folding_entry_too() {
    let mut p = Protos::default();
    p.message("order.OrderState").component = Some(aggregate("order"));
    p.message("order.OrderPlaced")
        .events
        .push(("order.OrderState".to_string(), Some("order".to_string())));
    assert_eq!(
        describe(&p),
        Err(CodegenError::Markup(MarkupError::OverrideOnOwned {
            event: "order.OrderPlaced".to_string(),
            component: "order.OrderState".to_string(),
            aggregate: "order".to_string(),
        }))
    );
}

#[test]
fn a_policy_of_two_events_of_one_aggregate_has_one_source() {
    let mut p = orders();
    p.message("policies.Ship").component = Some(policy("ship", "order"));
    for event in ["order.OrderPlaced", "order.OrderShipped"] {
        p.message(event)
            .events
            .push(("policies.Ship".to_string(), None));
    }
    assert_eq!(describe(&p), Ok(2));
}

/// A policy's events may come from several aggregates, each a source
/// (decision 14.118): three aggregates are three sources, in order.
#[test]
fn a_policy_of_three_aggregates_has_each_as_a_source() {
    let mut p = orders();
    for (name, event) in [("pay", "pay.Paid"), ("stock", "stock.Held")] {
        p.message(&format!("{name}.State")).component = Some(aggregate(name));
        p.message(event)
            .events
            .push((format!("{name}.State"), None));
    }
    p.message("policies.Ship").component = Some(policy("ship", "order"));
    for event in ["order.OrderPlaced", "pay.Paid", "stock.Held"] {
        p.message(event)
            .events
            .push(("policies.Ship".to_string(), None));
    }
    let (set, names) = set(&p);
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let made = descriptors(&set, &names, VERSION).unwrap();
    let ship = made
        .iter()
        .find(|d| d.component == "policies.Ship")
        .unwrap();
    let decoded = angzarr_proto::v1::ComponentDescriptor::decode(ship.encoded.as_slice()).unwrap();
    let Some(angzarr_proto::v1::component_descriptor::Kind::Policy(policy)) = decoded.kind else {
        panic!("{decoded:?}");
    };
    assert_eq!(policy.input_aggregates, ["order", "pay", "stock"]);
}

/// A process manager handling the order's `OrderPlaced` and folding its
/// own `Tracked`, listing `starting`.
fn manager(starting: &[&str]) -> Protos {
    let mut p = orders();
    p.message("pm.PmState").component = Some(pm(starting));
    p.message("order.OrderPlaced")
        .events
        .push(("pm.PmState".to_string(), None));
    p.message("pm.Tracked")
        .events
        .push(("pm.PmState".to_string(), None));
    p
}

/// A process manager starts from an event it handles (decision 14.118).
#[test]
fn a_starting_type_is_an_event_the_process_manager_handles() {
    assert_eq!(describe(&manager(&["order.OrderPlaced"])), Ok(2));
}

/// Its own event is no trigger: it starts nothing, so it is refused as a
/// starting type, as a type it never names is (C-1040).
#[test]
fn the_first_starting_type_it_does_not_handle_is_refused() {
    for unhandled in ["pm.Tracked", "pm.Nothing"] {
        let p = manager(&["order.OrderPlaced", unhandled, "pm.Other"]);
        assert_eq!(
            describe(&p),
            Err(CodegenError::Markup(MarkupError::StartingTypeNotHandled {
                component: "pm.PmState".to_string(),
                starting_type: unhandled.to_string(),
            }))
        );
    }
}

/// No policy sends a process manager anything: it takes events only
/// (decision 14.118), so a command a policy's sends lists that names one
/// is refused, naming the command and the manager.
#[test]
fn a_policy_sending_a_command_to_a_process_manager_is_refused() {
    let mut p = manager(&["order.OrderPlaced"]);
    p.message("pm.Nudge").input = Some(input("pm.PmState"));
    p.message("policies.Nudge").component = Some(Component {
        sends: vec!["pm.Nudge".to_string()],
        ..policy("nudge", "pm")
    });
    p.message("order.OrderPlaced")
        .events
        .push(("policies.Nudge".to_string(), None));
    assert_eq!(
        describe(&p),
        Err(CodegenError::Markup(MarkupError::InputToProcessManager {
            message: "pm.Nudge".to_string(),
            component: "pm.PmState".to_string(),
            kind: "command".to_string(),
        }))
    );
}

/// An order policy sending `Hold` to the wallet aggregate, which refuses with
/// `Insufficient` when `refuses`; the order aggregate takes `facts`.
fn translating(facts: &[&str], refuses: bool) -> Protos {
    let mut p = orders();
    p.message("wallet.WalletState").component = Some(aggregate("wallet"));
    p.message("wallet.Held")
        .events
        .push(("wallet.WalletState".to_string(), None));
    let mut hold = input("wallet.WalletState");
    if refuses {
        hold.refuses = vec!["wallet.Insufficient".to_string()];
        p.message("wallet.Insufficient");
    }
    p.message("wallet.Hold").input = Some(hold);
    for fact in facts {
        p.message(fact).input = Some(Input {
            fact: true,
            ..input("order.OrderState")
        });
    }
    p.message("policies.ToWallet").component = Some(Component {
        sends: vec!["wallet.Hold".to_string()],
        ..policy("to-wallet", "wallet")
    });
    p.message("order.OrderPlaced")
        .events
        .push(("policies.ToWallet".to_string(), None));
    p
}

#[test]
fn a_source_with_a_fact_translates_a_refusal() {
    assert_eq!(describe(&translating(&["order.StockGone"], true)), Ok(3));
}

#[test]
fn a_target_command_that_cannot_refuse_needs_no_fact() {
    assert_eq!(describe(&translating(&[], false)), Ok(3));
}

/// A refusal callback answers outputs, possibly none (decision 14.140;
/// C-0799 retired): a source that takes no fact is no bar to a policy
/// sending a command that can refuse.
#[test]
fn a_command_that_can_refuse_needs_no_fact_of_the_source() {
    assert_eq!(describe(&translating(&[], true)), Ok(3));
}

/// A policy's sends may list its source's fact, a compensation its refusal
/// callback answers (decision 14.140; C-1078), not only its destination's
/// inputs.
#[test]
fn a_policys_sends_may_list_its_sources_fact() {
    let mut p = translating(&["order.StockGone"], true);
    p.message("policies.ToWallet")
        .component
        .as_mut()
        .unwrap()
        .sends
        .push("order.StockGone".to_string());
    assert_eq!(describe(&p), Ok(3));
}
