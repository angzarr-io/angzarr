//! Whens running the generator, and thens on what it made or why it
//! refused. "The protos are linted" is `angzarr lint app`'s reading of
//! them (`angzarr_codegen::warnings`): a declaration the contract forbids
//! refused, its exit status non-zero, and its warnings, which leave the
//! status 0; the tier's warning labels (`ANZ102`) are the crate's codes
//! ([`coded`]). Generating the component's descriptor is the `descriptors`
//! the build writes.

use angzarr_codegen::{CodegenError, Warning};
use angzarr_proto::v1::component_descriptor::Kind;
use coded_diagnostic::Diagnostic as _;
use cucumber::{then, when};

use crate::spec::declarations::quoted;
use crate::spec::protos::full;
use crate::spec::world::Generator;

/// Every arg of `error`, as text.
fn args(error: &CodegenError) -> Vec<String> {
    error
        .args()
        .iter()
        .map(|(_, arg)| format!("{arg:?}"))
        .collect()
}

/// Whether `arg` names `wanted`: each of its dot-separated parts, in
/// order.
fn names_in(arg: &str, wanted: &str) -> bool {
    let mut parts = arg.split(['.', '"', '(', ')', ' ']);
    wanted.split('.').all(|w| parts.any(|p| p == w))
}

/// Whether `error` names `name` (a full name, or its last part).
fn names(error: &CodegenError, name: &str) -> bool {
    let full = full(name);
    args(error)
        .iter()
        .any(|a| names_in(a, &full) || names_in(a, name))
}

#[when("the protos are linted")]
fn linted(w: &mut Generator) {
    w.lint_protos();
}

/// Generating reads the declarations as a lint does; the one channel of
/// warnings is the lint's.
#[when("the protos are generated")]
fn generated_protos(w: &mut Generator) {
    w.lint_protos();
}

#[when("the component's descriptor is generated")]
fn generate(w: &mut Generator) {
    w.generate();
}

#[then("lint exits with status 0")]
fn zero(w: &mut Generator) {
    let _ = w.generated();
}

/// Whether `warning` names `name` (a full name, or its last part).
fn warns_of(warning: &Warning, name: &str) -> bool {
    let full = full(name);
    warning
        .args()
        .iter()
        .map(|(_, arg)| format!("{arg:?}"))
        .any(|a| names_in(&a, &full) || names_in(&a, name))
}

/// The cli's warning for the condition the tier labels `label` (`ANZ102`),
/// by its variant.
fn coded(label: &str) -> fn(&Warning) -> bool {
    match label {
        "ANZ102" => |w| matches!(w, Warning::EventElsewhere { .. }),
        "ANZ103" => |w| matches!(w, Warning::Idle { .. }),
        other => panic!("no cli code for the tier's {other}"),
    }
}

/// The warning `is` of `component`, naming each quoted name of `rest` too.
fn assert_warned(w: &Generator, is: fn(&Warning) -> bool, component: &str, rest: &str) {
    let named = w.named(component);
    let quoted: Vec<&str> = rest.split('"').skip(1).step_by(2).collect();
    let found = w.warnings.iter().any(|warning| {
        is(warning)
            && (warns_of(warning, &named) || warns_of(warning, component))
            && quoted.iter().all(|q| warns_of(warning, q))
    });
    assert!(found, "no warning for {component}{rest}: {:?}", w.warnings);
}

#[then(regex = r#"^lint reports warning (ANZ\d+) naming "([^"]+)"(.*)$"#)]
fn warning_naming(w: &mut Generator, label: String, name: String, rest: String) {
    assert_warned(w, coded(&label), &name, &rest);
}

#[then(
    regex = r#"^lint reports a warning naming "([^"]+)": never refused, should this be a fact\?$"#
)]
fn warning_never_refused(w: &mut Generator, command: String) {
    let warned = w.warnings.iter().any(
        |warning| matches!(warning, Warning::NeverRefused { command: c } if *c == full(&command)),
    );
    assert!(
        warned,
        "no never-refused warning for {command}: {:?}",
        w.warnings
    );
}

/// The cycle as the scenario names it, each node quoted, joined by `->`.
#[then(regex = r#"^lint reports a warning naming the cycle (.+)$"#)]
fn warning_cycle(w: &mut Generator, named: String) {
    let nodes: Vec<String> = named
        .split("->")
        .map(|n| {
            let n = n.trim().trim_matches('"');
            if w.names.contains_key(n) {
                crate::spec::world::component_name_of(n)
            } else {
                full(n)
            }
        })
        .collect();
    let cycle = nodes.join(" -> ");
    let warned = w
        .warnings
        .iter()
        .any(|warning| matches!(warning, Warning::Cycle { cycle: c } if *c == cycle));
    assert!(warned, "no warning of the cycle {cycle}: {:?}", w.warnings);
}

#[then("lint exits with a non-zero status")]
fn non_zero(w: &mut Generator) {
    let _ = w.refused();
}

/// The refusal is the one the scenario describes: refused under its spec
/// key (decision 14.157) where the scenario names one, naming each
/// declaration that the scenario quotes.
#[then(regex = r#"^lint reports an error(?: with reason ([A-Z_]+))? naming (.+)$"#)]
fn error_naming(w: &mut Generator, key: String, naming: String) {
    let error = w.refused();
    if !key.is_empty() {
        assert_eq!(error.code(), key, "{error:?}");
    }
    for name in quoted(&naming) {
        let named = w.named(&name);
        assert!(
            names(error, &named) || names(error, &name),
            "{error:?} names no {name}"
        );
    }
}

#[then(regex = r#"^it reports nothing of "([^"]+)"$"#)]
fn reports_nothing_of(w: &mut Generator, name: String) {
    let error = w.refused();
    assert!(!names(error, &name), "{error:?}");
}

#[then(regex = r#"^lint reports no error for "([^"]+)"$"#)]
fn no_error(w: &mut Generator, _name: String) {
    let _ = w.generated();
}

#[then(regex = r#"^the descriptor carries program version "([^"]+)"$"#)]
fn program_version(w: &mut Generator, version: String) {
    assert_eq!(w.descriptor().program_version, version);
}

#[then(regex = r#"^its aggregate arm carries aggregate "([\w-]+)" and state type_name "([^"]+)"$"#)]
fn aggregate_arm(w: &mut Generator, name: String, state: String) {
    let Some(Kind::Aggregate(aggregate)) = w.descriptor().kind else {
        panic!("no aggregate arm");
    };
    assert_eq!(aggregate.aggregate, name);
    assert_eq!(aggregate.state.map(|s| s.type_name), Some(state));
}

/// An aggregate declaring no state is never snapshotted: its descriptor
/// carries no state (C-1261, decision 14.170).
#[then(regex = r#"^its aggregate arm carries aggregate "([\w-]+)" and no state$"#)]
fn aggregate_arm_no_state(w: &mut Generator, name: String) {
    let Some(Kind::Aggregate(aggregate)) = w.descriptor().kind else {
        panic!("no aggregate arm");
    };
    assert_eq!(aggregate.aggregate, name);
    assert_eq!(aggregate.state, None);
}

/// The name of the arm `kind` is.
fn arm(kind: &Option<Kind>) -> &'static str {
    match kind {
        Some(Kind::Aggregate(_)) => "aggregate",
        Some(Kind::Policy(_)) => "policy",
        Some(Kind::Projector(_)) => "projector",
        Some(Kind::Upcaster(_)) => "upcaster",
        Some(Kind::Reactor(_)) => "reactor",
        Some(Kind::Ingester(_)) => "ingester",
        None => "none",
    }
}

#[then("the descriptor has no aggregate or projector arm")]
fn only_policy(w: &mut Generator) {
    assert_eq!(arm(&w.descriptor().kind), "policy");
}

#[then(regex = r#"^the descriptor's (\w+) arm is set, carrying (.+)$"#)]
fn arm_is_set(w: &mut Generator, wanted: String, carrying: String) {
    let kind = w.descriptor().kind;
    assert_eq!(arm(&kind), wanted);
    let named = quoted(&carrying);
    match kind {
        Some(Kind::Aggregate(a)) => {
            assert_eq!(carrying, "aggregate name");
            assert_eq!((a.aggregate.as_str(), a.state), ("order", None));
        }
        Some(Kind::Projector(p)) => {
            assert_eq!(p.input_aggregates, named);
        }
        Some(Kind::Reactor(r)) => {
            let [aggregate, sends] = named.as_slice() else {
                panic!("a row of two names, not {carrying}");
            };
            assert_eq!(r.input_aggregates, std::slice::from_ref(aggregate));
            assert_eq!(r.sends, std::slice::from_ref(sends));
            assert!(r.idempotent);
        }
        other => panic!("{other:?}"),
    }
}

#[then("no other kind arm is set")]
fn no_other_arm(_w: &mut Generator) {
    // The kind is a oneof: the arm asserted is the only one.
}

#[then(regex = r#"^its projector arm lists input_aggregates "([\w-]+)" and "([\w-]+)"$"#)]
fn projector_aggregates(w: &mut Generator, first: String, second: String) {
    let Some(Kind::Projector(projector)) = w.descriptor().kind else {
        panic!("no projector arm");
    };
    assert_eq!(projector.input_aggregates, [first, second]);
}

fn policy_arm(w: &Generator) -> angzarr_proto::v1::PolicyDescriptor {
    let Some(Kind::Policy(policy)) = w.descriptor().kind else {
        panic!("no policy arm");
    };
    policy
}

#[then(
    regex = r#"^the descriptor's policy arm carries input_aggregates "([\w-]+)" and sends (.+)$"#
)]
fn policy_arm_carries(w: &mut Generator, source: String, sends: String) {
    let policy = policy_arm(w);
    assert_eq!(policy.input_aggregates, [source]);
    assert_eq!(policy.sends, quoted(&sends));
}

#[then(regex = r#"^its shared_facts name "([^"]+)" alone$"#)]
fn shared_facts_name(w: &mut Generator, fact: String) {
    assert_eq!(policy_arm(w).shared_facts, [fact]);
}

pub(crate) fn aggregate_arm_of(w: &Generator) -> angzarr_proto::v1::AggregateDescriptor {
    let Some(Kind::Aggregate(aggregate)) = w.descriptor().kind else {
        panic!("no aggregate arm");
    };
    aggregate
}

/// `CONFLICT_MODE_COMMUTATIVE` as the scenario names it, `COMMUTATIVE`;
/// STRICT is the unspecified mode.
fn conflict_mode(named: &str) -> angzarr_proto::v1::ConflictMode {
    use angzarr_proto::v1::ConflictMode;
    match named {
        "STRICT" => ConflictMode::Unspecified,
        other => ConflictMode::from_str_name(&format!("CONFLICT_MODE_{other}"))
            .unwrap_or_else(|| panic!("no conflict mode {other}")),
    }
}

#[then(
    regex = r#"^(?:its aggregate arm lists )?command "([^"]+)" with (?:emits "([^"]+)", )?conflict mode (\w+) and (?:refuses "([^"]+)"|no refuses)$"#
)]
fn aggregate_command(
    w: &mut Generator,
    command: String,
    emits: String,
    mode: String,
    refuses: String,
) {
    let aggregate = aggregate_arm_of(w);
    let found = aggregate
        .commands
        .iter()
        .find(|c| c.type_name == full(&command))
        .unwrap_or_else(|| panic!("no command {command} in {aggregate:?}"));
    assert_eq!(found.conflict(), conflict_mode(&mode));
    if !emits.is_empty() {
        assert_eq!(found.emits, [full(&emits)], "{found:?}");
    }
    let wanted: Vec<String> = Some(refuses)
        .filter(|r| !r.is_empty())
        .map(|r| full(&r))
        .into_iter()
        .collect();
    assert_eq!(found.refuses, wanted);
}

#[then(regex = r#"^event "([^"]+)" commuting with "([^"]+)"$"#)]
fn aggregate_event(w: &mut Generator, event: String, other: String) {
    let aggregate = aggregate_arm_of(w);
    let found = aggregate
        .events
        .iter()
        .find(|e| e.type_name == full(&event))
        .unwrap_or_else(|| panic!("no event {event} in {aggregate:?}"));
    assert_eq!(found.commutes_with, [full(&other)]);
}

/// The source aggregates the descriptor's event-handler arm derives; the
/// descriptors generated where the scenario generated only the interfaces
/// (C-1036).
#[then(regex = r#"^its descriptor's input_aggregates are "([\w-]+)"(?: and "([\w-]+)")?$"#)]
fn input_aggregates_are(w: &mut Generator, first: String, second: String) {
    if w.outcome.is_none() {
        w.generate();
    }
    let wanted: Vec<String> = [first, second]
        .into_iter()
        .filter(|d| !d.is_empty())
        .collect();
    let aggregates = match w.descriptor().kind {
        Some(Kind::Policy(p)) => p.input_aggregates,
        Some(Kind::Projector(p)) => p.input_aggregates,
        other => panic!("no event handler arm: {other:?}"),
    };
    assert_eq!(aggregates, wanted);
}

#[then(regex = r#"^its aggregate arm lists fact "([^"]+)" with emits "([^"]+)" alone$"#)]
fn fact_with_emits(w: &mut Generator, fact: String, event: String) {
    let aggregate = aggregate_arm_of(w);
    let found = (aggregate.facts.iter()).find(|f| f.type_name == full(&fact));
    let found = found.unwrap_or_else(|| panic!("no fact {fact} in {aggregate:?}"));
    assert_eq!(found.emits, [full(&event)]);
}

#[then(regex = r#"^events "([^"]+)" and "([^"]+)", each once$"#)]
fn events_each_once(w: &mut Generator, first: String, second: String) {
    let events = aggregate_arm_of(w).events;
    let named: Vec<&str> = events.iter().map(|e| e.type_name.as_str()).collect();
    assert_eq!(named, [full(&first), full(&second)]);
}
