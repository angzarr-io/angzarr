//! Whens running the generator, and thens on what it made or why it
//! refused. "The protos are linted" is `angzarr lint app`'s reading of
//! them (`angzarr_codegen::warnings`): a declaration the contract forbids
//! refused, its exit status non-zero, and its warnings, which leave the
//! status 0; the tier's warning labels (`ANZ100`) are the crate's codes
//! ([`coded`]). Generating the component's descriptor is the `descriptors`
//! the build writes.

use angzarr_codegen::{CodegenError, MarkupError, Warning};
use angzarr_proto::v1::component_descriptor::Kind;
use coded_diagnostic::Diagnostic as _;
use cucumber::{then, when};

use crate::protos::full;
use crate::world::Generator;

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

/// The cli's warning for the condition the tier labels `label` (`ANZ100`),
/// by its variant.
fn coded(label: &str) -> fn(&Warning) -> bool {
    match label {
        "ANZ100" => |w| matches!(w, Warning::UnappliedEmit { .. }),
        "ANZ101" => |w| matches!(w, Warning::UnownedTarget { .. }),
        "ANZ102" => |w| matches!(w, Warning::UnproducedSource { .. }),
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

#[then(regex = r#"^lint reports warning (ANZ\d+) naming (?:command )?"([^"]+)"(.*)$"#)]
fn warning_naming(w: &mut Generator, label: String, name: String, rest: String) {
    assert_warned(w, coded(&label), &name, &rest);
}

#[then(regex = r#"^lint reports a warning naming "([^"]+)" and its empty starting_types$"#)]
fn warning_starting_types(w: &mut Generator, name: String) {
    assert_warned(
        w,
        |w| matches!(w, Warning::NoStartingInput { .. }),
        &name,
        "",
    );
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
                crate::world::component_name_of(n)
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

/// The one-sided pair's error carries the declaration to add, exactly.
#[then(regex = r#"^the error gives the declaration to add to "([^"]+)": (option .+;)$"#)]
fn gives_declaration(w: &mut Generator, other: String, declaration: String) {
    match w.refused() {
        CodegenError::Markup(MarkupError::CommutingOneSided {
            other: o,
            declaration: d,
            ..
        }) => {
            assert_eq!(*o, full(&other));
            assert_eq!(*d, declaration);
        }
        error => panic!("{error:?} is not a one-sided pair"),
    }
}

#[then("lint exits with a non-zero status")]
fn non_zero(w: &mut Generator) {
    let _ = w.refused();
}

#[then(regex = r#"^lint reports an error naming "([^"]+)"(.*)$"#)]
fn error_naming(w: &mut Generator, name: String, rest: String) {
    let named = w.named(&name);
    let error = w.refused();
    assert!(
        names(error, &named) || names(error, &name),
        "{error:?} names no {name}"
    );
    for quoted in rest.split('"').skip(1).step_by(2) {
        let named = w.named(quoted);
        assert!(
            names(error, &named) || names(error, quoted),
            "{error:?} names no {quoted}"
        );
    }
    // The error is the one the scenario describes, not another that names
    // the same declaration.
    let why = |is: fn(&MarkupError) -> bool| matches!(error, CodegenError::Markup(m) if is(m));
    let expected = if rest.contains("and the component_name") {
        Some(why(|m| matches!(m, MarkupError::DuplicateName { .. })))
    } else if rest.contains("its component_name") {
        Some(why(|m| matches!(m, MarkupError::ComponentName { .. })))
    } else if rest.contains("its missing output_aggregate") {
        Some(why(|m| matches!(m, MarkupError::NoOutputAggregate { .. })))
    } else if rest.contains("unresolved refuses type") {
        Some(why(|m| matches!(m, MarkupError::UnknownRefusal { .. })))
    } else if rest.contains("its refuses type") {
        Some(why(|m| matches!(m, MarkupError::ForeignRefusal { .. })))
    } else if rest.contains("its aggregate's package") {
        Some(why(|m| {
            matches!(
                m,
                MarkupError::ForeignInput { .. } | MarkupError::ForeignRefusal { .. }
            )
        }))
    } else if rest.contains(": it names no event") {
        Some(why(|m| matches!(m, MarkupError::NoEvent { .. })))
    } else if rest.contains(": it has no owner") {
        Some(why(|m| matches!(m, MarkupError::EventWithoutSource { .. })))
    } else if rest.contains("its sends entry") {
        Some(why(|m| matches!(m, MarkupError::SendsNotInput { .. })))
    } else if rest.contains("its commuting event") {
        Some(why(|m| matches!(m, MarkupError::CommutingNotOwn { .. })))
    } else if rest.contains("declared on one side only") {
        Some(why(|m| matches!(m, MarkupError::CommutingOneSided { .. })))
    } else if rest.contains("conflict modes are an aggregate's") {
        Some(why(|m| {
            matches!(m, MarkupError::CommutesOnProcessManager { .. })
        }))
    } else if rest.contains("the override on its entry") {
        Some(why(|m| matches!(m, MarkupError::OverrideOnOwned { .. })))
    } else if rest.contains("its two stateful consumers") {
        Some(why(|m| matches!(m, MarkupError::EventFoldedTwice { .. })))
    } else if rest.contains("its starting type") {
        Some(why(|m| {
            matches!(m, MarkupError::StartingTypeNotHandled { .. })
        }))
    } else if rest.contains("a process manager takes no") {
        Some(why(|m| {
            matches!(m, MarkupError::InputToProcessManager { .. })
        }))
    } else if rest.contains("both its options") {
        Some(why(|m| matches!(m, MarkupError::CommandAndFact { .. })))
    } else {
        None
    };
    assert_ne!(expected, Some(false), "{error:?} is not the error of{rest}");
}

#[then(regex = r#"^lint reports no error naming "([^"]+)"$"#)]
fn no_error_naming(w: &mut Generator, name: String) {
    if let Some(Err(error)) = &w.outcome {
        assert!(!names(error, &name), "{error:?} names {name}");
    }
}

#[then(
    regex = r#"^generation warns that consumer "([^"]+)" of "([^"]+)" is outside this generation and was skipped$"#
)]
fn warns_skipped(w: &mut Generator, consumer: String, event: String) {
    let _ = w.generated();
    let found = w.warnings.iter().any(|warning| {
        matches!(warning, Warning::ConsumerSkipped { .. })
            && warns_of(warning, &consumer)
            && warns_of(warning, &event)
    });
    assert!(found, "no warning of {consumer}: {:?}", w.warnings);
}

#[then("no handler is generated for that entry")]
fn no_handler(w: &mut Generator) {
    // The consumer is no component of the generation: nothing is made for
    // it (the Rust handlers themselves are the output generators').
    let made = &w.generated().descriptors;
    assert!(made.iter().all(|d| !d.component.contains("ShippingPolicy")));
}

#[then("generation exits with status 0")]
fn generation_zero(w: &mut Generator) {
    let _ = w.generated();
}

#[then(regex = r#"^lint reports no error for "([^"]+)"$"#)]
fn no_error(w: &mut Generator, _name: String) {
    let _ = w.generated();
}

#[then(regex = r#"^the descriptor carries rules version "([^"]+)"$"#)]
fn rules_version(w: &mut Generator, version: String) {
    assert_eq!(w.descriptor().rules_version, version);
}

#[then(regex = r#"^its aggregate arm carries aggregate "([\w-]+)" and state type_name "([^"]+)"$"#)]
fn aggregate_arm(w: &mut Generator, name: String, state: String) {
    let Some(Kind::Aggregate(aggregate)) = w.descriptor().kind else {
        panic!("no aggregate arm");
    };
    assert_eq!(aggregate.aggregate, name);
    assert_eq!(aggregate.state.map(|s| s.type_name), Some(state));
}

/// The name of the arm `kind` is.
fn arm(kind: &Option<Kind>) -> &'static str {
    match kind {
        Some(Kind::Aggregate(_)) => "aggregate",
        Some(Kind::ProcessManager(_)) => "process_manager",
        Some(Kind::Policy(_)) => "policy",
        Some(Kind::Projector(_)) => "projector",
        Some(Kind::Upcaster(_)) => "upcaster",
        None => "none",
    }
}

#[then("the descriptor has no aggregate, process_manager or projector arm")]
fn only_policy(w: &mut Generator) {
    assert_eq!(arm(&w.descriptor().kind), "policy");
}

#[then(regex = r#"^the descriptor's (\w+) arm is set, carrying (.+)$"#)]
fn arm_is_set(w: &mut Generator, wanted: String, carrying: String) {
    let kind = w.descriptor().kind;
    assert_eq!(arm(&kind), wanted);
    let carried = match kind {
        Some(Kind::Aggregate(a)) => !a.aggregate.is_empty() && a.state.is_some(),
        Some(Kind::ProcessManager(p)) => {
            !p.aggregate.is_empty()
                && p.state.is_some()
                && (!carrying.contains("input_aggregates") || !p.input_aggregates.is_empty())
        }
        Some(Kind::Projector(_)) => carrying == "input_aggregates only",
        other => panic!("{other:?}"),
    };
    assert!(carried, "{wanted} does not carry {carrying}");
}

#[then("no other kind arm is set")]
fn no_other_arm(_w: &mut Generator) {
    // The kind is a oneof: the arm asserted is the only one.
}

#[then(
    regex = r#"^(?:its|the descriptor's) process_manager arm (?:carries|names) aggregate "([\w-]+)"$"#
)]
fn pm_aggregate(w: &mut Generator, aggregate: String) {
    assert_eq!(pm(w).aggregate, aggregate);
}

/// A process manager's own aggregate and the sources derived from the
/// events it handles (C-1034).
#[then(
    regex = r#"^its process_manager arm carries aggregate "([\w-]+)" and input_aggregates "([\w-]+)"$"#
)]
fn pm_aggregate_and_sources(w: &mut Generator, aggregate: String, source: String) {
    let pm = pm(w);
    assert_eq!(pm.aggregate, aggregate);
    assert_eq!(pm.input_aggregates, [source]);
}

/// A process manager's descriptor lists the events it folds, its own, and
/// never one it handles (C-1034).
#[then(regex = r#"^its events are "([^"]+)", the events it folds, and not "([^"]+)"$"#)]
fn pm_events(w: &mut Generator, folded: String, handled: String) {
    let events = pm(w).events;
    assert_eq!(events, [full(&folded)]);
    assert!(!events.contains(&full(&handled)));
}

/// What a process manager's descriptor says it sends (C-1034).
#[then(regex = r#"^its sends are "([^"]+)"$"#)]
fn pm_sends(w: &mut Generator, sends: String) {
    assert_eq!(pm(w).sends, [full(&sends)]);
}

#[then(regex = r#"^it names aggregate "([\w-]+)"$"#)]
fn it_names_aggregate(w: &mut Generator, aggregate: String) {
    assert_eq!(pm(w).aggregate, aggregate);
}

fn pm(w: &Generator) -> angzarr_proto::v1::ProcessManagerDescriptor {
    let Some(Kind::ProcessManager(pm)) = w.descriptor().kind else {
        panic!("no process_manager arm");
    };
    pm
}

#[then(regex = r#"^its state type_name is "([^"]+)"$"#)]
fn pm_state(w: &mut Generator, state: String) {
    assert_eq!(pm(w).state.map(|s| s.type_name), Some(full(&state)));
}

#[then(regex = r#"^its starting_types are "([^"]+)", a name with no type URL prefix$"#)]
fn pm_starting_types(w: &mut Generator, wanted: String) {
    let starting = pm(w).starting_types;
    assert_eq!(starting, [full(&wanted)]);
    assert!(starting.iter().all(|t| !t.starts_with('/')));
}

#[then(regex = r#"^the descriptor's process_manager arm lists starting type "([^"]+)" only$"#)]
fn pm_lists_only(w: &mut Generator, wanted: String) {
    assert_eq!(pm(w).starting_types, [full(&wanted)]);
}

#[then(regex = r#"^the PM's descriptor lists "([^"]+)" among its starting types$"#)]
fn pm_lists(w: &mut Generator, wanted: String) {
    let starting = pm(w).starting_types;
    assert!(starting.contains(&full(&wanted)), "{starting:?}");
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
    regex = r#"^the descriptor's policy arm carries input_aggregates "([\w-]+)" and "([\w-]+)", output_aggregate "([\w-]+)" and sends "([^"]+)"$"#
)]
fn policy_arm_carries(
    w: &mut Generator,
    first: String,
    second: String,
    output: String,
    sends: String,
) {
    let policy = policy_arm(w);
    assert_eq!(policy.input_aggregates, [first, second]);
    assert_eq!(policy.output_aggregate, output);
    assert_eq!(policy.sends, [full(&sends)]);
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
        Some(Kind::ProcessManager(p)) => p.input_aggregates,
        Some(Kind::Projector(p)) => p.input_aggregates,
        other => panic!("no event handler arm: {other:?}"),
    };
    assert_eq!(aggregates, wanted);
}
