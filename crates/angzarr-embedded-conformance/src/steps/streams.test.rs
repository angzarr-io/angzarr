//! Thens about where a chain's commands went and what each stream holds:
//! an aggregate handling a command on a stream, the ids it carried, the events
//! it recorded, and a trigger dead-lettered for a policy's bug.

use angzarr_embedded::v1::angzarr_dead_letter::Payload;
use angzarr_embedded::v1::{AngzarrDeadLetter, Cover, EventPage};

use crate::tests::bind::{done, then, Binding, Captures as _};
use crate::tests::business::{recorded, Delivered};
use crate::tests::outcomes::reason_of;
use crate::tests::policy::bare;
use crate::tests::world::{root, Coordinator};

/// The type name of a delivery's input.
fn input(delivered: &Delivered) -> String {
    delivered.payload().map(|p| bare(&p)).unwrap_or_default()
}

/// A delivery's stream.
fn stream(delivered: &Delivered) -> Cover {
    delivered.cover().unwrap_or_default()
}

/// The deliveries to `aggregate` of `command`.
fn deliveries(w: &mut Coordinator, aggregate: &str, command: &str) -> Vec<Delivered> {
    w.business(aggregate)
        .delivered()
        .into_iter()
        .filter(|d| input(d) == command)
        .collect()
}

/// The one delivery to `aggregate` of `command` on root `name`.
fn delivery_on(w: &mut Coordinator, aggregate: &str, command: &str, name: &str) -> Delivered {
    let on = deliveries(w, aggregate, command);
    let at: Vec<_> = on
        .iter()
        .filter(|d| stream(d).root == Some(root(name)))
        .collect();
    assert_eq!(at.len(), 1, "{command} on {aggregate} {name}: {on:?}");
    at[0].clone()
}

/// A delivery's correlation id.
fn correlation(delivered: &Delivered) -> Option<angzarr_embedded::v1::Uuid> {
    match delivered.input()? {
        angzarr_embedded::Input::Command(book) => book.page?.correlation_id,
        angzarr_embedded::Input::Fact(book) => book.page?.correlation_id,
    }
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    then(
        r#"^"([\w-]+)" "([^"]+)" handles (\w+)(?: with correlation_id "([^"]+)")?$"#,
        |w, c| {
            aggregate_handles(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^the (\w+) command carries correlation_id "([^"]+)"$"#,
        |w, c| {
            command_carries(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^the events (?:it records|"(\w+)" records) carry correlation_id "([^"]+)"$"#,
        |w, c| {
            events_carry(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^the (\w+) events carry correlation_id "([^"]+)"$"#,
        |w, c| {
            input_events_carry(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^nothing is appended to stream "([\w-]+)" root "([^"]+)"$"#,
        |w, c| {
            nothing_appended(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^the (?:\w+ command|policy's answer) (?:is refused|fails) INTERNAL with reason (\w+)((?:,.*)?)$"#,
        |w, c| {
            policy_bug(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^(?:it|the \w+ trigger) is dead-lettered(?: with (?:reason (\w+)|(that reason)))?(?: as rejected_events)?(?: with (that reason|the destination's reason))?(?:, retry_count 0)?,? and an alert is raised$",
        |w, c| {
            trigger_dead_lettered(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^(?:nothing is delivered|nothing is sent|neither command is delivered)(?: and nothing is appended to stream .*)?$",
        |w, _| {
            nothing_delivered(w);
            done()
        },
    ),
    then(
        r#"^(nothing is (?:delivered|sent), )?no root is filled in(?: for it)?, and nothing is appended to any "([\w-]+)" stream$"#,
        |w, c| {
            no_root_filled(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^nothing is (?:delivered|sent) to any other aggregate$",
        |w, _| {
            nothing_elsewhere(w);
            done()
        },
    ),
    then(r#"^"([\w-]+)" handles two (\w+) commands$"#, |w, c| {
        handles_two(w, c.arg(0), c.arg(1));
        done()
    }),
    then(
        r#"^one names the (\w+) event of (\w+) "([\w-]+)" as its causation and the other the (\w+) event of (\w+) "([\w-]+)"$"#,
        |w, c| {
            caused_one_each(
                w,
                c.arg(0),
                c.arg(1),
                c.arg(2),
                c.arg(3),
                c.arg(4),
                c.arg(5),
            );
            done()
        },
    ),
];

fn aggregate_handles(
    w: &mut Coordinator,
    aggregate: String,
    name: String,
    command: String,
    correlated: String,
) {
    let delivered = delivery_on(w, &aggregate, &command, &name);
    if !correlated.is_empty() {
        assert_eq!(correlation(&delivered), Some(root(&correlated)));
    }
}

fn command_carries(w: &mut Coordinator, command: String, correlated: String) {
    let aggregates: Vec<String> = w.aggregates.keys().cloned().collect();
    let all: Vec<_> = aggregates
        .iter()
        .flat_map(|d| deliveries(w, d, &command))
        .collect();
    assert!(!all.is_empty(), "{command} delivered");
    assert!(
        all.iter()
            .all(|d| correlation(d) == Some(root(&correlated))),
        "{all:?}"
    );
}

/// Every event persisted on any stream of `aggregate` since the first when.
fn persisted_in(w: &Coordinator, aggregate: &str) -> Vec<EventPage> {
    let covers = w.store_covers(aggregate);
    covers.iter().flat_map(|cover| w.persisted(cover)).collect()
}

fn assert_correlated(pages: &[EventPage], correlated: &str) {
    assert!(!pages.is_empty(), "events recorded");
    for page in pages {
        let meta = page.meta.as_ref().expect("stamped");
        assert_eq!(meta.correlation_id, Some(root(correlated)), "{page:?}");
    }
}

fn events_carry(w: &mut Coordinator, component: String, correlated: String) {
    let aggregate = match component.is_empty() {
        true => w.policies.last().expect("a policy").output.clone(),
        false => w.aggregate_of(&component),
    };
    assert_correlated(&persisted_in(w, &aggregate), &correlated);
}

fn input_events_carry(w: &mut Coordinator, input: String, correlated: String) {
    let event = recorded(&input).to_string();
    let aggregates: Vec<String> = w.aggregates.keys().cloned().collect();
    let pages: Vec<EventPage> = aggregates
        .iter()
        .flat_map(|d| persisted_in(w, d))
        .filter(|p| {
            angzarr_embedded::angzarr_router::page_event(p).is_some_and(|a| bare(a) == event)
        })
        .collect();
    assert_correlated(&pages, &correlated);
}

fn nothing_appended(w: &mut Coordinator, aggregate: String, name: String) {
    let cover = w.cover(&aggregate, &name);
    assert!(w.persisted(&cover).is_empty(), "{:?}", w.persisted(&cover));
}

/// Every dead letter the log was told of with the reason `reason`.
fn letters_of(w: &Coordinator, reason: &str) -> Vec<AngzarrDeadLetter> {
    w.log
        .letters()
        .into_iter()
        .filter(|l| reason_of(l).is_some_and(|r| r.code == reason))
        .collect()
}

/// The reason key the chain's failing step answered: what "that reason"
/// names.
pub(crate) fn chain_reason(w: &Coordinator) -> String {
    let (_, result) = w.handled.last().expect("an input was handled");
    let Err(angzarr_embedded::Failure::Downstream(downstream)) = result else {
        panic!("a failure down the chain, not {result:?}");
    };
    let answer = crate::tests::answer::Answered::of_step(&downstream.error);
    answer.reason().expect("a reason").to_string()
}

/// A stream as a reason's `stream` arg names it (decision 14.65):
/// `aggregate/root`, then `@edition` outside the main timeline.
pub(crate) fn text(cover: &Cover) -> String {
    let root = cover
        .root
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_default();
    match &cover.edition {
        Some(edition) => format!("{}/{root}@{edition}", cover.aggregate),
        None => format!("{}/{root}", cover.aggregate),
    }
}

/// Whether `value` is the arg a scenario names: a type by its bare name.
fn names(value: &str, wanted: &str) -> bool {
    value == wanted || value.rsplit(['.', '/']).next() == Some(wanted)
}

fn policy_bug(w: &mut Coordinator, reason: String, naming: String) {
    let letters = letters_of(w, &reason);
    assert_eq!(
        letters.len(),
        1,
        "one dead letter of {reason}: {:?}",
        w.log.letters()
    );
    let args: std::collections::BTreeMap<String, String> = reason_of(&letters[0])
        .expect("a reason")
        .flat_args()
        .into_iter()
        .collect();
    let mut wanted = crate::tests::outcomes::named(&naming);
    let word = |after: &str| {
        let at = naming.find(after)? + after.len();
        naming[at..]
            .split([',', ' '])
            .find(|w| !w.is_empty())
            .map(str::to_string)
    };
    if let Some(command_type) = word("command type ").or_else(|| word("command_type ")) {
        wanted.insert("command_type".to_string(), command_type);
    }
    if let Some(output_type) = word("output_type ") {
        wanted.insert("output_type".to_string(), output_type);
    }
    if let Some(field) = word("with field ") {
        wanted.insert("field".to_string(), field);
    }
    // `stream order "order-1"`: the stream as the arg names it.
    if let Some(aggregate) = word("stream ").filter(|w| wanted.contains_key(w)) {
        let root = wanted.remove(&aggregate).unwrap_or_default();
        wanted.insert("stream".to_string(), text(&w.cover(&aggregate, &root)));
    }
    if naming.contains("the trigger's stream") {
        let Some(Payload::RejectedEvents(trigger)) = &letters[0].payload else {
            panic!("the trigger dead-lettered: {:?}", letters[0]);
        };
        let cover = trigger.cover.clone().expect("the trigger's stream");
        wanted.insert("stream".to_string(), text(&cover));
    }
    for (name, value) in wanted {
        let given = args
            .get(&name)
            .unwrap_or_else(|| panic!("no {name} in {args:?}"));
        assert!(names(given, &value), "{name}: {given} is not {value}");
    }
}

fn trigger_dead_lettered(w: &mut Coordinator, reason: String, that: String, after: String) {
    // "That reason", "the destination's": the one the chain failed with.
    let reason = match (that + &after).is_empty() {
        true => reason,
        false => chain_reason(w),
    };
    let letters = match reason.is_empty() {
        true => w.log.letters(),
        false => letters_of(w, &reason),
    };
    assert!(!letters.is_empty(), "dead-lettered");
    assert!(!w.alerts().is_empty(), "alerted");
    if !reason.is_empty() {
        assert!(
            letters
                .iter()
                .all(|l| matches!(l.payload, Some(Payload::RejectedEvents(_)))),
            "{letters:?}"
        );
    }
}

/// No aggregate but the source was delivered anything, and the source none
/// of the outputs a same-aggregate policy addresses to it, nor recorded one;
/// or, after a client's refused subscription, nothing was sent to it.
fn nothing_delivered(w: &mut Coordinator) {
    if w.subscribed.is_some() {
        return crate::tests::subscriptions::refused_delivered_nothing(w);
    }
    let def = w.policies.last().expect("a policy");
    let source = def.inputs[0].clone();
    let outputs: Vec<String> = crate::tests::policy::locked(&def.script)
        .reactions
        .iter()
        .filter(|r| r.aggregate == source)
        .map(|r| r.command.clone())
        .collect();
    for output in &outputs {
        assert!(
            deliveries(w, &source, output).is_empty(),
            "{output} delivered"
        );
        let kept = recorded(output).to_string();
        assert!(
            !persisted_in(w, &source)
                .iter()
                .any(|p| angzarr_embedded::angzarr_router::page_event(p)
                    .is_some_and(|a| bare(a) == kept)),
            "{kept} recorded on {source}"
        );
    }
    let others: Vec<String> = w
        .aggregates
        .keys()
        .filter(|d| **d != source)
        .cloned()
        .collect();
    for aggregate in others {
        assert!(
            w.business(&aggregate).delivered().is_empty(),
            "{aggregate} was delivered to"
        );
        assert!(
            persisted_in(w, &aggregate).is_empty(),
            "{aggregate} recorded"
        );
    }
}

fn no_root_filled(w: &mut Coordinator, delivered: String, aggregate: String) {
    if !delivered.is_empty() {
        nothing_delivered(w);
    }
    assert!(w.business(&aggregate).delivered().is_empty());
    assert!(persisted_in(w, &aggregate).is_empty());
}

fn nothing_elsewhere(w: &mut Coordinator) {
    let source = w.policies.last().expect("a policy").inputs[0].clone();
    let output = w.policies.last().expect("a policy").output.clone();
    for (name, remote) in &w.remotes {
        if *name != output {
            assert!(remote.delivered().is_empty(), "{name}");
        }
    }
    let locals: Vec<String> = w
        .aggregates
        .keys()
        .filter(|d| **d != source)
        .cloned()
        .collect();
    for aggregate in locals {
        if !w.remotes.contains_key(&aggregate) {
            assert!(w.business(&aggregate).delivered().is_empty(), "{aggregate}");
        }
    }
}

fn handles_two(w: &mut Coordinator, aggregate: String, command: String) {
    let handled = deliveries(w, &aggregate, &command);
    assert_eq!(handled.len(), 2, "{handled:?}");
}

/// Each output names its own trigger (C-0994): of the two commands the
/// policy's destination handled, one was caused by the first stream's
/// event, the other by the second's, whichever source it came from.
fn caused_one_each(
    w: &mut Coordinator,
    first: String,
    first_aggregate: String,
    first_root: String,
    second: String,
    second_aggregate: String,
    second_root: String,
) {
    let def = w.policies.last().expect("a policy");
    let destination = def.output.clone();
    let mut causes: Vec<Cover> = (w.business(&destination).delivered().iter())
        .filter_map(Delivered::causation)
        .filter_map(|cause| cause.stream)
        .collect();
    causes.sort_by_key(|cover| cover.aggregate.clone());
    let mut wanted = [
        w.cover(&first_aggregate, &first_root),
        w.cover(&second_aggregate, &second_root),
    ];
    wanted.sort_by_key(|cover| cover.aggregate.clone());
    assert_eq!(causes, wanted, "caused by {first} and {second}");
}
