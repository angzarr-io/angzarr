//! Thens about where a chain's commands went and what each stream holds:
//! an aggregate handling a command on a stream, the ids it carried, the events
//! it recorded, and a trigger dead-lettered for a policy's bug.

use angzarr_embedded::v1::{Cover, EventPage};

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

/// The deliveries to `aggregate` of `command`, by its business code here or
/// as its coordinator elsewhere was handed them.
fn deliveries(w: &mut Coordinator, aggregate: &str, command: &str) -> Vec<Delivered> {
    if let Some(remote) = w.remotes.get(aggregate) {
        let handed = remote.delivered().into_iter().map(Delivered::from);
        return handed.filter(|d| input(d) == command).collect();
    }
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
pub(crate) fn correlation(delivered: &Delivered) -> Option<angzarr_embedded::v1::Uuid> {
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
        r#"^"([\w-]+)"'s coordinator refuses it as a command it does not take, and "(\w+)"'s position does not pass the \w+ event$"#,
        |w, c| {
            refused_there(w, c.arg(0), c.arg(1));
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
        r#"^nothing is sent, and the \w+ event is dead-lettered with INTERNAL (\w+), naming (?:aggregate "([\w-]+)" and )?command_type (\w+), and an alert is raised$"#,
        |w, c| {
            let mut args = vec![("command_type", c.text(2))];
            if !c.text(1).is_empty() {
                args.push(("aggregate", c.text(1)));
            }
            answer_refused(w, c.text(0), &args);
            done()
        },
    ),
    then(
        r"^nothing of the answer is sent or recorded, the ReserveStock commands included$",
        |w, _| {
            nothing_delivered(w);
            done()
        },
    ),
    then(
        r#"^a dead letter holds the \w+ event, (?:INTERNAL (\w+) naming (?:(component|aggregate) "([\w-]+)")(?: and (?:(output_type|command_type) (\w+)|an empty output_type))?|the dead letter naming the fault), and an alert is raised$"#,
        |w, c| {
            let last = match c.text(3) {
                "" => ("output_type", ""),
                name => (name, c.text(4)),
            };
            match c.text(0) {
                "" => {
                    let unhandled = "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR";
                    let expects = "angzarr-embedded-fact-output-expects-sequence";
                    match malformed(w) {
                        Some(field) => {
                            let delete = "angzarr-embedded-malformed-delete";
                            answer_refused(w, delete, &[("field", field)]);
                        }
                        None => answer_refused(w, unhandled, &[("cause", expects)]),
                    }
                }
                reason if faulted(w, "without declaring") => {
                    let delete = ("output_type", "DeleteStreamRequest");
                    answer_refused(w, reason, &[(c.text(1), c.text(2)), delete]);
                }
                reason => answer_refused(w, reason, &[(c.text(1), c.text(2)), last]),
            }
            done()
        },
    ),
    then(
        r#"^the handler's position on order "([\w-]+)" (passes|does not pass) the (\w+) event(, and nothing is dead-lettered)?$"#,
        |w, c| {
            let name = w.policies.last().expect("a policy").name.clone();
            let at = sequence_of(w, c.text(0), c.text(2));
            let position = w.position(&name, &w.cover("order", c.text(0)));
            assert_eq!(position > at, c.text(1) == "passes", "at {position}");
            if !c.text(3).is_empty() {
                assert_eq!(w.letters(), []);
            }
            done()
        },
    ),
    then(
        r#"^"([\w-]+)" "([\w-]+)" is given that message once, and what it records for it carries that correlation$"#,
        |w, c| {
            given_once(w, c.text(0), c.text(1));
            done()
        },
    ),
    then(
        r"^the message's provenance is produced, naming the \w+ event at sequence (\d+) and the handler$",
        |w, c| {
            let def = w.policies.last().expect("a policy");
            let (name, to) = (def.name.clone(), def.output.clone());
            let message = the_message(w, &to);
            let produced = message.produced().expect("produced");
            assert_eq!(produced.component, name);
            let cause = produced.causation.expect("a causation");
            assert_eq!(cause.stream, Some(w.order()));
            assert_eq!(cause.sequence.map(|at| at.sequence), Some(c.arg(0)));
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

/// Every event persisted on any stream of `aggregate` since the first when.
fn persisted_in(w: &Coordinator, aggregate: &str) -> Vec<EventPage> {
    let covers = w.store_covers(aggregate);
    covers.iter().flat_map(|cover| w.persisted(cover)).collect()
}

/// The reason key the chain's failing step answered: what "that reason"
/// names. A reaction's failure is no caller's answer (decision 14.171):
/// the bus reports it, as its step answered it.
pub(crate) fn chain_reason(w: &Coordinator) -> String {
    let answer = crate::tests::answer::Answered::of_failed(&w.last_failed());
    answer.reason().expect("a reason").to_string()
}

/// A stream as a reason's `stream` arg names it (decision 14.65):
/// `aggregate/root`.
pub(crate) fn text(cover: &Cover) -> String {
    let root = cover
        .root
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_default();
    format!("{}/{root}", cover.aggregate)
}

/// Whether `value` is the arg a scenario names: a type by its bare name.
fn names(value: &str, wanted: &str) -> bool {
    value == wanted || value.rsplit(['.', '/']).next() == Some(wanted)
}

/// The trigger `name` stands at: its position
/// is at the event that caused its output, which is dead-lettered.
fn held_at_trigger(w: &Coordinator, name: &str) {
    let trigger = w.order();
    assert_eq!(w.position(name, &trigger), 0, "held at the trigger");
    let letters = w.letters();
    let [letter] = &letters[..] else {
        panic!("one letter: {letters:?}");
    };
    assert_eq!((letter.handler.as_str(), &letter.stream), (name, &trigger));
    assert_eq!(letter.event.plain_sequence(), 0);
}

/// `aggregate`'s coordinator, elsewhere, was handed the command and
/// answered it as one it does not take.
fn refused_there(w: &mut Coordinator, aggregate: String, name: String) {
    let handed = w.remotes[&aggregate].delivered();
    assert_eq!(handed.len(), 1, "{handed:?}");
    assert_eq!(chain_reason(w), "ANGZARR_REASON_UNKNOWN_COMMAND_TYPE");
    held_at_trigger(w, &name);
}

/// No aggregate but the source was delivered anything, and the source none
/// of the outputs a same-aggregate policy addresses to it, nor recorded one;
/// or, after a client's refused subscription, nothing was sent to it.
fn nothing_delivered(w: &mut Coordinator) {
    if w.subscribed.is_some() {
        return crate::tests::subscriptions::refused_delivered_nothing(w);
    }
    if w.reactors.declared() {
        return crate::tests::reactors::sent_nothing(w);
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

/// The one letter of an answer refused before any of it was sent: the
/// trigger's, tried once, with INTERNAL `reason` and `args`.
/// Whether the scenario's fault says `words`.
fn faulted(w: &Coordinator, words: &str) -> bool {
    w.row
        .get("fault")
        .is_some_and(|fault| fault.contains(words))
}

/// The field of a delete that the scenario's fault has wrong, if it is one.
fn malformed(w: &Coordinator) -> Option<&'static str> {
    let fields = [
        ("addressed to", "cover"),
        (
            "a delete of order \"order-2\" that states",
            "expected_sequence",
        ),
        ("to be waited for", "handlers"),
    ];
    let mut fields = fields.into_iter();
    fields.find_map(|(words, field)| faulted(w, words).then_some(field))
}

fn answer_refused(w: &mut Coordinator, reason: &str, args: &[(&str, &str)]) {
    let letters = w.letters();
    let [letter] = &letters[..] else {
        panic!("one letter: {letters:?}");
    };
    assert_eq!(letter.stream, w.order());
    assert_eq!(letter.failures, 1, "never retried: {letter:?}");
    let why = reason_of(letter).expect("a reason");
    assert_eq!(why.code, reason, "{letter:?}");
    let held: std::collections::BTreeMap<String, String> = why.flat_args().into_iter().collect();
    for (name, wanted) in args {
        let value = held
            .get(*name)
            .unwrap_or_else(|| panic!("{name}: {held:?}"));
        assert!(names(value, wanted), "{name}: {held:?}");
    }
    assert_eq!(
        w.last_failed().status,
        Some(angzarr_embedded::angzarr_proto::google::rpc::Code::Internal)
    );
    assert!(!w.alerts().is_empty(), "alerted");
    nothing_delivered(w);
}

/// Where order `order` holds its `event`.
pub(crate) fn sequence_of(w: &Coordinator, order: &str, event: &str) -> u64 {
    let pages = w.pages(&w.cover("order", order));
    let holds = |page: &&EventPage| {
        angzarr_embedded::angzarr_router::page_event(page).is_some_and(|any| bare(any) == event)
    };
    let page = pages.iter().find(holds).expect("the event recorded");
    page.plain_sequence()
}

/// The one message `aggregate` was handed because of an event.
fn the_message(w: &mut Coordinator, aggregate: &str) -> Delivered {
    let delivered = w.business(aggregate).delivered();
    let sent: Vec<Delivered> = (delivered.into_iter())
        .filter(|delivered| delivered.causation().is_some())
        .collect();
    let [one] = &sent[..] else {
        panic!("one message: {sent:?}");
    };
    one.clone()
}

/// `aggregate`'s stream `name` was handed the one message, in the trigger's
/// correlation, and recorded one event for it in that correlation.
fn given_once(w: &mut Coordinator, aggregate: &str, name: &str) {
    let message = the_message(w, aggregate);
    let cover = w.cover(aggregate, name);
    assert_eq!(message.cover(), Some(cover.clone()));
    let trigger = w.persisted(&w.order());
    let correlated = trigger[0]
        .meta
        .as_ref()
        .map(|meta| meta.correlation_id.clone());
    assert_eq!(correlation(&message), correlated.clone().flatten());
    let event = recorded(&input(&message)).to_string();
    let of_message: Vec<EventPage> = (w.persisted(&cover).into_iter())
        .filter(|page| {
            angzarr_embedded::angzarr_router::page_event(page).is_some_and(|any| bare(any) == event)
        })
        .collect();
    let [page] = &of_message[..] else {
        panic!("one event: {of_message:?}");
    };
    let kept = page.meta.as_ref().map(|meta| meta.correlation_id.clone());
    assert_eq!(kept, correlated);
}
