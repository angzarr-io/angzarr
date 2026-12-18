//! Givens and thens about a policy's outputs (policy_facts.feature,
//! policy_addressing.feature): what its destination recorded of them, the
//! identity the kernel stamped on each, what a destination refused as the
//! policy's bad output, and what became of the trigger.

use std::collections::BTreeMap;

use angzarr_embedded::angzarr_ports::{EventStore as _, StreamRef};
use angzarr_embedded::angzarr_router::error::{CodedError, GrpcCode};
use angzarr_embedded::ids::reaction_id;
use angzarr_embedded::testing::Ready as _;
use angzarr_embedded::v1::angzarr_dead_letter::Payload;
use angzarr_embedded::v1::{
    command_page, event_meta, fact_cause, fact_page, AngzarrDeadLetter, ComponentKind, EventPage,
    EventRef, Produced, Sequence, Uuid,
};
use angzarr_embedded::Input;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{recorded, Delivered, Refusal, Rule};
use crate::tests::outcomes::reason_of;
use crate::tests::policies::{arm_of, quoted, reaction, reacts, Address, Header};
use crate::tests::policy::{bare, locked, Root};
use crate::tests::world::{cause_of, origin_of, root, Coordinator};

/// The input a delivery carried, with its causation when a component
/// produced it.
fn page(delivered: &Delivered) -> (Input, Option<EventRef>) {
    (delivered.input().expect("an input"), delivered.causation())
}

/// An input's payload type, by bare name, and whether it is a fact.
fn input(input: &Input) -> (String, bool) {
    let name = input.payload().map(bare).unwrap_or_default();
    (name, matches!(input, Input::Fact(_)))
}

/// An input's id: a command's command id, a fact's fact id.
fn id_of(input: &Input) -> Option<Uuid> {
    match input {
        Input::Command(book) => book.page.as_ref()?.command_id.clone(),
        Input::Fact(book) => book.page.as_ref()?.fact_id.clone(),
    }
}

/// The one delivery to `aggregate`'s business since the first when that is a
/// fact (`fact`) or a command of type `name` (any type, `name` empty).
fn delivered(
    w: &mut Coordinator,
    aggregate: &str,
    name: &str,
    fact: bool,
) -> (Input, Option<EventRef>) {
    let found: Vec<(Input, Option<EventRef>)> = w
        .business(aggregate)
        .delivered()
        .iter()
        .map(page)
        .filter(|(p, _)| {
            let (kind, is_fact) = input(p);
            is_fact == fact && (name.is_empty() || kind == name)
        })
        .collect();
    assert_eq!(
        found.len(),
        1,
        "one delivery to {aggregate} of {name}: {found:?}"
    );
    found[0].clone()
}

/// The trigger the order stream `order`'s event of type `event` is: its
/// stream and its sequence.
fn trigger(w: &Coordinator, order: &str, event: &str) -> EventRef {
    let cover = w.cover("order", order);
    let sequence = w
        .pages(&cover)
        .iter()
        .find(|p| angzarr_embedded::angzarr_router::page_event(p).is_some_and(|a| bare(a) == event))
        .map(|p| p.sequence)
        .unwrap_or_else(|| panic!("an {event} on order {order}"));
    EventRef {
        stream: Some(cover),
        sequence,
    }
}

/// The page of `cover` recording an input of type `name`.
fn recording(w: &Coordinator, aggregate: &str, name: &str, of: &str) -> EventPage {
    let cover = w.cover(aggregate, name);
    w.pages(&cover)
        .into_iter()
        .find(|p| {
            angzarr_embedded::angzarr_router::page_event(p).is_some_and(|a| bare(a) == recorded(of))
        })
        .unwrap_or_else(|| panic!("{of} recorded on {aggregate} {name}"))
}

fn letters(w: &Coordinator) -> Vec<AngzarrDeadLetter> {
    w.log.letters()
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    then(
        r#"^"([\w-]+)" "([^"]+)" records the (\w+) fact$"#,
        |w, c| {
            records_the_fact(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^the (?:fact's fact_id|(\w+) command's command_id) is the reaction id of that (\w+) event, the policy "(\w+)" and index (\d+)$"#,
        |w, c| {
            reaction_id_of(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^the events it records carry the fact cause with that fact_id and the produced provenance naming that (\w+) event and "(\w+)"$"#,
        |w, c| {
            fact_cause(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^a policy ("\w+" translating from "[\w-]+" to "[\w-]+") whose business code answers an (\w+) event with an? (\w+) (command|fact) for ("[\w-]+" "[^"]+")$"#,
        |w, c| {
            answers_one(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    given(
        r#"^"([\w-]+)"'s coordinator rejects the (\w+) fact INVALID_ARGUMENT as malformed$"#,
        |w, c| {
            rejects_malformed(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the policy's step fails as a bug in the policy, and the fact is not sent again$",
        |w, _| {
            fails_as_policy_bug(w);
            done()
        },
    ),
    then(r"^no dead letter holds the (\w+) fact$", |w, c| {
        no_letter_holds(w, c.arg(0));
        done()
    }),
    then(
        r#"^the policy "(\w+)"'s position on order "[\w-]+" follows its failure setting$"#,
        |w, c| {
            order_position_follows(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^"([\w-]+)"'s router answers the (\w+) (?:fact|command) INTERNAL with reason (\w+)$"#,
        |w, c| {
            router_answers(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^both commands are addressed to aggregate "([\w-]+)", roots "([^"]+)" and "([^"]+)", on the main timeline$"#,
        |w, c| {
            both_addressed(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^the sent (?:CommandBook|reference book)'s (cover|command_id|fact_id|correlation_id|produced causation|produced component|provenance) is (.+)$"#,
        |w, c| {
            sent_field(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^a policy ("\w+" translating from "[\w-]+" to "[\w-]+") whose business code answers an (\w+) event with an? (\w+) command for ("[\w-]+" "[^"]+") whose cause is (unset|sequence \d+)$"#,
        |w, c| {
            answers_miscaused(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    then(r#"^nothing is sent to "([\w-]+)"(?: "[^"]+")?$"#, |w, c| {
        nothing_sent_to(w, c.arg(0));
        done()
    }),
    given(
        r#"^"([\w-]+)"'s business process answers every (\w+) fact with an event its emits does not list$"#,
        |w, c| {
            answers_with_undeclared(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the policy sends the fact again under its retry policy, up to the configured cap$",
        |w, _| {
            sent_again_up_to_the_cap(w);
            done()
        },
    ),
    then(
        r#"^at the cap a dead letter is published to "angzarr\.dlq\.([\w-]+)", holding the (\w+) fact as rejected_fact with its fact_id and provenance as sent$"#,
        |w, c| {
            parked_as_sent(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^its reason is (\w+) as last answered, its retry_count the retries made, and its source_component "([\w-]+)", an aggregate$"#,
        |w, c| {
            parked_why(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^an alert is raised$", |w, _| {
        alerted(w);
        done()
    }),
    given(
        r#"^order "([\w-]+)" records (\w+) and then (\w+)$"#,
        |w, c| Box::pin(async move { records_two(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    when(r"^the (\w+) fact is dead-lettered at the cap$", |w, c| {
        parked_at_the_cap(w, c.arg(0));
        done()
    }),
    then(
        r#"^the policy "(\w+)"'s position on order "[\w-]+" passes the (\w+) event$"#,
        |w, c| {
            passes_the_trigger(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^the policy is handed the (\w+) event$", |w, c| {
        handed(w, c.arg(0));
        done()
    }),
    then(r"^the (\w+) event is not dead-lettered$", |w, c| {
        trigger_not_lettered(w, c.arg(0));
        done()
    }),
];

fn records_the_fact(w: &mut Coordinator, aggregate: String, name: String, fact: String) {
    let (delivered, _) = delivered(w, &aggregate, &fact, true);
    let page = recording(w, &aggregate, &name, &fact);
    let meta = page.meta.expect("stamped");
    let (cause, origin) = cause_of(&meta);
    assert_eq!(origin, origin_of(&delivered), "the fact's origin");
    assert_eq!(cause, id_of(&delivered), "its causation");
}

fn reaction_id_of(w: &mut Coordinator, command: String, event: String, policy: String, index: u32) {
    let output = w.policies.last().expect("a policy").output.clone();
    let (delivered, causation) = delivered(w, &output, &command, command.is_empty());
    let trigger = trigger(w, "order-1", &event);
    let derived = reaction_id(&trigger, &policy, index).expect("a reaction id");
    assert_eq!(id_of(&delivered), Some(derived));
    assert_eq!(causation, Some(trigger), "its causation");
}

fn fact_cause(w: &mut Coordinator, event: String, policy: String) {
    let output = w.policies.last().expect("a policy").output.clone();
    let (delivered, _) = delivered(w, &output, "", true);
    let id = id_of(&delivered).expect("an id");
    let trigger = trigger(w, "order-1", &event);
    let cover = w
        .store_covers(&output)
        .into_iter()
        .find(|c| !w.persisted(c).is_empty())
        .expect("a stream it recorded on");
    for page in w.persisted(&cover) {
        let meta = page.meta.expect("stamped");
        let Some(event_meta::Causation::Fact(cause)) = meta.causation else {
            panic!("the fact cause, not {:?}", meta.causation);
        };
        assert_eq!(cause.fact_id, Some(id.clone()));
        let Some(fact_cause::Provenance::Produced(produced)) = cause.provenance else {
            panic!("the produced provenance, not {:?}", cause.provenance);
        };
        assert_eq!(produced.causation, Some(trigger.clone()));
        assert_eq!(produced.component, policy);
    }
}

fn answers_one(
    w: &mut Coordinator,
    header: Header,
    on: String,
    name: String,
    arm: String,
    to: Address,
) {
    let mut reaction = reaction(&on, &to.aggregate, &name, Root::Named(to.root));
    reaction.arm = arm_of(&arm);
    reacts(w, &header, reaction);
}

/// The destination's coordinator refuses the fact as malformed: its own
/// key, INVALID_ARGUMENT.
fn rejects_malformed(w: &mut Coordinator, aggregate: String, fact: String) {
    // The coordinator's own INVALID_ARGUMENT, under a key of its own
    // (a fact addressed to a stream it does not name): only the runtime
    // answers INVALID_ARGUMENT, a business handler's is remapped to its
    // bug (decision 14.163).
    let refusal = Refusal::Error(CodedError {
        errors: Vec::new(),
        code: angzarr_embedded::v1::AngzarrReason::NotItsStream
            .as_str_name()
            .to_string(),
        extras: BTreeMap::new(),
        grpc: GrpcCode::InvalidArgument,
    });
    w.business(&aggregate).rule(Rule {
        input: fact,
        once: None,
        refusal,
    });
}

/// The facts `aggregate`'s business was handed since the first when.
fn facts_to(w: &mut Coordinator, aggregate: &str) -> usize {
    w.business(aggregate)
        .delivered()
        .iter()
        .filter(|d| d.is_fact())
        .count()
}

fn fails_as_policy_bug(w: &mut Coordinator) {
    // Reported by the bus, no caller's answer (decision 14.171): a bug
    // answers INTERNAL.
    let failed = w.last_failed();
    let internal = angzarr_embedded::angzarr_proto::google::rpc::Code::Internal;
    assert_eq!(failed.status, Some(internal), "{failed:?}");
    let output = w.policies.last().expect("a policy").output.clone();
    assert_eq!(facts_to(w, &output), 1, "sent once");
}

fn no_letter_holds(w: &mut Coordinator, fact: String) {
    for letter in letters(w) {
        assert!(
            matches!(letter.payload, Some(Payload::RejectedEvents(_)))
                && !format!("{:?}", letter.payload).contains(&fact),
            "{letter:?}"
        );
    }
}

/// The trigger the dead letter of a policy's bug holds: its stream and its
/// sequence.
pub(crate) fn dead_lettered_trigger(w: &Coordinator) -> (angzarr_embedded::v1::Cover, u64) {
    let letters = letters(w);
    let book = letters
        .iter()
        .find_map(|l| match &l.payload {
            Some(Payload::RejectedEvents(book)) => Some(book.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("a trigger dead-lettered: {letters:?}"));
    let at = book.pages.first().map_or(0, |p| p.plain_sequence());
    (book.cover.expect("its stream"), at)
}

/// Where `policy`'s failure setting leaves its position at the trigger it
/// dead-lettered (decision 14.163): past it under SKIP, its dead letter
/// its record; at it under PARK (the default) and HALT, the stream parked.
pub(crate) fn follows_the_setting(w: &Coordinator, policy: &str) {
    let (cover, at) = dead_lettered_trigger(w);
    let position = w.position(policy, &cover);
    match w.failure_setting {
        angzarr_embedded::OnHandlerFailure::Skip => {
            assert!(position > at, "past the trigger at {at}: {position}");
        }
        // As far as the outbox write lets it (decisions 14.168 and
        // 14.171): parked by its park mark where the position is, at the
        // trigger for a failure found before the write, past it for one
        // found after the write moved it.
        setting => {
            let parked_where = [at, at + 1];
            assert!(
                parked_where.contains(&position),
                "{position} not at or past {at}, {setting:?}"
            );
            let stream = StreamRef::try_from(&cover).expect("a stream");
            let letters = (w.store.letter_reads()).expect("the store keeps letters");
            let parked = angzarr_embedded::angzarr_ports::parked(letters, policy, stream);
            assert!(
                parked.ready().expect("read"),
                "parked by its park mark, {setting:?}"
            );
        }
    }
}

fn order_position_follows(w: &mut Coordinator, policy: String) {
    follows_the_setting(w, &policy);
}

fn router_answers(w: &mut Coordinator, _aggregate: String, name: String, reason: String) {
    let letters = letters(w);
    let letter = letters
        .iter()
        .find(|l| reason_of(l).is_some_and(|r| r.code == reason))
        .unwrap_or_else(|| panic!("no answer of {reason}: {letters:?}"));
    let named = reason_of(letter)
        .expect("a reason")
        .flat_args()
        .into_iter()
        .any(|(_, value)| value.ends_with(&format!(".{name}")));
    assert!(named, "{name} in {letter:?}");
    assert!(!w.alerts().is_empty(), "an alert");
}

/// Every input the policy's coordinator sent its one destination, owned
/// elsewhere, in order.
fn sent(w: &Coordinator) -> Vec<Input> {
    let output = w.policies.last().expect("a policy").output.clone();
    w.remotes
        .get(&output)
        .map(|remote| remote.delivered())
        .unwrap_or_default()
}

fn both_addressed(w: &mut Coordinator, aggregate: String, first: String, second: String) {
    let covers: Vec<_> = sent(w).iter().filter_map(|i| i.cover().cloned()).collect();
    assert_eq!(
        covers,
        [w.cover(&aggregate, &first), w.cover(&aggregate, &second)]
    );
    assert!(covers.iter().all(|c| c.edition.is_none()), "{covers:?}");
}

/// The produced provenance of the one input sent.
fn produced(input: &Input) -> Produced {
    let produced = match input {
        Input::Command(book) => match book.page.as_ref().and_then(|p| p.provenance.clone()) {
            Some(command_page::Provenance::Produced(produced)) => Some(produced),
            _ => None,
        },
        Input::Fact(book) => match book.page.as_ref().and_then(|p| p.provenance.clone()) {
            Some(fact_page::Provenance::Produced(produced)) => Some(produced),
            _ => None,
        },
    };
    produced.unwrap_or_else(|| panic!("a produced provenance: {input:?}"))
}

fn sent_field(w: &mut Coordinator, field: String, value: String) {
    let sent = sent(w);
    assert_eq!(sent.len(), 1, "{sent:?}");
    let input = &sent[0];
    let words = quoted(&value);
    match field.as_str() {
        "cover" => {
            let trigger = trigger(w, "order-1", "OrderPlaced");
            let edition = trigger.stream.and_then(|c| c.edition);
            let expected = angzarr_embedded::v1::Cover {
                edition,
                ..w.cover(&words[0], &words[1])
            };
            assert_eq!(input.cover(), Some(&expected));
        }
        "command_id" | "fact_id" => {
            let trigger = trigger(w, "order-1", "OrderPlaced");
            let derived = reaction_id(&trigger, &words[0], 0).expect("a reaction id");
            assert_eq!(id_of(input), Some(derived));
        }
        "correlation_id" => {
            let correlation = match input {
                Input::Command(book) => book.page.as_ref().and_then(|p| p.correlation_id.clone()),
                Input::Fact(book) => book.page.as_ref().and_then(|p| p.correlation_id.clone()),
            };
            assert_eq!(correlation, Some(root(&words[0])));
        }
        "produced causation" => {
            let at: u64 = value
                .rsplit(' ')
                .next()
                .and_then(|n| n.parse().ok())
                .expect("a sequence");
            let expected = EventRef {
                stream: Some(w.cover(&words[0], &words[1])),
                sequence: Some(Sequence::at(at)),
            };
            assert_eq!(produced(input).causation, Some(expected));
        }
        "produced component" => assert_eq!(produced(input).component, words[0]),
        _ => {
            // Produced, with no Handling: the produced arm has none.
            assert_eq!(value, "produced, with no Handling");
            produced(input);
        }
    }
}

fn answers_miscaused(
    w: &mut Coordinator,
    header: Header,
    on: String,
    name: String,
    to: Address,
    cause: String,
) {
    let reaction = reaction(&on, &to.aggregate, &name, Root::Named(to.root));
    reacts(w, &header, reaction);
    let named =
        (cause.strip_prefix("sequence ")).map(|at| Sequence::at(at.parse().expect("a sequence")));
    let script = &w.policies.last().expect("the policy").script;
    crate::tests::policy::locked(script).cause = Some(named);
}

fn nothing_sent_to(w: &mut Coordinator, aggregate: String) {
    let delivered = w.business(&aggregate).delivered();
    assert!(delivered.is_empty(), "{delivered:?}");
}

// ------------------------------------------------- a fact its destination's bug fails

/// The event a destination answers a fact with that the fact's emits does
/// not list (decision 14.146): its own name, so no descriptor lists it.
const UNDECLARED: &str = "UndeclaredByItsFact";

/// C-1095, C-1096: the destination's business process has a handler for
/// `fact`, whose descriptor lists the one event it records, and answers
/// every delivery with another, the destination's own bug, so the kernel
/// answers Record ANGZARR_REASON_UNDECLARED_EVENT every time.
fn answers_with_undeclared(w: &mut Coordinator, aggregate: String, fact: String) {
    let business = w.business(&aggregate);
    business.declare_fact(&fact);
    business.declare_emits(&fact, &[recorded(&fact)]);
    business.every(|a| a.events = Some(vec![UNDECLARED.to_string()]));
}

/// The bug's short bound is the retry policy's cap: sent once and retried
/// `max_retries` times, a wait before each retry.
fn sent_again_up_to_the_cap(w: &mut Coordinator) {
    let output = w.policies.last().expect("a policy").output.clone();
    assert_eq!(facts_to(w, &output), w.retry.max_retries as usize + 1);
    assert_eq!(w.waits.waited().len(), w.retry.max_retries as usize);
}

/// The one letter holding a fact (rejected_fact).
fn the_fact_letter(w: &Coordinator) -> AngzarrDeadLetter {
    let held: Vec<AngzarrDeadLetter> = letters(w)
        .into_iter()
        .filter(|l| matches!(l.payload, Some(Payload::RejectedFact(_))))
        .collect();
    assert_eq!(held.len(), 1, "one parked fact: {:?}", letters(w));
    held[0].clone()
}

/// The fact is parked on the destination's side, as it was sent: the
/// redrive (C-1097) sends this very fact again, its identity unchanged.
fn parked_as_sent(w: &mut Coordinator, aggregate: String, fact: String) {
    let Some(Payload::RejectedFact(book)) = the_fact_letter(w).payload else {
        unreachable!("the_fact_letter holds a fact");
    };
    assert_eq!(
        book.cover.as_ref().map(|c| c.aggregate.as_str()),
        Some(aggregate.as_str())
    );
    // Sent once and again under the retry policy, the same fact each time.
    let sent = (w.business(&aggregate).delivered().iter())
        .find_map(|d| match d.input() {
            Some(Input::Fact(book)) => Some(book),
            _ => None,
        })
        .expect("the fact was sent");
    let (parked, sent) = (book.page.expect("a page"), sent.page.expect("a page"));
    assert_eq!(parked.payload.as_ref().map(bare), Some(fact));
    assert_eq!(parked.fact_id, sent.fact_id, "its fact_id as sent");
    assert_eq!(parked.provenance, sent.provenance, "its provenance as sent");
}

/// The letter names the destination's bug, the last answer, and how often
/// the fact was retried before it was parked.
fn parked_why(w: &mut Coordinator, reason: String, component: String) {
    let letter = the_fact_letter(w);
    assert_eq!(
        reason_of(&letter).map(|r| r.code.as_str()),
        Some(reason.as_str())
    );
    assert_eq!(letter.retry_count, w.retry.max_retries);
    assert_eq!(letter.source_component, component);
    assert_eq!(letter.source_component_kind(), ComponentKind::Aggregate);
}

/// An alert: a dead letter's line, or an upcaster sidecar's description
/// refused, which the kernel's log seam records at error level
/// (`log::UPCASTER`, decision 14.155) for the host's subscriber to alert
/// on, as it alerts on a dead letter's.
fn alerted(w: &mut Coordinator) {
    let refused = w.logged.of(angzarr_embedded::log::UPCASTER);
    assert!(!w.alerts().is_empty() || !refused.is_empty(), "an alert");
}

/// C-1096: the source's events, recorded one after the other, each through
/// the whole chain, so the first one's fact is parked before the second
/// is recorded.
async fn records_two(w: &mut Coordinator, order: String, first: String, second: String) {
    w.begin();
    let cover = w.cover("order", &order);
    let correlation = w.order_correlation.clone();
    w.record(&cover, &first, correlation.as_deref()).await;
    w.record(&cover, &second, correlation.as_deref()).await;
}

/// The chain runs in process, so the fact was parked as its trigger was
/// recorded: this is that outcome, the letter of the one fact.
fn parked_at_the_cap(w: &mut Coordinator, fact: String) {
    let Some(Payload::RejectedFact(book)) = the_fact_letter(w).payload else {
        unreachable!("the_fact_letter holds a fact");
    };
    let parked = book.page.and_then(|p| p.payload);
    assert_eq!(parked.as_ref().map(bare), Some(fact));
}

/// The sender did nothing wrong: its position moves past the trigger whose
/// fact was parked.
fn passes_the_trigger(w: &mut Coordinator, policy: String, event: String) {
    let (position, at) = crate::tests::logs::position_at(w, &policy, &event);
    assert!(position > at, "past its trigger at {at}: {position}");
}

/// What follows the trigger is handed to the policy: the stream is not held.
fn handed(w: &mut Coordinator, event: String) {
    let def = w.policies.last().expect("a policy");
    let handed = locked(&def.script).sources.iter().any(|book| {
        book.pages
            .iter()
            .filter_map(angzarr_embedded::angzarr_router::page_event)
            .any(|any| bare(any) == event)
    });
    assert!(handed, "the policy was handed {event}");
}

/// The trigger is not the bug, so it is never dead-lettered: only the fact is.
fn trigger_not_lettered(w: &mut Coordinator, event: String) {
    for letter in letters(w) {
        let Some(Payload::RejectedEvents(book)) = &letter.payload else {
            continue;
        };
        let held = (book.pages.iter())
            .filter_map(angzarr_embedded::angzarr_router::page_event)
            .any(|any| bare(any) == event);
        assert!(!held, "{event} dead-lettered: {letter:?}");
    }
}
