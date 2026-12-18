//! What the kernel's log seam (`angzarr_embedded::log`) recorded: the
//! outcomes no dead letter and no event records, a stale COMMUTATIVE
//! command's acceptance (C-1016) and a fact not recorded (C-0492, C-0786),
//! read by target and field as an operator's subscriber would.

use crate::tests::bind::{done, given, then, Binding, Captures as _};
use crate::tests::policies::Address;

use angzarr_embedded::angzarr_router::error::{CodedError, GrpcCode, RetryableStatus};
use angzarr_embedded::ids::external_fact_id;
use angzarr_embedded::log;
use angzarr_embedded::testing::LoggedEvent;
use angzarr_embedded::v1::{fact_page, AngzarrReason, Cover};
use angzarr_embedded::Input;

use crate::tests::answer::status;
use crate::tests::business::Refusal;
use crate::tests::policy::locked;
use crate::tests::world::Coordinator;

/// `cover` as the log seam names a stream: `aggregate/root`.
fn stream(cover: &Cover) -> String {
    let root = cover.root.clone().unwrap_or_default();
    format!("{}/{root}", cover.aggregate)
}

/// The one event of `target` the log seam recorded.
fn one(w: &Coordinator, target: &str) -> LoggedEvent {
    let events = w.logged.of(target);
    assert_eq!(events.len(), 1, "one {target} event: {events:?}");
    events.into_iter().next().unwrap_or_else(|| unreachable!())
}

/// The field `name` of `event`, as text.
fn field(event: &LoggedEvent, name: &str) -> String {
    event
        .field(name)
        .unwrap_or_else(|| panic!("no field {name}: {event:?}"))
        .to_string()
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    then(
        r"^the acceptance is recorded in the coordinator's traces and logs, naming the mode, the expected sequence, the head and the pairs matched$",
        |w, _| {
            acceptance_logged(w);
            done()
        },
    ),
    then(
        r"^nothing of the acceptance is recorded on the event$",
        |w, _| {
            acceptance_not_on_event(w);
            done()
        },
    ),
    given(
        r#"^the "(\w+)" business process cannot be reached$"#,
        |w, c| {
            cannot_be_reached(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^the "(\w+)" business process answers every (\w+) INTERNAL$"#,
        |w, c| {
            answers_internal(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^no dead letter is written$", |w, _| {
        no_dead_letter(w);
        done()
    }),
    then(
        r"^the failure is logged with the stream, the fact's type and its fact_id$",
        |w, _| {
            fact_failure_logged(w);
            done()
        },
    ),
    then(r"^the sender is answered (\w+)$", |w, c| {
        sender_answered(w, c.arg(0));
        done()
    }),
    then(
        r#"^Record answers the (\w+) fact (\w+) with reason (\w+)(?:, stream ("[\w-]+" "[^"]+") and edition "([\w-]+)")?$"#,
        |w, c| {
            record_answered(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    then(
        r"^the policy's coordinator logs the failure and retries the fact$",
        |w, _| Box::pin(logs_and_retries(w)),
    ),
    then(
        r"^the policy's coordinator logs it and skips it: it is not retried and not dead-lettered$",
        |w, _| Box::pin(logs_and_skips(w)),
    ),
    given(
        r#"^"(\w+)"'s business process answers the (\w+) fact UNAVAILABLE until it recovers$"#,
        |w, c| {
            unavailable_until_recovered(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the policy sends the (\w+) fact again until it is recorded$",
        |w, c| Box::pin(async move { sent_until_recorded(w, c.arg(0)).await }),
    ),
    then(
        r"^no dead letter is written for it, and each failure is logged$",
        |w, _| {
            unlettered_and_logged(w);
            done()
        },
    ),
    then(
        r#"^the policy "(\w+)"'s position on order "[\w-]+" does not pass the (\w+) event until the fact is recorded$"#,
        |w, c| {
            passes_once_recorded(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^"(\w+)" "([\w-]+)" records the (\w+) fact once$"#,
        |w, c| {
            recorded_once(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
];

fn acceptance_logged(w: &mut Coordinator) {
    let accepted = one(w, log::CONFLICT);
    let command = w.last_command();
    let expected = command
        .page
        .as_ref()
        .and_then(|page| match &page.provenance {
            Some(angzarr_embedded::v1::command_page::Provenance::Client(client)) => client
                .handling
                .as_ref()
                .and_then(|handling| handling.expected_sequence),
            _ => None,
        })
        .expect("a stale command names its expected sequence")
        .sequence;
    let persisted = w.persisted(&w.order());
    let head = persisted[0].plain_sequence();
    assert_eq!(field(&accepted, log::MODE), "COMMUTATIVE");
    assert_eq!(field(&accepted, log::EXPECTED), expected.to_string());
    assert_eq!(field(&accepted, log::HEAD), head.to_string());
    assert_eq!(field(&accepted, log::STREAM), stream(&w.order()));
    assert!(!field(&accepted, log::PAIRS).is_empty(), "{accepted:?}");
}

fn acceptance_not_on_event(w: &mut Coordinator) {
    let accepted = one(w, log::CONFLICT);
    let pairs = field(&accepted, log::PAIRS);
    for page in w.persisted(&w.order()) {
        let meta = format!("{:?}", page.meta);
        assert!(!meta.contains("COMMUTATIVE"), "{meta}");
        assert!(!meta.contains(&pairs), "{meta}");
    }
}

fn cannot_be_reached(w: &mut Coordinator, aggregate: String) {
    let unreachable =
        CodedError::retryable_bug(RetryableStatus::Unavailable, "PROCESS_UNREACHABLE", []);
    w.business(&aggregate)
        .every(|a| a.refuse = Some(Refusal::Error(unreachable)));
}

fn answers_internal(w: &mut Coordinator, aggregate: String, _fact: String) {
    let failing = CodedError::bug("PROCESS_FAILED", []);
    w.business(&aggregate)
        .every(|a| a.refuse = Some(Refusal::Error(failing)));
}

fn no_dead_letter(w: &mut Coordinator) {
    assert!(w.log.letters().is_empty(), "{:?}", w.log.letters());
    assert!(w.alerts().is_empty());
}

fn fact_failure_logged(w: &mut Coordinator) {
    let Input::Fact(book) = w.last_book() else {
        panic!("a fact was recorded last");
    };
    let page = book.page.clone().unwrap_or_default();
    let Some(fact_page::Provenance::External(origin)) = &page.provenance else {
        panic!("an outside system's fact: {page:?}");
    };
    let failed = one(w, log::FACT);
    let cover = book.cover.clone().unwrap_or_default();
    let type_url = page.payload.unwrap_or_default().type_url;
    let fact_type = type_url.rsplit('/').next().unwrap_or_default();
    assert_eq!(field(&failed, log::STREAM), stream(&cover));
    assert_eq!(field(&failed, log::FACT_TYPE), fact_type);
    assert_eq!(
        field(&failed, log::FACT_ID),
        external_fact_id(&origin.external_id).to_string()
    );
}

fn sender_answered(w: &mut Coordinator, name: String) {
    assert_eq!(w.answer().status(), Some(status(&name)), "{:?}", w.answer());
}

/// The fact events the log seam recorded for facts of type `name`.
fn facts_logged(w: &Coordinator, name: &str) -> Vec<LoggedEvent> {
    let suffix = format!(".{name}");
    w.logged
        .of(log::FACT)
        .into_iter()
        .filter(|event| field(event, log::FACT_TYPE).ends_with(&suffix))
        .collect()
}

/// A policy's fact its destination's coordinator refused: what Record
/// answered it is the reason the log seam names, whose declared status is
/// the one named, on the stream named, if one is.
fn record_answered(
    w: &mut Coordinator,
    fact: String,
    status_name: String,
    reason: String,
    to: String,
    edition: String,
) {
    let declared =
        AngzarrReason::from_str_name(&reason).and_then(|key| GrpcCode::of_surface(key.surface()));
    assert_eq!(declared, Some(status(&status_name)), "{reason}");
    let logged = facts_logged(w, &fact);
    assert!(
        logged
            .iter()
            .any(|event| field(event, log::REASON) == reason),
        "{logged:?}"
    );
    if !to.is_empty() {
        let to: Address = to.parse().expect("an address");
        let mut cover = w.cover(&to.aggregate, &to.root);
        cover.edition = Some(edition);
        let named = format!(
            "{}@{}",
            stream(&cover),
            cover.edition.clone().unwrap_or_default()
        );
        assert!(
            logged
                .iter()
                .any(|event| field(event, log::STREAM) == named),
            "{named}: {logged:?}"
        );
    }
}

/// The policy's fact, logged, and sent again: a catch-up runs the held
/// step again, and its failure is logged again.
async fn logs_and_retries(w: &mut Coordinator) {
    let before = w.logged.of(log::FACT).len();
    assert!(before > 0, "the failure is logged");
    w.catch_up_all().await;
    assert!(
        w.logged.of(log::FACT).len() > before,
        "sent again, and logged again"
    );
}

/// An ended edition's fact, logged once and skipped (the owner's ruling
/// Q4): a catch-up owes nothing, and sends nothing again.
async fn logs_and_skips(w: &mut Coordinator) {
    let skipped = one(w, log::FACT);
    w.catch_up_all().await;
    assert_eq!(w.logged.of(log::FACT).len(), 1, "not sent again");
    let fact_type = field(&skipped, log::FACT_TYPE);
    let letters = format!("{:?}", w.log.letters());
    assert!(!letters.contains(&fact_type), "{letters}");
}

fn unavailable_until_recovered(w: &mut Coordinator, aggregate: String, _fact: String) {
    let down = CodedError::retryable_bug(RetryableStatus::Unavailable, "PROCESS_DOWN", []);
    w.business(&aggregate)
        .every(|a| a.refuse = Some(Refusal::Error(down)));
}

/// The policy's position on the first stream of its source holding an
/// event of type `event`, and that event's sequence.
pub(crate) fn position_at(w: &Coordinator, policy: &str, event: &str) -> (u64, u64) {
    let def = w
        .policies
        .iter()
        .find(|def| def.name == policy)
        .expect("the policy");
    let suffix = format!(".{event}");
    for cover in w.store_covers(&def.inputs[0]) {
        let at = w
            .pages(&cover)
            .iter()
            .rev()
            .find_map(|page| match &page.body {
                Some(angzarr_embedded::v1::event_page::Body::Event(any))
                    if any.type_url.ends_with(&suffix) =>
                {
                    Some(page.plain_sequence())
                }
                _ => None,
            });
        if let Some(at) = at {
            return (w.position(policy, &cover), at);
        }
    }
    panic!("no {event} on {}", def.inputs[0])
}

/// While its destination is down the fact holds the policy at its trigger;
/// once it recovers, a catch-up sends the fact again and it is recorded.
async fn sent_until_recorded(w: &mut Coordinator, fact: String) {
    let def = w.policies.first().expect("the policy");
    let (name, output) = (def.name.clone(), def.output.clone());
    let trigger = locked(&def.script)
        .reactions
        .iter()
        .find(|r| r.command == fact)
        .map(|r| r.on.clone())
        .expect("the fact's reaction");
    let (held, at) = position_at(w, &name, &trigger);
    assert!(held <= at, "held at its trigger while the fact fails");
    let failed = facts_logged(w, &fact).len();
    w.catch_up_all().await;
    assert!(facts_logged(w, &fact).len() > failed, "sent again");
    w.business(&output).every(|a| a.refuse = None);
    let caught = w.catch_up_all().await;
    let outcome = angzarr_proto_transport_distributed::v1::CatchUpOutcome::CaughtUp;
    assert!(caught.iter().all(|c| c.outcome() == outcome), "{caught:?}");
}

fn unlettered_and_logged(w: &mut Coordinator) {
    let logged = w.logged.of(log::FACT);
    assert!(logged.len() >= 2, "each failure: {logged:?}");
    let fact_type = field(&logged[0], log::FACT_TYPE);
    assert!(logged.iter().all(|e| field(e, log::FACT_TYPE) == fact_type));
    let letters = format!("{:?}", w.log.letters());
    assert!(!letters.contains(&fact_type), "{letters}");
}

fn passes_once_recorded(w: &mut Coordinator, policy: String, event: String) {
    let (position, at) = position_at(w, &policy, &event);
    assert!(position > at, "past its trigger once the fact is recorded");
}

fn recorded_once(w: &mut Coordinator, aggregate: String, name: String, fact: String) {
    let cover = w.cover(&aggregate, &name);
    let suffix = format!(".{fact}");
    let recorded = w
        .persisted(&cover)
        .into_iter()
        .filter(|page| {
            angzarr_embedded::angzarr_router::page_event(page)
                .is_some_and(|event| event.type_url.ends_with(&suffix))
        })
        .count();
    assert_eq!(recorded, 1, "{suffix}: {:?}", w.pages(&cover));
}
