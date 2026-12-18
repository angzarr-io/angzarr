//! handler_failure.feature (decision 14.163): an event handler's own
//! failure under its own setting, SKIP, PARK or HALT, each handler's in
//! `Coordinator::failures` (`Kernel::handler_failures`). The policies and
//! projectors here run inline, in their trigger's chain, so an event a
//! Given records is handed to them as it is recorded; a When that hands
//! them the events of a stream is a resume, which hands them what is owed.
//! A halt is read as a host reads it: the streams its park marks hold,
//! counted from the store, against its failure setting (`Kernel::halted`;
//! decision 14.176). A restart is a fresh memory and a resume, as a host's
//! start runs one. A letter is cleared and replayed
//! through the kernel's DLQ admin (`Kernel::delete_dead_letter`,
//! `Kernel::replay_dead_letter`), as an operator's call reaches it.

use angzarr_proto_transport_distributed::v1::delete_dead_letter_response::Outcome;
use std::num::NonZeroU32;

use angzarr_embedded::angzarr_ports::EventStore;
use angzarr_embedded::angzarr_router::error::{CodedError, GrpcCode};
use angzarr_embedded::v1::angzarr_dead_letter::Payload;
use angzarr_embedded::v1::{event_page, Cover, EventMeta, EventPage, Sequence};
use angzarr_embedded::{DeadLetterStore, FailureSetting, OnHandlerFailure, StreamRef};
use angzarr_embedded_host::angzarr_embedded_host_config::{stamped, HostConfig};
use angzarr_proto_transport_distributed::v1::ReplayOutcome;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{Refusal, Rule};
use crate::tests::policies::{Address, Header};
use crate::tests::policy::{bare, locked};
use crate::tests::readiness::{event_names, inline_named, run_inline};
use crate::tests::world::Coordinator;

/// `said`, SKIP, PARK or HALT, as a mode.
pub(crate) fn mode(said: &str) -> OnHandlerFailure {
    match said {
        "SKIP" => OnHandlerFailure::Skip,
        "PARK" => OnHandlerFailure::Park,
        "HALT" => OnHandlerFailure::Halt,
        other => panic!("no failure setting {other}"),
    }
}

/// `name` given its own failure setting: `mode`, and `bound` streams
/// parked at most (the default when none is said).
pub(crate) fn own(w: &mut Coordinator, name: &str, mode: OnHandlerFailure, bound: Option<u32>) {
    let park_bound = bound.map_or(FailureSetting::default().park_bound, |bound| {
        NonZeroU32::new(bound).expect("a bound above 0")
    });
    let setting = FailureSetting { mode, park_bound };
    w.failures = std::mem::take(&mut w.failures).component(name, setting);
}

/// The aggregates `name`, a policy or an inline projector, is handed the
/// events of.
fn sources(w: &Coordinator, name: &str) -> Vec<String> {
    if let Some(projector) = inline_named(w, name) {
        return vec![projector.source.clone()];
    }
    let def = (w.policies.iter()).find(|def| def.name == name);
    def.unwrap_or_else(|| panic!("a handler {name}"))
        .inputs
        .clone()
}

/// Whether `name` is halted, as a host reads it: the streams its park
/// marks hold, against its failure setting (decision 14.176).
async fn halted(w: &Coordinator, name: &str) -> bool {
    let letters = (w.store.letter_reads()).expect("the store keeps letters");
    let sources = sources(w, name);
    let aggregates = sources.iter().map(String::as_str);
    let held = angzarr_embedded::angzarr_ports::held_by_marks(letters, name, aggregates);
    let held = held.await.expect("the letters are read");
    let registry = w.registry();
    w.kernel(&registry).halted(name, held.len())
}

/// The events, by stream and bare type name, the policy `name` was handed.
fn handed_to_policy(w: &Coordinator, name: &str) -> Vec<(Cover, String)> {
    let def = (w.policies.iter()).find(|def| def.name == name);
    let script = &def.unwrap_or_else(|| panic!("a policy {name}")).script;
    let sources = locked(script).sources.clone();
    (sources.iter())
        .flat_map(|book| {
            let stream = book.cover.clone().unwrap_or_default();
            event_names(book)
                .into_iter()
                .map(move |e| (stream.clone(), e))
        })
        .collect()
}

/// The events, by stream and bare type name, `name` was handed: a
/// policy's every trigger, an inline projector's every projection.
fn handed(w: &Coordinator, name: &str) -> Vec<(Cover, String)> {
    match inline_named(w, name) {
        Some(projector) => projector.projected.lock().unwrap().clone(),
        None => handed_to_policy(w, name),
    }
}

/// The sequence of the event `event` on `cover`'s stream.
fn sequence_of(w: &Coordinator, cover: &Cover, event: &str) -> u64 {
    let pages = w.pages(cover);
    let page = (pages.iter()).find(|page| {
        angzarr_embedded::angzarr_router::page_event(page).is_some_and(|any| bare(any) == event)
    });
    page.unwrap_or_else(|| panic!("{event} on {cover:?}"))
        .plain_sequence()
}

/// The letters `name` keeps about `cover`'s stream, as the store keeps
/// them.
async fn kept(w: &Coordinator, name: &str, cover: &Cover) -> Vec<angzarr_embedded::DeadLetter> {
    let stream = StreamRef::try_from(cover).expect("a stream");
    let kept = w.store.dead_letters(stream).await.expect("the letters");
    (kept.into_iter())
        .filter(|letter| letter.letter.source_component == name)
        .collect()
}

/// `name`'s letters about `cover`'s stream deleted through the DLQ admin.
async fn cleared(w: &mut Coordinator, name: &str, cover: &Cover) {
    deleted(w, name, Some(std::slice::from_ref(cover))).await;
}

/// `name`'s letters about `streams` (every stream, with none) deleted
/// through the DLQ admin (`Kernel::delete_dead_letter`), as an operator's
/// call deletes one: each one's position moved past its event, the
/// letter removed, and what it held released. How many it removed.
pub(crate) async fn deleted(w: &mut Coordinator, name: &str, streams: Option<&[Cover]>) -> usize {
    let registry = w.registry();
    let mut removed = 0;
    for letter in kept_ids(w, name, streams).await {
        let sampled = w.next_sample();
        let kernel = w.kernel(&registry);
        let deleted = kernel.delete_dead_letter(&w.store, letter, &sampled);
        let deleted = w.logged.during(deleted).await.expect("deleted");
        let outcome = deleted.outcome;
        assert!(matches!(outcome, Some(Outcome::Removed(_))), "{outcome:?}");
        removed += 1;
    }
    removed
}

/// The ids of the letters `name` keeps about `streams` (every stream,
/// with none), as the DLQ admin lists them.
async fn kept_ids(
    w: &Coordinator,
    name: &str,
    streams: Option<&[Cover]>,
) -> Vec<angzarr_embedded::angzarr_ports::LetterId> {
    let registry = w.registry();
    let kernel = w.kernel(&registry);
    let listed = kernel.list_dead_letters(&w.store, None, usize::MAX);
    let about = |stream: &Cover| streams.is_none_or(|streams| streams.contains(stream));
    (listed.await.expect("listed").into_iter())
        .filter(|stored| about(&stream_of(stored)) && stored.source_component == name)
        .map(|stored| angzarr_embedded::angzarr_ports::LetterId(stored.id as u64))
        .collect()
}

/// The stream a listed letter concerns, as its answer names it.
fn stream_of(stored: &angzarr_proto_transport_distributed::v1::StoredDeadLetter) -> Cover {
    Cover {
        aggregate: stored.aggregate.clone(),
        root: stored.root.clone(),
        edition: None,
    }
}

/// `name`'s letters about `cover`'s stream replayed through the DLQ admin,
/// each replay's outcome.
pub(crate) async fn replayed(w: &mut Coordinator, name: &str, cover: &Cover) -> Vec<ReplayOutcome> {
    let registry = w.registry();
    let mut outcomes = Vec::new();
    for letter in kept_ids(w, name, Some(std::slice::from_ref(cover))).await {
        let sampled = w.next_sample();
        let kernel = w.kernel(&registry);
        let replayed = kernel.replay_dead_letter(&w.store, letter, &sampled);
        let replayed = w.logged.during(replayed).await.expect("replayed");
        let replay = replayed.replay.expect("the replay recorded");
        outcomes.push(replay.outcome());
    }
    outcomes
}

/// `name` fails no more on `order`'s events (on every order's, with
/// none): its business code fixed.
fn mended(w: &Coordinator, name: &str, order: Option<&str>) {
    let cover = order.map(|order| w.cover("order", order));
    let keeps = |(stream, _): &(Cover, String)| cover.as_ref().is_some_and(|c| c != stream);
    if let Some(projector) = inline_named(w, name) {
        projector.fails_on.lock().unwrap().retain(keeps);
        return;
    }
    let def = (w.policies.iter()).find(|def| def.name == name);
    let script = &def.unwrap_or_else(|| panic!("a policy {name}")).script;
    locked(script).fails_on.retain(keeps);
}

/// `name` made to fail with its bug on `event` of order `order`.
fn fails_on(w: &mut Coordinator, name: &str, event: &str, order: &str) {
    let cover = w.cover("order", order);
    if let Some(projector) = inline_named(w, name) {
        projector
            .fails_on
            .lock()
            .unwrap()
            .push((cover, event.to_string()));
        return;
    }
    let def = (w.policies.iter()).find(|def| def.name == name);
    let script = &def.unwrap_or_else(|| panic!("a policy {name}")).script;
    locked(script).fails_on.push((cover, event.to_string()));
}

/// `event` recorded on order `order`, through the chain.
async fn records(w: &mut Coordinator, order: &str, event: &str) {
    w.begin();
    let cover = w.cover("order", order);
    w.record(&cover, event, None).await;
}

// ------------------------------------------------------------------ givens

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a policy "(\w+)" translating from "([\w-]+)" to "([\w-]+)" whose failure setting is (SKIP|PARK|HALT)$"#,
        |w, c| {
            policy_with_setting(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" whose failure setting is (SKIP|PARK|HALT) and whose park bound is (\d+)$"#,
        |w, c| {
            bounded_policy(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)" whose failure setting is (?:left at its default|(SKIP|PARK|HALT)(?: and whose park bound is (\d+))?)$"#,
        |w, c| {
            projector_with_setting(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^"(\w+)"'s business code fails INTERNAL on the (\w+) event of order "([\w-]+)"$"#,
        |w, c| {
            business_fails_on(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(r#"^order "([\w-]+)" records (\w+)$"#, |w, c| {
        Box::pin(async move { records_one(w, c.arg(0), c.arg(1)).await })
    }),
    given(
        r#"^"(\w+)" has streams order "([\w-]+)" and order "([\w-]+)" parked$"#,
        |w, c| Box::pin(async move { has_parked(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    given(
        r#"^"(\w+)" was halted, with (?:the letter of order "([\w-]+)"|the letters of order "([\w-]+)" and order "([\w-]+)") still holding it$"#,
        |w, c| Box::pin(async move { was_halted(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3)).await }),
    ),
    given(
        r#"^"(\w+)" was halted past its park bound, and order "([\w-]+)" recorded (\w+) while it was halted$"#,
        |w, c| Box::pin(async move { halted_then_recorded(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    given(
        r#"^its letters were then cleared until only the letter of order "([\w-]+)" was left$"#,
        |w, c| Box::pin(async move { cleared_but(w, c.arg(0)).await }),
    ),
    given(
        r#"^order "([\w-]+)" recorded (\w+) while it was halted$"#,
        |w, c| Box::pin(async move { recorded_while_halted(w, c.arg(0), c.arg(1)).await }),
    ),
    given(
        r#"^order "([\w-]+)" records an (\w+) event whose payload does not decode, and then (\w+)$"#,
        |w, c| Box::pin(async move { records_undecodable(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    given(
        r#"^an "([\w-]+)" aggregate whose (\w+) handler answers (INVALID_ARGUMENT|ABORTED) with its own key (\w+) and arg (\w+) "([^"]+)"$"#,
        |w, c| {
            handler_answers_status(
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
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)" whose stream order "([\w-]+)" is parked at its (\w+) event, its letter unreplayed$"#,
        |w, c| {
            Box::pin(
                async move { projector_parked(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3)).await },
            )
        },
    ),
    given(
        r#"^order "([\w-]+)" recorded (\w+)(?: and then (\w+))? after (\w+)$"#,
        |w, c| {
            Box::pin(async move { recorded_after(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3)).await })
        },
    ),
    given(r#"^"(\w+)"'s business code was fixed$"#, |w, c| {
        business_fixed(w, c.arg(0));
        done()
    }),
    given(
        r#"^a policy "(\w+)" whose failure setting is (SKIP|PARK|HALT) and whose park bound is (\d+), its stream order "([\w-]+)" parked by a letter$"#,
        |w, c| {
            Box::pin(async move {
                bounded_policy_parked(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3)).await
            })
        },
    ),
    given(
        r#"^"(\w+)" was halted by a failure on order "([\w-]+)" past its park bound, kept as a letter$"#,
        |w, c| Box::pin(async move { halted_past_bound(w, c.arg(0), c.arg(1)).await }),
    ),
    when(
        r"^the letter is replayed and the replay is recorded (applied|failed)$",
        |w, c| Box::pin(async move { the_letter(w, c.arg(0)).await }),
    ),
    when(
        r#"^the letter for order "([\w-]+)" is replayed and the replay is recorded (applied|failed)$"#,
        |w, c| Box::pin(async move { one_letter_replayed(w, c.arg(0), c.arg(1)).await }),
    ),
    when(
        r"^both letters are (replayed and each replay is recorded applied|deleted)$",
        |w, c| Box::pin(async move { both_letters(w, c.arg(0)).await }),
    ),
    when(
        r#"^"(\w+)" is handed the events of orders? "([\w-]+)"(?: and "([\w-]+)")?$"#,
        |w, c| Box::pin(async move { handed_the_events(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    when(
        r#"^"(\w+)" is handed the (\w+) event of order "([\w-]+)"$"#,
        |w, c| Box::pin(async move { handed_the_event(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    when(r"^the runtime restarts(?: and resumes)?$", |w, _| {
        Box::pin(restarts(w))
    }),
    when(
        r#"^a projector "(\w+)" is configured with failure setting (PARK|SKIP|HALT) and park bound (\d+)$"#,
        |w, c| {
            configured(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^the (\w+) event of order "([\w-]+)" is dead-lettered as rejected_events(, and an alert is raised)?$"#,
        |w, c| {
            dead_lettered(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^"(\w+)"'s position on order "([\w-]+)" stays at the (\w+) event, and the (\w+) event of order "[\w-]+" is not handed to it$"#,
        |w, c| {
            stays_at(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^"(\w+)" projects the (\w+) event of order "([\w-]+)"$"#,
        |w, c| {
            projects(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is halted, and no event of order "([\w-]+)" or order "([\w-]+)" is handed to it$"#,
        |w, c| {
            Box::pin(async move { halted_handed_nothing(w, c.arg(0), c.arg(1), c.arg(2)).await })
        },
    ),
    then(
        r#"^"(\w+)" is halted, and an alert is raised naming the park bound$"#,
        |w, c| Box::pin(async move { halted_alerted(w, c.arg(0)).await }),
    ),
    then(
        r#"^no event of any stream is handed to "(\w+)"$"#,
        |w, c| Box::pin(async move { nothing_handed(w, c.arg(0)).await }),
    ),
    then(
        r#"^"(\w+)" is halted, and the (\w+) event of order "([\w-]+)" is not handed to it$"#,
        |w, c| Box::pin(async move { halted_not_handed(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    then(
        r#"^"(\w+)" is not halted, and it is handed the (\w+) event of order "([\w-]+)"$"#,
        |w, c| Box::pin(async move { not_halted_handed(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    then(
        r#"^the stream order "([\w-]+)" stays parked until its letter is cleared$"#,
        |w, c| Box::pin(async move { stays_parked(w, c.arg(0)).await }),
    ),
    then(
        r#"^"(\w+)" projects (\w+), (\w+) and (\w+) of order "([\w-]+)", in that order$"#,
        |w, c| {
            projects_in_order(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    then(
        r#"^"(\w+)"'s position on order "([\w-]+)" passes the (\w+) event$"#,
        |w, c| {
            position_passes(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^"(\w+)" stays halted, and the (\w+) event of order "([\w-]+)" is not handed to it$"#,
        |w, c| Box::pin(async move { stays_halted(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    then(
        r#"^"(\w+)" runs again, and it is handed the (\w+) event of order "([\w-]+)"$"#,
        |w, c| Box::pin(async move { runs_again(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    then(
        r#"^the configuration is refused, and "(\w+)" does not start$"#,
        |w, c| {
            config_refused(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^exactly one dead letter holds the (\w+) event, its reason (\w+) with arg kind "(\w+)"$"#,
        |w, c| {
            one_letter_holds(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^the policy "(\w+)"'s position on order "([\w-]+)" passes the (\w+) event, which is not handed to it again$"#,
        |w, c| {
            passes_not_again(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^"(\w+)" has no parked stream and is not halted$"#,
        |w, c| Box::pin(async move { none_parked(w, c.arg(0)).await }),
    ),
    then(
        r#"^its arg cause is "(\w+)", its arg cause\.(\w+) is "([^"]+)" and its arg cause\.status is "(\w+)"$"#,
        |w, c| {
            cause_args(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^an? (policy|projector) "(\w+)" subscribed to "([\w-]+)" whose (?:failure setting is (SKIP|PARK|HALT)|retry policy has (?:a cap of (\d+) attempts|no cap))$"#,
        |w, c| {
            subscribed_with(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    when(
        r#"^an? (\w+) event for "([\w-]+)" whose payload does not decode is delivered to it$"#,
        |w, c| Box::pin(async move { undecodable_delivered(w, c.arg(0), c.arg(1)).await }),
    ),
    then(r"^the handler is attempted once$", |w, _| {
        attempted_once(w);
        done()
    }),
    then(
        r#"^the handler's position on "([\w-]+)" passes the (\w+) event, and the handler has no parked stream and is not halted$"#,
        |w, c| Box::pin(async move { handler_passes(w, c.arg(0), c.arg(1)).await }),
    ),
    when(
        r#"^an? (\w+) command for order "([\w-]+)" is sent awaiting the decision$"#,
        |w, c| Box::pin(async move { sent_awaiting(w, c.arg(0), c.arg(1)).await }),
    ),
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)" whose failure setting is (SKIP|PARK|HALT), whose business code answers (INVALID_ARGUMENT|ABORTED) with its own key (\w+)$"#,
        |w, c| {
            projector_answers_status(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    when(
        r#"^an? (\w+) event for "([\w-]+)" is delivered to the projector$"#,
        |w, c| Box::pin(async move { delivered_to_projector(w, c.arg(0), c.arg(1)).await }),
    ),
    given(
        r#"^a policy ("\w+" translating from "[\w-]+" to "[\w-]+") whose failure setting is (SKIP|PARK|HALT), whose business code answers an (\w+) event with an? (\w+) command for ("[\w-]+" "[^"]+")$"#,
        |w, c| {
            policy_sending_with_setting(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" translating from "([\w-]+)" to "([\w-]+)" that is served, whose failure setting is (SKIP|PARK|HALT)$"#,
        |w, c| {
            served_policy_with_setting(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^"([\w-]+)"'s coordinator rejects the policy's (\w+) command (INVALID_ARGUMENT as malformed|(?:INTERNAL|INVALID_ARGUMENT) with reason (\w+))$"#,
        |w, c| {
            coordinator_rejects(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^"([\w-]+)"'s business process fails every (\w+) command INTERNAL with reason (\w+)$"#,
        |w, c| {
            destination_fails(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^the failure is dead-lettered with the destination's reason, and an alert is raised$",
        |w, _| {
            lettered_with_destinations_reason(w);
            done()
        },
    ),
    then(
        r#"^the stream order "([\w-]+)" is parked past the (\w+) event for "(\w+)"$"#,
        |w, c| Box::pin(async move { parked_past(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    then(
        r#"^the (\w+) command is dead-lettered as rejected_command with reason (\w+), and an alert is raised$"#,
        |w, c| {
            command_lettered(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^the policy "(\w+)"'s position on order "([\w-]+)" passes the (\w+) event, and the policy is handed the (\w+) event$"#,
        |w, c| {
            passes_and_handed(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^"(\w+)" reports undelivered, with (\d+) undelivered output, and is not halted$"#,
        |w, c| {
            reports_undelivered(w, c.arg(0), c.arg(1));
            done()
        },
    ),
];

fn policy_with_setting(w: &mut Coordinator, name: String, from: String, to: String, said: String) {
    w.policy(&name, &from, &to);
    own(w, &name, mode(&said), None);
}

fn bounded_policy(w: &mut Coordinator, name: String, said: String, bound: u32) {
    w.policy(&name, "order", "inventory");
    own(w, &name, mode(&said), Some(bound));
}

/// Run inline; the default (PARK, a hundred streams) unless a setting is
/// said.
fn projector_with_setting(
    w: &mut Coordinator,
    name: String,
    source: String,
    said: String,
    bound: String,
) {
    run_inline(w, &name, &source);
    if !said.is_empty() {
        own(w, &name, mode(&said), bound.parse().ok());
    }
}

fn business_fails_on(w: &mut Coordinator, name: String, event: String, order: String) {
    fails_on(w, &name, &event, &order);
}

async fn records_one(w: &mut Coordinator, order: String, event: String) {
    records(w, &order, &event).await;
}

async fn has_parked(w: &mut Coordinator, name: String, first: String, second: String) {
    for order in [first, second] {
        fails_on(w, &name, "OrderPlaced", &order);
        records(w, &order, "OrderPlaced").await;
    }
}

async fn was_halted(w: &mut Coordinator, name: String, one: String, first: String, second: String) {
    let orders: Vec<String> = [one, first, second]
        .into_iter()
        .filter(|order| !order.is_empty())
        .collect();
    for order in &orders {
        fails_on(w, &name, "OrderPlaced", order);
        records(w, order, "OrderPlaced").await;
    }
    assert!(halted(w, &name).await, "{name} halted by its letters");
}

/// Two letters past the bound of 1 (orders 1 and 2) halted it, and
/// `order` recorded `event` while it was, dropped.
async fn halted_then_recorded(w: &mut Coordinator, name: String, order: String, event: String) {
    for parked in ["order-1", "order-2"] {
        fails_on(w, &name, "OrderPlaced", parked);
        records(w, parked, "OrderPlaced").await;
    }
    assert!(halted(w, &name).await, "{name} halted past its bound");
    records(w, &order, &event).await;
    let cover = w.cover("order", &order);
    let handed = handed(w, &name);
    assert!(
        !handed.contains(&(cover, event.clone())),
        "halted: {event} dropped, {handed:?}"
    );
}

/// The scenario's handler's letters deleted through the DLQ admin, every
/// one but order `kept`'s.
async fn cleared_but(w: &mut Coordinator, kept: String) {
    let name = the_handler(w);
    let kept = w.cover("order", &kept);
    let others: Vec<Cover> = (kept_streams(w, &name).await.into_iter())
        .filter(|stream| *stream != kept)
        .collect();
    deleted(w, &name, Some(&others)).await;
}

/// The streams of the letters `name` keeps, as the DLQ admin lists them.
async fn kept_streams(w: &Coordinator, name: &str) -> Vec<Cover> {
    let registry = w.registry();
    let kernel = w.kernel(&registry);
    let listed = kernel.list_dead_letters(&w.store, None, usize::MAX);
    (listed.await.expect("listed").into_iter())
        .filter(|stored| stored.source_component == name)
        .map(|stored| stream_of(&stored))
        .collect()
}

async fn recorded_while_halted(w: &mut Coordinator, order: String, event: String) {
    records(w, &order, &event).await;
}

/// An event whose bytes are not its type's (the scenario's events
/// otherwise carry none), written as no command can write it; then the
/// next recorded by a command, whose chain hands the policy the one before
/// it first.
async fn records_undecodable(w: &mut Coordinator, order: String, bad: String, then: String) {
    let cover = w.cover("order", &order);
    let head = w.pages(&cover).len() as u64;
    let page = EventPage {
        sequence: Some(Sequence::at(head)),
        body: Some(event_page::Body::Event(angzarr_embedded::Any {
            type_url: w.type_url("order", &bad),
            value: vec![0xff, 0xff, 0xff].into(),
        })),
        meta: Some(EventMeta {
            correlation_id: cover.root.clone(),
            ..EventMeta::default()
        }),
    };
    w.append_pages(&cover, &[page]);
    records(w, &order, &then).await;
}

fn handler_answers_status(
    w: &mut Coordinator,
    aggregate: String,
    command: String,
    status: String,
    key: String,
    arg: String,
    value: String,
) {
    let grpc = match status.as_str() {
        "INVALID_ARGUMENT" => GrpcCode::InvalidArgument,
        _ => GrpcCode::Aborted,
    };
    let error = CodedError {
        errors: Vec::new(),
        code: key,
        extras: [(arg, value)].into_iter().collect(),
        grpc,
    };
    w.business(&aggregate).rule(Rule {
        input: command,
        once: None,
        refusal: Refusal::Error(error),
    });
}

/// Run inline under the default setting (PARK), failing on `event` of
/// `order`, which it was handed: its stream parked there by one letter,
/// none of its replays recorded.
async fn projector_parked(
    w: &mut Coordinator,
    name: String,
    source: String,
    order: String,
    event: String,
) {
    run_inline(w, &name, &source);
    fails_on(w, &name, &event, &order);
    records(w, &order, &event).await;
    let cover = w.cover("order", &order);
    assert_eq!(
        kept_ids(w, &name, Some(std::slice::from_ref(&cover)))
            .await
            .len(),
        1,
        "parked by one letter"
    );
}

async fn recorded_after(
    w: &mut Coordinator,
    order: String,
    first: String,
    then: String,
    _after: String,
) {
    records(w, &order, &first).await;
    if !then.is_empty() {
        records(w, &order, &then).await;
    }
}

fn business_fixed(w: &mut Coordinator, name: String) {
    mended(w, &name, None);
}

async fn bounded_policy_parked(
    w: &mut Coordinator,
    name: String,
    said: String,
    bound: u32,
    order: String,
) {
    bounded_policy(w, name.clone(), said, bound);
    fails_on(w, &name, "OrderPlaced", &order);
    records(w, &order, "OrderPlaced").await;
    let cover = w.cover("order", &order);
    assert_eq!(
        kept_ids(w, &name, Some(std::slice::from_ref(&cover)))
            .await
            .len(),
        1,
        "parked by one letter"
    );
}

async fn halted_past_bound(w: &mut Coordinator, name: String, order: String) {
    fails_on(w, &name, "OrderPlaced", &order);
    records(w, &order, "OrderPlaced").await;
    assert!(halted(w, &name).await, "{name} halted past its bound");
}

// ------------------------------------------------------------------- whens

/// The scenario's handler's letter on order-1 replayed through the DLQ
/// admin (its delete is readiness's step, which deletes through it too).
async fn the_letter(w: &mut Coordinator, outcome: String) {
    let name = the_handler(w);
    let cover = w.cover("order", "order-1");
    let expected = match outcome.as_str() {
        "applied" => ReplayOutcome::Applied,
        _ => ReplayOutcome::Failed,
    };
    assert_eq!(replayed(w, &name, &cover).await, [expected]);
}

/// A replay recorded applied (the handler lands it, its business code
/// fixed for that order) or failed (its business code failing still).
async fn one_letter_replayed(w: &mut Coordinator, order: String, outcome: String) {
    let name = the_handler(w);
    let expected = match outcome.as_str() {
        "applied" => {
            mended(w, &name, Some(&order));
            ReplayOutcome::Applied
        }
        _ => ReplayOutcome::Failed,
    };
    let cover = w.cover("order", &order);
    assert_eq!(replayed(w, &name, &cover).await, [expected]);
}

/// Every letter of the handler's, each replayed (landing, its business
/// code fixed) or deleted.
async fn both_letters(w: &mut Coordinator, action: String) {
    let name = the_handler(w);
    let orders = ["order-1", "order-3"];
    for order in orders {
        let cover = w.cover("order", order);
        if action == "deleted" {
            cleared(w, &name, &cover).await;
            continue;
        }
        mended(w, &name, Some(order));
        assert_eq!(replayed(w, &name, &cover).await, [ReplayOutcome::Applied]);
    }
}

async fn handed_the_events(w: &mut Coordinator, _name: String, _first: String, _second: String) {
    w.begin();
    w.catch_up_all().await;
}

/// The event recorded, unless a Given did: then what is owed is handed.
async fn handed_the_event(w: &mut Coordinator, _name: String, event: String, order: String) {
    let cover = w.cover("order", &order);
    let held = (w.pages(&cover).iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .any(|any| bare(any) == event);
    if !held {
        return records(w, &order, &event).await;
    }
    w.begin();
    w.catch_up_all().await;
}

pub(crate) async fn restarts(w: &mut Coordinator) {
    w.memory = std::sync::Arc::default();
    w.begin();
    let _resumed = w.resume().await;
}

fn configured(w: &mut Coordinator, name: String, said: String, bound: u32) {
    let body = format!(
        "component:\n  - name: {name}\n    kind: projector\n    language: rust\n    on_handler_failure: {}\n    park_bound: {bound}\n",
        said.to_lowercase()
    );
    let loaded = HostConfig::from_yaml(&stamped(&body), "angzarr.yaml");
    w.row
        .insert("configured".to_string(), format!("{loaded:?}"));
    w.row
        .insert("refused".to_string(), loaded.is_err().to_string());
}

// ------------------------------------------------------------------- thens

fn dead_lettered(w: &mut Coordinator, event: String, order: String, alert: String) {
    let letters = w.log.letters();
    let holds = letters.iter().any(|letter| match &letter.payload {
        Some(Payload::RejectedEvents(book)) => {
            book.cover == Some(w.cover("order", &order)) && event_names(book).contains(&event)
        }
        _ => false,
    });
    assert!(holds, "{event} dead-lettered: {letters:?}");
    if !alert.is_empty() {
        assert!(!w.alerts().is_empty(), "an alert");
    }
}

fn stays_at(w: &mut Coordinator, name: String, order: String, at: String, later: String) {
    let cover = w.cover("order", &order);
    let sequence = sequence_of(w, &cover, &at);
    assert_eq!(w.position(&name, &cover), sequence, "parked at {at}");
    let handed = handed(w, &name);
    assert!(
        !handed.contains(&(cover, later.clone())),
        "{later} handed: {handed:?}"
    );
}

fn projects(w: &mut Coordinator, name: String, event: String, order: String) {
    let cover = w.cover("order", &order);
    let handed = handed(w, &name);
    assert!(
        handed.contains(&(cover, event.clone())),
        "{event} projected: {handed:?}"
    );
}

async fn halted_handed_nothing(w: &mut Coordinator, name: String, first: String, second: String) {
    assert!(halted(w, &name).await, "{name} halted");
    let handed = handed(w, &name);
    let (first, second) = (w.cover("order", &first), w.cover("order", &second));
    let to_first = handed.iter().filter(|(s, _)| *s == first).count();
    assert!(to_first <= 1, "only the failed event: {handed:?}");
    assert!(!handed.iter().any(|(s, _)| *s == second), "{handed:?}");
}

async fn halted_alerted(w: &mut Coordinator, name: String) {
    assert!(halted(w, &name).await, "{name} halted");
    let alerts = w.logged.of(angzarr_embedded::log::HANDLER);
    let named = alerts.iter().any(|event| {
        let text = format!("{event:?}");
        text.contains(angzarr_embedded::log::PARK_BOUND) && text.contains(&name)
    });
    assert!(named, "an alert naming the park bound: {alerts:?}");
}

/// Nothing more is handed: an event recorded on a stream it never saw
/// is not handed to it.
async fn nothing_handed(w: &mut Coordinator, name: String) {
    let before = handed(w, &name);
    records(w, "order-4", "OrderPlaced").await;
    w.catch_up_all().await;
    assert_eq!(handed(w, &name), before, "nothing more handed");
}

async fn halted_not_handed(w: &mut Coordinator, name: String, event: String, order: String) {
    assert!(halted(w, &name).await, "{name} halted");
    let cover = w.cover("order", &order);
    let handed = handed(w, &name);
    assert!(
        !handed.contains(&(cover, event.clone())),
        "{event} handed: {handed:?}"
    );
}

async fn not_halted_handed(w: &mut Coordinator, name: String, event: String, order: String) {
    assert!(!halted(w, &name).await, "{name} not halted");
    let cover = w.cover("order", &order);
    let handed = handed(w, &name);
    assert!(
        handed.contains(&(cover, event.clone())),
        "{event} handed: {handed:?}"
    );
}

/// Still parked: the position at the letter's event, and a catch-up
/// hands it nothing there.
async fn stays_parked(w: &mut Coordinator, order: String) {
    let name = w.policies.last().expect("a policy").name.clone();
    let cover = w.cover("order", &order);
    assert_eq!(kept(w, &name, &cover).await.len(), 1, "its letter stands");
    let before = handed(w, &name);
    w.catch_up_all().await;
    assert_eq!(handed(w, &name), before, "nothing handed while parked");
    assert_eq!(
        w.position(&name, &cover),
        sequence_of(w, &cover, "OrderPlaced")
    );
}

fn projects_in_order(
    w: &mut Coordinator,
    name: String,
    a: String,
    b: String,
    c: String,
    order: String,
) {
    let cover = w.cover("order", &order);
    let handed: Vec<String> = (handed(w, &name).into_iter())
        .filter(|(s, _)| *s == cover)
        .map(|(_, event)| event)
        .collect();
    assert_eq!(handed, [a, b, c]);
}

fn position_passes(w: &mut Coordinator, name: String, order: String, event: String) {
    let cover = w.cover("order", &order);
    let at = sequence_of(w, &cover, &event);
    assert!(w.position(&name, &cover) > at, "past {event}");
}

async fn stays_halted(w: &mut Coordinator, name: String, event: String, order: String) {
    halted_not_handed(w, name, event, order).await;
}

async fn runs_again(w: &mut Coordinator, name: String, event: String, order: String) {
    not_halted_handed(w, name, event, order).await;
}

fn config_refused(w: &mut Coordinator, _name: String) {
    let loaded = w.row.get("configured").cloned().unwrap_or_default();
    assert_eq!(
        w.row.get("refused").map(String::as_str),
        Some("true"),
        "{loaded}"
    );
    assert!(loaded.contains("component[0].park_bound"), "{loaded}");
}

fn one_letter_holds(w: &mut Coordinator, event: String, reason: String, kind: String) {
    let letters = w.log.letters();
    let holding: Vec<_> = (letters.iter())
        .filter(|letter| match &letter.payload {
            Some(Payload::RejectedEvents(book)) => event_names(book).contains(&event),
            _ => false,
        })
        .collect();
    assert_eq!(holding.len(), 1, "{letters:?}");
    let why = format!("{:?}", holding[0]);
    assert!(why.contains(&reason) && why.contains(&kind), "{why}");
}

fn passes_not_again(w: &mut Coordinator, name: String, order: String, event: String) {
    let cover = w.cover("order", &order);
    let at = sequence_of(w, &cover, &event);
    assert!(w.position(&name, &cover) > at, "past {event}");
    let again = (handed_to_policy(w, &name).iter())
        .filter(|(s, e)| *s == cover && *e == event)
        .count();
    assert!(again <= 1, "handed once at most");
}

async fn none_parked(w: &mut Coordinator, name: String) {
    for order in ["order-1"] {
        let cover = w.cover("order", order);
        let stream = StreamRef::try_from(&cover).expect("a stream");
        let letters = (w.store.letter_reads()).expect("the store keeps letters");
        let parked = angzarr_embedded::angzarr_ports::parked(letters, &name, stream);
        assert!(!parked.await.expect("read"), "{order} parked");
    }
    assert!(!halted(w, &name).await, "{name} not halted");
}

fn cause_args(w: &mut Coordinator, cause: String, arg: String, value: String, status: String) {
    let crate::tests::answer::Answered::Failed { args, .. } = w.answer() else {
        panic!("a failure: {:?}", w.answer());
    };
    assert_eq!(args.get("cause"), Some(&cause), "{args:?}");
    assert_eq!(args.get(&format!("cause.{arg}")), Some(&value), "{args:?}");
    assert_eq!(args.get("cause.status"), Some(&status), "{args:?}");
}

// ------------------------------------------- a trigger that does not decode

/// The scenario's one handler: its inline projector, or else its policy.
pub(crate) fn the_handler(w: &Coordinator) -> String {
    match w.readied.inline.first() {
        Some(projector) => projector.name.clone(),
        None => w.policies.last().expect("a handler").name.clone(),
    }
}

/// A policy, or a projector run inline, of `source`: its own failure
/// setting, or its retry policy (a cap of `n` attempts is `n - 1`
/// retries; no cap, none: the kernel retries at most its cap).
fn subscribed_with(
    w: &mut Coordinator,
    kind: String,
    name: String,
    source: String,
    said: String,
    cap: String,
) {
    match kind.as_str() {
        "policy" => drop(w.policy(&name, &source, "inventory")),
        _ => drop(run_inline(w, &name, &source)),
    }
    if !said.is_empty() {
        own(w, &name, mode(&said), None);
    }
    let attempts: u32 = cap.parse().unwrap_or(1);
    w.retry = angzarr_embedded::OnRetryable {
        max_retries: attempts - 1,
        ..w.retry
    };
}

/// Written whole, its bytes not its type's, then handed by a catch-up.
async fn undecodable_delivered(w: &mut Coordinator, event: String, order: String) {
    w.speak_of(&order);
    let cover = w.cover("order", &order);
    let page = EventPage {
        sequence: Some(Sequence::at(w.pages(&cover).len() as u64)),
        body: Some(event_page::Body::Event(angzarr_embedded::Any {
            type_url: w.type_url("order", &event),
            value: vec![0xff, 0xff, 0xff].into(),
        })),
        meta: Some(EventMeta {
            correlation_id: cover.root.clone(),
            ..EventMeta::default()
        }),
    };
    w.append_pages(&cover, &[page]);
    w.begin();
    w.catch_up_all().await;
}

fn attempted_once(w: &mut Coordinator) {
    let name = the_handler(w);
    let attempts = match inline_named(w, &name) {
        Some(projector) => *projector.attempts.lock().unwrap(),
        None => {
            let def = (w.policies.iter()).find(|def| def.name == name);
            locked(&def.expect("the policy").script).sources.len()
        }
    };
    assert_eq!(attempts, 1, "{name} attempted once");
}

async fn handler_passes(w: &mut Coordinator, order: String, event: String) {
    let name = the_handler(w);
    let cover = w.cover("order", &order);
    let at = sequence_of(w, &cover, &event);
    assert!(w.position(&name, &cover) > at, "past {event}");
    none_parked(w, name).await;
}

// ------------------------------------------- a component's own runtime status

async fn sent_awaiting(w: &mut Coordinator, command: String, order: String) {
    w.speak_of(&order);
    w.begin();
    let cover = w.cover("order", &order);
    let book = w.command(&cover, &command);
    w.handle(book).await;
}

/// Run inline, failing every book it is handed with its own `status`.
fn projector_answers_status(
    w: &mut Coordinator,
    name: String,
    source: String,
    said: String,
    status: String,
    key: String,
) {
    let grpc = match status.as_str() {
        "INVALID_ARGUMENT" => GrpcCode::InvalidArgument,
        _ => GrpcCode::Aborted,
    };
    let every = CodedError {
        errors: Vec::new(),
        code: key,
        extras: Default::default(),
        grpc,
    };
    *run_inline(w, &name, &source).every.lock().unwrap() = Some(every);
    own(w, &name, mode(&said), None);
}

async fn delivered_to_projector(w: &mut Coordinator, event: String, order: String) {
    w.speak_of(&order);
    records(w, &order, &event).await;
}

// ------------------------------------------- an output its destination fails

/// `name` answers `on` with `command` for `aggregate` `root`.
fn sends(
    w: &mut Coordinator,
    name: &str,
    on: &str,
    command: &str,
    (aggregate, root): (&str, &str),
) {
    let def = (w.policies.iter()).find(|def| def.name == name);
    let script = &def.unwrap_or_else(|| panic!("a policy {name}")).script;
    locked(script)
        .reactions
        .push(crate::tests::policy::Reaction {
            on: on.to_string(),
            aggregate: aggregate.to_string(),
            command: command.to_string(),
            arm: crate::tests::policy::Arm::Command,
            root: crate::tests::policy::Root::Named(root.to_string()),
        });
}

fn policy_sending_with_setting(
    w: &mut Coordinator,
    header: Header,
    said: String,
    on: String,
    command: String,
    to: Address,
) {
    w.policy(&header.name, &header.input, &header.output);
    own(w, &header.name, mode(&said), None);
    sends(w, &header.name, &on, &command, (&to.aggregate, &to.root));
}

/// Run inline, as every policy here is; the command it sends for the
/// trigger is `ReserveStock`, for "inventory" "inv-7".
/// The policy `name`, under its setting `said`: the feature runs on a
/// served bus ([`crate::served`]), where a setting applies.
fn served_policy_with_setting(
    w: &mut Coordinator,
    name: String,
    from: String,
    to: String,
    said: String,
) {
    w.policy(&name, &from, &to);
    own(w, &name, mode(&said), None);
}

/// The destination's coordinator's own answer, under a key of
/// `AngzarrReason`: never remapped, as a business handler's own
/// INVALID_ARGUMENT is (decision 14.163).
fn coordinator_rejects(
    w: &mut Coordinator,
    aggregate: String,
    command: String,
    said: String,
    reason: String,
) {
    use angzarr_embedded::v1::AngzarrReason;
    let name = w.policies.last().expect("a policy").name.clone();
    sends(w, &name, "OrderPlaced", &command, (&aggregate, "inv-7"));
    let reason = match reason.is_empty() {
        true => AngzarrReason::NotItsStream.as_str_name().to_string(),
        false => reason,
    };
    let grpc = match said.starts_with("INTERNAL") {
        true => GrpcCode::Internal,
        false => GrpcCode::InvalidArgument,
    };
    w.row
        .insert("destination_reason".to_string(), reason.clone());
    let error = CodedError {
        errors: Vec::new(),
        code: reason,
        extras: Default::default(),
        grpc,
    };
    w.business(&aggregate).rule(Rule {
        input: command,
        once: None,
        refusal: Refusal::Error(error),
    });
}

fn destination_fails(w: &mut Coordinator, aggregate: String, command: String, reason: String) {
    w.business(&aggregate).rule(Rule {
        input: command,
        once: None,
        refusal: Refusal::Error(crate::tests::policy::internal(&reason)),
    });
}

fn lettered_with_destinations_reason(w: &mut Coordinator) {
    let reason = w.row.get("destination_reason").cloned().expect("a reason");
    let letters = w.log.letters();
    let with = (letters.iter())
        .filter_map(crate::tests::outcomes::reason_of)
        .any(|why| why.code == reason);
    assert!(with, "a letter under {reason}: {letters:?}");
    assert!(!w.alerts().is_empty(), "an alert");
}

/// Parked by its park mark where the outbox write left the position: just
/// past `event` (decisions 14.168 and 14.171).
async fn parked_past(w: &mut Coordinator, order: String, event: String, name: String) {
    let cover = w.cover("order", &order);
    let at = sequence_of(w, &cover, &event);
    assert_eq!(w.position(&name, &cover), at + 1, "past {event}");
    let stream = StreamRef::try_from(&cover).expect("a stream");
    let letters = (w.store.letter_reads()).expect("the store keeps letters");
    let parked = angzarr_embedded::angzarr_ports::parked(letters, &name, stream);
    assert!(parked.await.expect("read"), "parked by its park mark");
}

fn command_lettered(w: &mut Coordinator, command: String, reason: String) {
    let letters = w.log.letters();
    let held = letters.iter().any(|letter| match &letter.payload {
        Some(Payload::RejectedCommand(book)) => {
            let named = (book.page.as_ref())
                .and_then(|page| page.payload.as_ref())
                .is_some_and(|any| bare(any) == command);
            named && crate::tests::outcomes::reason_of(letter).is_some_and(|why| why.code == reason)
        }
        _ => false,
    });
    assert!(held, "{command} under {reason}: {letters:?}");
    assert!(!w.alerts().is_empty(), "an alert");
}

fn passes_and_handed(
    w: &mut Coordinator,
    name: String,
    order: String,
    event: String,
    next: String,
) {
    let cover = w.cover("order", &order);
    assert!(
        w.position(&name, &cover) > sequence_of(w, &cover, &event),
        "past {event}"
    );
    let handed = handed_to_policy(w, &name);
    assert!(
        handed.contains(&(cover, next.clone())),
        "{next} handed: {handed:?}"
    );
}

fn reports_undelivered(w: &mut Coordinator, name: String, outputs: u64) {
    use angzarr_embedded::v1::ReadinessCondition;
    crate::tests::readiness::read(w, &name);
    let read = crate::tests::readiness::the_read(w);
    let conditions: Vec<_> = read.conditions().collect();
    assert_eq!(conditions, [ReadinessCondition::Undelivered], "{read:?}");
    assert_eq!(read.undelivered_outputs, outputs, "{read:?}");
}
