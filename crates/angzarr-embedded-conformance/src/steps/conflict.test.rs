//! concurrency.feature's conflict modes (pipeline.md §5): what a command's
//! descriptor names (its conflict mode, the refusals it lists) and its
//! events' (the types each commutes with), the window cap, the window
//! business code is handed, and a policy's command, decided at the head.

use cucumber::{given, then, when};

use angzarr_embedded::v1::{command_page, ConflictMode, EventRef, Produced, Sequence};

use crate::tests::answer::Answered;
use crate::tests::business::{rejection, Delivered, Race};
use crate::tests::deliveries::head;
use crate::tests::policy::{bare, locked};
use crate::tests::world::{package, Coordinator};

/// A conflict mode by its spec name; STRICT is the unset one.
fn mode(name: &str) -> ConflictMode {
    match name {
        "" | "STRICT" => ConflictMode::Unspecified,
        "AGGREGATE_HANDLES" => ConflictMode::AggregateHandles,
        "COMMUTATIVE" => ConflictMode::Commutative,
        other => panic!("no conflict mode {other}"),
    }
}

#[given(
    regex = r"^(\w+)'s \(command\) declaration names (?:no conflict mode|conflict mode (\w+))$"
)]
fn names_conflict(w: &mut Coordinator, command: String, conflict: String) {
    w.business("order").conflict(&command, mode(&conflict));
}

#[given(regex = r"^(\w+)'s \(command\) declaration names the refusal (\w+) in its refuses$")]
fn names_refusal(w: &mut Coordinator, command: String, refusal: String) {
    w.business("order").declare_refusal(&command, &refusal);
}

#[given(regex = r"^the (\w+) event's options declare it commutes with (\w+)(?: only)?$")]
fn commutes(w: &mut Coordinator, event: String, other: String) {
    w.business("order").commutes(&event, &[other.as_str()]);
}

#[given(regex = r"^the coordinator's window cap is (\d+)$")]
fn window_cap(w: &mut Coordinator, cap: u64) {
    w.window_cap = Some(cap);
}

#[given(
    regex = r#"^another write to the "order" stream lands an? (\w+) event at sequence \d+ after the command is loaded and before it is written$"#
)]
fn another_event_lands(w: &mut Coordinator, event: String) {
    w.business("order")
        .nth(1, |a| a.race = Some(Race::SameStreamEvent(event)));
}

#[given(regex = r"^business code refuses it with an? (\w+) refusal$")]
fn refuses_it(w: &mut Coordinator, refusal: String) {
    w.business("order")
        .every(|a| a.refuse = Some(rejection(&package("order"), &refusal)));
}

/// A command a policy produced for the order stream: produced provenance
/// (its cause a payment event), so no Handling and no expected sequence
/// (decision 14.122).
#[given(regex = r"^a policy's (\w+) command, with produced provenance and so no Handling$")]
fn produced_command(w: &mut Coordinator, name: String) {
    let cover = w.order();
    let mut book = w.command(&cover, &name);
    if let Some(page) = book.page.as_mut() {
        page.provenance = Some(command_page::Provenance::Produced(Produced {
            causation: Some(EventRef {
                stream: Some(w.cover("payment", "p-1")),
                sequence: Some(Sequence::at(0)),
            }),
            component: "PaymentToOrder".to_string(),
            depth: 1,
        }));
    }
    w.pending.push(book.into());
}

/// The policy's coordinator is this kernel: its trigger, recorded on the
/// policy's source, runs the step that sends the command through Handle.
#[when("the policy's coordinator sends the command through Handle")]
async fn policy_sends(w: &mut Coordinator) {
    let def = w.policies.last().expect("a policy");
    let on = locked(&def.script).reactions[0].on.clone();
    let cover = w.cover(&def.inputs[0].clone(), "p-1");
    w.begin();
    w.record(&cover, &on, None).await;
}

/// The order aggregate's deliveries since the first when.
fn seen(w: &mut Coordinator) -> Vec<Delivered> {
    w.business("order").delivered()
}

/// `delivered`'s window: the type and sequence of each of its events.
fn window(delivered: &Delivered) -> Vec<(String, u64)> {
    let request = delivered.command().expect("a command");
    (request.window.iter())
        .map(|page| {
            let name = angzarr_embedded::angzarr_router::page_event(page)
                .map(bare)
                .unwrap_or_default();
            (name, page.plain_sequence())
        })
        .collect()
}

#[then(regex = r"^business code is invoked once, with the state at the head at sequence (\d+)$")]
fn once_at_head(w: &mut Coordinator, at: u64) {
    let seen = seen(w);
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(head(&seen[0]), at);
}

#[then("business code is invoked once, with an empty window")]
fn once_empty_window(w: &mut Coordinator) {
    let seen = seen(w);
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(window(&seen[0]), []);
}

/// The head is the stream's: the history business code is handed ends
/// there.
#[then("business code is invoked once, at the head")]
fn once_at_the_head(w: &mut Coordinator) {
    let seen = seen(w);
    assert_eq!(seen.len(), 1, "{seen:?}");
    let cover = w.order();
    assert_eq!(head(&seen[0]), w.pages(&cover).len() as u64);
}

#[then(
    regex = r"^it is handed the window of the (\w+) event at sequence (\d+) and the (\w+) event at sequence (\d+)$"
)]
fn handed_window(w: &mut Coordinator, first: String, a: u64, second: String, b: u64) {
    let seen = seen(w);
    assert_eq!(
        window(seen.last().expect("a delivery")),
        [(first, a), (second, b)]
    );
}

#[then(regex = r"^business code is invoked twice, the second time at the head at sequence (\d+)$")]
fn twice_at_head(w: &mut Coordinator, at: u64) {
    let seen = seen(w);
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert_eq!(head(&seen[1]), at);
}

#[then(
    regex = r"^the second time it is handed the window of the events at sequences (\d+) and (\d+), with the state at the head at sequence (\d+)$"
)]
fn second_window(w: &mut Coordinator, a: u64, b: u64, at: u64) {
    let seen = seen(w);
    assert_eq!(seen.len(), 2, "{seen:?}");
    let sequences: Vec<u64> = window(&seen[1]).into_iter().map(|(_, s)| s).collect();
    assert_eq!(sequences, [a, b]);
    assert_eq!(head(&seen[1]), at);
}

#[then(regex = r"^its events are persisted from sequence (\d+)$")]
fn persisted_from(w: &mut Coordinator, from: u64) {
    let cover = w.order();
    let persisted = w.persisted(&cover);
    let first = persisted.first().expect("events persisted");
    assert_eq!(first.plain_sequence(), from, "{persisted:?}");
}

#[then(
    regex = r"^(?:the answer is a status, not a refused answer|the client is answered with an error status)$"
)]
fn a_status(w: &mut Coordinator) {
    assert!(w.answer().status().is_some(), "{:?}", w.answer());
}

#[then(regex = r"^the answer is OK and refused, carrying the (\w+) refusal$")]
fn refused_carrying(w: &mut Coordinator, refusal: String) {
    match w.answer() {
        Answered::Refused(object) => assert_eq!(bare(&object), refusal),
        other => panic!("refused, not {other:?}"),
    }
}

/// A command its destination fails to the race cap is the destination's
/// failure, never the sender's (decision 14.163): the policy moves past
/// its trigger whatever its setting, and its letter, the command's,
/// counts against it as the sender, UNDELIVERED (decision 14.159).
#[then(
    regex = r#"^the policy "(\w+)"'s position passes the (\w+) event, and it reports undelivered$"#
)]
fn sender_past_and_undelivered(w: &mut Coordinator, name: String, _event: String) {
    let def = w.policies.last().expect("a policy");
    let cover = w.cover(&def.inputs[0].clone(), "p-1");
    let head = w.pages(&cover).len() as u64;
    assert_eq!(w.position(&name, &cover), head, "past its trigger");
    crate::tests::readiness::read(w, &name);
    let read = crate::tests::readiness::the_read(w);
    assert!(
        read.conditions()
            .any(|c| c == angzarr_embedded::v1::ReadinessCondition::Undelivered),
        "undelivered: {read:?}"
    );
}
