//! concurrency.feature's conflict modes (pipeline.md §5): what a command's
//! descriptor names (its conflict mode, the refusals it lists) and its
//! events' (the types each commutes with), the window cap, the window
//! business code is handed, and a policy's command, decided at the head.

use angzarr_embedded::v1::{command_page, ConflictMode, EventRef, Produced, Sequence};

use crate::tests::answer::Answered;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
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

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r"^(\w+)'s \(command\) declaration names (?:no conflict mode|conflict mode (\w+))$",
        |w, c| {
            names_conflict(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r"^(\w+)'s \(command\) declaration names conflict mode (\w+), and (\w+) is declared to commute with no event$",
        |w, c| {
            names_conflict(w, c.arg(0), c.arg(1));
            w.business("order").commutes(&c.arg::<String>(2), &[]);
            done()
        },
    ),
    given(
        r"^a reactor's (\w+) command, sent because of an event of the same order, with produced provenance and expected sequence (\d+)$",
        |w, c| {
            reactors_command(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r"^(\w+)'s \(command\) declaration names the refusal (\w+) in its refuses$",
        |w, c| {
            names_refusal(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r"^the (\w+) event's options declare it commutes with (\w+)(?: only)?$",
        |w, c| {
            commutes(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(r"^the coordinator's window cap is (\d+)$", |w, c| {
        window_cap(w, c.arg(0));
        done()
    }),
    given(
        r#"^another write to the "order" stream lands an? (\w+) event at sequence \d+ after the command is loaded and before it is written$"#,
        |w, c| {
            another_event_lands(w, c.arg(0));
            done()
        },
    ),
    given(
        r"^business code refuses it with an? (\w+) refusal$",
        |w, c| {
            refuses_it(w, c.arg(0));
            done()
        },
    ),
    given(
        r"^a policy's (\w+) command, with produced provenance and no expected sequence$",
        |w, c| {
            produced_command(w, c.arg(0));
            done()
        },
    ),
    when(
        r"^the policy's coordinator sends the command through Handle$",
        |w, _| Box::pin(policy_sends(w)),
    ),
    then(
        r"^business code is invoked once, with the state at the head at sequence (\d+)$",
        |w, c| {
            once_at_head(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^business code is invoked once, with an empty window$",
        |w, _| {
            once_empty_window(w);
            done()
        },
    ),
    then(r"^business code is invoked once, at the head$", |w, _| {
        once_at_the_head(w);
        done()
    }),
    then(
        r"^it is handed the window of the (\w+) event at sequence (\d+) and the (\w+) event at sequence (\d+)$",
        |w, c| {
            handed_window(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r"^business code is invoked twice, the second time at the head at sequence (\d+)$",
        |w, c| {
            twice_at_head(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^the second time it is handed the window of the events at sequences (\d+) and (\d+), with the state at the head at sequence (\d+)$",
        |w, c| {
            second_window(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^it is answered (\w+) with reason (\w+), (expected .+), and (business code is not invoked|nothing is persisted)$",
        |w, c| {
            let no_effect: String = c.arg(3);
            crate::tests::outcomes::answered_with_reason(w, c.arg(0), c.arg(1), c.arg(2));
            crate::tests::outcomes::assert_nothing_persisted(w);
            if no_effect == "business code is not invoked" {
                assert_eq!(seen(w), [], "never invoked");
            }
            done()
        },
    ),
    then(r"^its events are persisted from sequence (\d+)$", |w, c| {
        persisted_from(w, c.arg(0));
        done()
    }),
    then(
        r"^(?:the answer is a status, not a refused answer|the client is answered with an error status)$",
        |w, _| {
            a_status(w);
            done()
        },
    ),
    then(
        r"^the answer is OK and refused, carrying the (\w+) refusal$",
        |w, c| {
            refused_carrying(w, c.arg(0));
            done()
        },
    ),
];

fn names_conflict(w: &mut Coordinator, command: String, conflict: String) {
    w.business("order").conflict(&command, mode(&conflict));
}

fn names_refusal(w: &mut Coordinator, command: String, refusal: String) {
    w.business("order").declare_refusal(&command, &refusal);
}

fn commutes(w: &mut Coordinator, event: String, other: String) {
    w.business("order").commutes(&event, &[other.as_str()]);
}

fn window_cap(w: &mut Coordinator, cap: u64) {
    w.window_cap = Some(cap);
}

fn another_event_lands(w: &mut Coordinator, event: String) {
    w.business("order")
        .nth(1, |a| a.race = Some(Race::SameStreamEvent(event)));
}

fn refuses_it(w: &mut Coordinator, refusal: String) {
    w.business("order")
        .every(|a| a.refuse = Some(rejection(&package("order"), &refusal)));
}

/// A command a policy produced for the order stream: produced provenance
/// (its cause a payment event), stating no expected sequence.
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

/// A command a reactor produced for the order stream because of that
/// stream's own first event, expecting it to be at `expected`.
fn reactors_command(w: &mut Coordinator, name: String, expected: u64) {
    let cover = w.order();
    let mut book = w.command(&cover, &name);
    if let Some(page) = book.page.as_mut() {
        page.provenance = Some(command_page::Provenance::Produced(Produced {
            causation: Some(EventRef {
                stream: Some(cover),
                sequence: Some(Sequence::at(0)),
            }),
            component: "OrderDesk".to_string(),
            depth: 1,
        }));
        page.expected_sequence = Some(Sequence::at(expected));
    }
    w.pending.push(book.into());
}

/// The policy's coordinator is this kernel: its trigger, recorded on the
/// policy's source, runs the step that sends the command through Handle.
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

fn once_at_head(w: &mut Coordinator, at: u64) {
    let seen = seen(w);
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(head(&seen[0]), at);
}

fn once_empty_window(w: &mut Coordinator) {
    let seen = seen(w);
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(window(&seen[0]), []);
}

/// The head is the stream's: the history business code is handed ends
/// there.
fn once_at_the_head(w: &mut Coordinator) {
    let seen = seen(w);
    assert_eq!(seen.len(), 1, "{seen:?}");
    let cover = w.order();
    assert_eq!(head(&seen[0]), w.pages(&cover).len() as u64);
}

fn handed_window(w: &mut Coordinator, first: String, a: u64, second: String, b: u64) {
    let seen = seen(w);
    assert_eq!(
        window(seen.last().expect("a delivery")),
        [(first, a), (second, b)]
    );
}

fn twice_at_head(w: &mut Coordinator, at: u64) {
    let seen = seen(w);
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert_eq!(head(&seen[1]), at);
}

fn second_window(w: &mut Coordinator, a: u64, b: u64, at: u64) {
    let seen = seen(w);
    assert_eq!(seen.len(), 2, "{seen:?}");
    let sequences: Vec<u64> = window(&seen[1]).into_iter().map(|(_, s)| s).collect();
    assert_eq!(sequences, [a, b]);
    assert_eq!(head(&seen[1]), at);
}

fn persisted_from(w: &mut Coordinator, from: u64) {
    let cover = w.order();
    let persisted = w.persisted(&cover);
    let first = persisted.first().expect("events persisted");
    assert_eq!(first.plain_sequence(), from, "{persisted:?}");
}

fn a_status(w: &mut Coordinator) {
    assert!(w.answer().status().is_some(), "{:?}", w.answer());
}

fn refused_carrying(w: &mut Coordinator, refusal: String) {
    match w.answer() {
        Answered::Refused(object) => assert_eq!(bare(&object), refusal),
        other => panic!("refused, not {other:?}"),
    }
}
