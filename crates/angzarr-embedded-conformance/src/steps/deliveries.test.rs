//! Thens about what business code was delivered (`HandleRequest`, decision
//! 14.98): how often, the history and its head, the snapshot, and the
//! input's expected sequence as sent.

use angzarr_embedded::v1::command_page;

use crate::tests::bind::{done, then, Binding, Captures as _};
use crate::tests::business::Delivered;
use crate::tests::world::Coordinator;

/// A delivery's head: its history's next sequence.
pub(crate) fn head(delivered: &Delivered) -> u64 {
    delivered.history().map_or(0, |events| events.head())
}

/// A delivery's input's expected sequence, as its client sent it
/// (`ClientProvenance.handling`; decision 14.79).
pub(crate) fn expected(delivered: &Delivered) -> Option<u64> {
    let page = delivered.command()?.command.as_ref()?.page.as_ref()?;
    match page.provenance.as_ref()? {
        command_page::Provenance::Client(client) => client
            .handling
            .as_ref()
            .and_then(|h| h.expected_sequence.as_ref())
            .map(|at| at.sequence),
        command_page::Provenance::Produced(_) => None,
    }
}

/// The order aggregate's deliveries.
fn seen(w: &mut Coordinator) -> Vec<Delivered> {
    w.business("order").delivered()
}

/// The last delivery.
fn last(w: &mut Coordinator) -> Delivered {
    seen(w).pop().expect("business code was invoked")
}

/// A count as a scenario says it.
fn count(text: &str) -> usize {
    match text {
        "once" => 1,
        "twice" => 2,
        n => n.trim_end_matches(" times").parse().expect("a count"),
    }
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    then(
        r"^(?:business code is not invoked|the command is not delivered to business code|the refusal is the coordinator's: business code is not invoked)$",
        |w, _| {
            not_invoked(w);
            done()
        },
    ),
    then(r"^business code is invoked$", |w, _| {
        invoked(w);
        done()
    }),
    then(
        r"^(?:business code|the ingest handler|the handler) is invoked (once|twice|\d+ times)$",
        |w, c| {
            invoked_times(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^business code is invoked twice, the second time against the head at sequence (\d+)$",
        |w, c| {
            second_against(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^(?:business code|the ingest handler|the handler) is invoked (\d+) times, each time against a newer head$",
        |w, c| {
            newer_heads(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^business code is invoked with the stream's history up to its head at sequence (\d+)$",
        |w, c| {
            history_to_head(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^business code receives the command with no expected sequence$",
        |w, _| {
            no_expected(w);
            done()
        },
    ),
    then(
        r"^business code receives the command with expected sequence (\d+), equal to the history's next_sequence$",
        |w, c| {
            expected_at_head(w, c.arg(0));
            done()
        },
    ),
    then(r"^business code receives no snapshot$", |w, _| {
        no_snapshot(w);
        done()
    }),
];

fn not_invoked(w: &mut Coordinator) {
    // No aggregate's business code, the order's or another's.
    let names: Vec<String> = w.aggregates.keys().cloned().collect();
    for name in names {
        let delivered = w.business(&name).delivered();
        assert!(delivered.is_empty(), "{name}: {delivered:?}");
    }
}

fn invoked(w: &mut Coordinator) {
    assert!(!seen(w).is_empty());
}

fn invoked_times(w: &mut Coordinator, times: String) {
    assert_eq!(seen(w).len(), count(&times));
}

fn second_against(w: &mut Coordinator, at: u64) {
    let seen = seen(w);
    assert_eq!(seen.len(), 2);
    assert_eq!(head(&seen[1]), at);
}

fn newer_heads(w: &mut Coordinator, times: usize) {
    let heads: Vec<u64> = seen(w).iter().map(head).collect();
    assert_eq!(heads.len(), times);
    assert!(
        heads.windows(2).all(|p| p[0] < p[1]),
        "each newer: {heads:?}"
    );
}

fn history_to_head(w: &mut Coordinator, at: u64) {
    let delivered = last(w);
    assert_eq!(head(&delivered), at);
    let pages = delivered
        .history()
        .map(|h| h.pages.clone())
        .unwrap_or_default();
    assert_eq!(
        pages.iter().map(|p| p.plain_sequence()).collect::<Vec<_>>(),
        (0..at).collect::<Vec<_>>()
    );
}

fn no_expected(w: &mut Coordinator) {
    assert_eq!(expected(&last(w)), None, "the coordinator stamps none");
}

fn expected_at_head(w: &mut Coordinator, sequence: u64) {
    let delivered = last(w);
    assert_eq!(expected(&delivered), Some(sequence));
    assert_eq!(head(&delivered), sequence);
}

fn no_snapshot(w: &mut Coordinator) {
    assert!(last(w)
        .history()
        .and_then(|e| e.snapshot.as_ref())
        .is_none());
}
