//! state_building.feature's kernel part: the EventBook the coordinator
//! assembles for a delivery, its usable snapshot and only the pages after
//! it, and its next_sequence, which the kernel computes from the stream's
//! head and business code reads (C-0295 to C-0298; C-0287 is bound in
//! `steps/facts.test.rs`). The fold of that book is business code's
//! (`tags::UNBOUND_FOLD`).
//!
//! A scenario describes the book business code is handed; the binding
//! stores the stream that the kernel assembles into that book (a snapshot
//! at S covers the events to S, so the stream holds them), delivers a
//! command to it, and checks the book handed is the one described before
//! reading its next_sequence.

use cucumber::{given, then, when};

use crate::tests::world::Coordinator;

/// The EventBook a scenario describes: the sequence of its snapshot, if it
/// has one, and of each of its events.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Described {
    snapshot: Option<u64>,
    events: Vec<u64>,
}

/// The order stream holding the events to `last` (none for `None`), with
/// a usable snapshot at `snapshot`, if any: what the kernel assembles into
/// the book of `snapshot` and the events after it.
fn stored(w: &mut Coordinator, snapshot: Option<u64>, last: Option<u64>) {
    let cover = w.order();
    let head = last.max(snapshot).map_or(0, |last| last + 1);
    w.write(&cover, &vec!["ItemAdded"; head as usize]);
    if let Some(sequence) = snapshot {
        let (state_type, version) = {
            let order = w.aggregate("order");
            (
                format!("/{}", order.state_type),
                order.rules_version.clone(),
            )
        };
        w.snapshot(&cover, sequence, &state_type, &version);
    }
    let first = snapshot.map_or(0, |sequence| sequence + 1);
    w.described = Some(Described {
        snapshot,
        events: last.map_or(Vec::new(), |last| (first..=last).collect()),
    });
}

#[given("an EventBook with no events and no snapshot")]
fn empty_book(w: &mut Coordinator) {
    stored(w, None, None);
}

#[given(regex = r"^an EventBook with events up to sequence (\d+)$")]
fn events_book(w: &mut Coordinator, last: u64) {
    stored(w, None, Some(last));
}

#[given(regex = r"^an EventBook with snapshot at sequence (\d+) and no events$")]
fn snapshot_book(w: &mut Coordinator, snapshot: u64) {
    stored(w, Some(snapshot), None);
}

#[given(regex = r"^an EventBook with snapshot at (\d+) and events up to (\d+)$")]
fn snapshot_and_events_book(w: &mut Coordinator, snapshot: u64, last: u64) {
    stored(w, Some(snapshot), Some(last));
}

/// The kernel assembles the book and hands it with a command: business
/// code reads next_sequence from it.
#[when("I get next_sequence")]
async fn get_next_sequence(w: &mut Coordinator) {
    w.begin();
    let cover = w.order();
    let book = w.command(&cover, "AddItem");
    w.handle(book).await;
}

#[then(regex = r"^next_sequence should be (\d+)$")]
fn next_sequence_is(w: &mut Coordinator, next: u64) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let history = delivered.history().cloned().expect("a history");
    let handed = Described {
        snapshot: history.snapshot.as_ref().map(|s| s.plain_sequence()),
        events: history.pages.iter().map(|p| p.plain_sequence()).collect(),
    };
    assert_eq!(Some(handed), w.described.clone(), "the book described");
    // Set, not defaulted: an unset next_sequence reads as 0 elsewhere.
    let sequence = history.next_sequence.as_ref().map(|at| at.sequence);
    assert_eq!(sequence, Some(next), "{history:?}");
}
