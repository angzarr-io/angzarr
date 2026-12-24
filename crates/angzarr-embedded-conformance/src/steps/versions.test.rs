//! The rules version: registered with an aggregate, reported with every
//! answer, stamped on what the answer produced, and the rule by which a
//! stored snapshot is offered with a delivery.

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// The order stream `name`, from here on the one the scenario speaks of.
fn order_named(w: &mut Coordinator, name: &str) -> angzarr_embedded::v1::Cover {
    w.speak_of(name);
    w.order()
}

/// `cover` holding events up to `last`: the missing ones written.
fn events_up_to(w: &mut Coordinator, cover: &angzarr_embedded::v1::Cover, last: u64) {
    let head = w.pages(cover).len() as u64;
    let missing: Vec<&str> = (head..=last).map(|_| "ItemAdded").collect();
    w.write(cover, &missing);
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an "(\w+)" aggregate registered with state type "([^"]+)" and rules version "([^"]*)"$"#,
        |w, c| {
            registered_with(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(r#"^the "(\w+)" aggregate declares no state$"#, |w, c| {
        declares_no_state(w, c.arg(0));
        done()
    }),
    then(r#"^no snapshot of order "([\w-]+)" is written$"#, |w, c| {
        no_snapshot_written(w, c.arg(0));
        done()
    }),
    given(
        r#"^order "([\w-]+)" has a snapshot at sequence (\d+) of state type "([^"]+)" recorded under rules version "([^"]*)"$"#,
        |w, c| {
            snapshot_of(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" has events at sequences (\d+) (?:and|to) (\d+)(?: on the main timeline)?$"#,
        |w, c| {
            events_at(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^the "order" aggregate has the default snapshot storage policy$"#,
        |w, _| {
            default_storage(w);
            done()
        },
    ),
    when(
        r#"^the coordinator delivers (?:an|the next) AddItem command for order "([\w-]+)"$"#,
        |w, c| Box::pin(async move { delivers_add_item(w, c.arg(0)).await }),
    ),
    when(
        r#"^business code answers three AddItem commands for order "([\w-]+)"$"#,
        |w, c| Box::pin(async move { answers_three(w, c.arg(0)).await }),
    ),
    then(
        r"^business code receives the events at sequences (\d+) (?:and|to) (\d+)$",
        |w, c| {
            receives_events(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" has exactly one stored snapshot$"#,
        |w, c| {
            one_snapshot(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^it is the state returned with the third answer$",
        |w, _| {
            third_answer_state(w);
            done()
        },
    ),
];

fn registered_with(w: &mut Coordinator, aggregate: String, state_type: String, version: String) {
    w.aggregate(&aggregate).state_type = state_type;
    w.registered_at(&aggregate, &version);
}

/// `aggregate` declaring no state (C-1260, decision 14.170): its
/// descriptor carries none. Its business code still answers a state.
fn declares_no_state(w: &mut Coordinator, aggregate: String) {
    w.aggregate(&aggregate).state_type = String::new();
}

/// No snapshot of `order` at its last event: the one stored before, if
/// any, is all the store holds.
fn no_snapshot_written(w: &mut Coordinator, order: String) {
    let cover = order_named(w, &order);
    let last = w.pages(&cover).len() as u64 - 1;
    let stored = w.stored_snapshot(&cover);
    assert!(
        stored.as_ref().is_none_or(|s| s.plain_sequence() < last),
        "{stored:?} at the last event, {last}"
    );
}

fn snapshot_of(
    w: &mut Coordinator,
    order: String,
    sequence: u64,
    state_type: String,
    version: String,
) {
    let version = w.resolve(&version);
    let cover = order_named(w, &order);
    events_up_to(w, &cover, sequence);
    w.snapshot(&cover, sequence, &state_type, &version);
}

fn events_at(w: &mut Coordinator, order: String, first: u64, last: u64) {
    let cover = order_named(w, &order);
    assert!(
        w.pages(&cover).len() as u64 >= first,
        "no gap before sequence {first}"
    );
    events_up_to(w, &cover, last);
}

fn default_storage(_w: &mut Coordinator) {}

async fn delivers_add_item(w: &mut Coordinator, order: String) {
    let cover = order_named(w, &order);
    w.begin();
    let book = w.command(&cover, "AddItem");
    w.handle(book).await;
}

async fn answers_three(w: &mut Coordinator, order: String) {
    for _ in 0..3 {
        delivers_add_item(w, order.clone()).await;
    }
}

fn receives_events(w: &mut Coordinator, first: u64, last: u64) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let sequences: Vec<u64> = (delivered.history()).map_or(Vec::new(), |e| {
        e.pages.iter().map(|p| p.plain_sequence()).collect()
    });
    assert_eq!(sequences, (first..=last).collect::<Vec<_>>());
}

fn one_snapshot(w: &mut Coordinator, order: String) {
    let cover = order_named(w, &order);
    assert!(
        w.stored_snapshot(&cover).is_some(),
        "the store keeps one snapshot per stream"
    );
}

fn third_answer_state(w: &mut Coordinator) {
    let cover = w.order();
    let snapshot = w.stored_snapshot(&cover).expect("a snapshot stored");
    let returned = w.business("order").returned();
    assert_eq!(returned.len(), 3);
    assert_eq!(snapshot.state.as_ref(), Some(&returned[2]));
}
