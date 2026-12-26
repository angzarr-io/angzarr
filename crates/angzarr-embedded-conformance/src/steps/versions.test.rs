//! The rules version: registered with an aggregate, reported with every
//! answer, stamped on what the answer produced, and the rule by which a
//! stored snapshot is offered with a delivery.

use angzarr_embedded::angzarr_ports::Cause;
use angzarr_embedded::v1::event_page;
use angzarr_embedded::{log, SnapshotPolicy, StoreError};

use crate::tests::answer::status;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::built_here::BuiltHere;
use crate::tests::world::{root, Coordinator};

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
        r#"^order "([\w-]+)" holds events at sequences 0 to (\d+), and a snapshot at sequence (\d+)$"#,
        |w, c| {
            events_at(w, c.arg(0), 0, c.arg(1));
            saves_snapshot(w, c.text(0), c.arg(2));
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" holds events at sequences 0 to (\d+), and a snapshot at sequence (\d+) whose content does not decode$"#,
        |w, c| {
            w.built_here = Some(BuiltHere::default());
            w.aggregate("order").state_type = BuiltHere::state_type();
            events_at(w, c.arg(0), 0, c.arg(1));
            // What `Coordinator::snapshot` writes is no message.
            saves_snapshot(w, c.text(0), c.arg(2));
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" holds an ItemAdded event whose content does not decode$"#,
        |w, c| {
            w.built_here = Some(BuiltHere::default());
            w.aggregate("order").state_type = BuiltHere::state_type();
            let cover = order_named(w, c.text(0));
            events_up_to(w, &cover, 0);
            let mut damaged = w.pages(&cover);
            damaged[0].sequence = Some(angzarr_embedded::v1::Sequence::at(1));
            if let Some(event_page::Body::Event(event)) = damaged[0].body.as_mut() {
                event.value = b"\xff".as_slice().into();
            }
            w.append_pages(&cover, &damaged);
            done()
        },
    ),
    when(
        r#"^a client sends an AddItem command to order "([\w-]+)"$"#,
        |w, c| {
            let order = c.arg(0);
            Box::pin(async move { delivers_add_item(w, order).await })
        },
    ),
    then(
        r#"^the call fails (\w+) with reason (\w+), kind "(\w+)" and its type, an alert is raised, and nothing is recorded$"#,
        |w, c| {
            let answer = w.answer();
            assert_eq!(answer.status(), Some(status(c.text(0))), "{answer:?}");
            assert_eq!(answer.reason(), Some(c.text(1)), "{answer:?}");
            assert_eq!(answer.arg("kind"), Some(c.text(2)), "{answer:?}");
            let item_added = w.type_url("order", "ItemAdded");
            assert_eq!(answer.arg("type_url"), Some(item_added.as_str()));
            assert_eq!(w.alerts(), [c.text(1)]);
            assert_eq!(w.pages(&w.order()).len(), 2, "what it held before");
            done()
        },
    ),
    then(
        r"^the command is accepted, decided on the state that all (\d+) events give$",
        |w, c| {
            assert!(w.handled[0].1.is_ok(), "{:?}", w.handled[0].1);
            let order = w.built_here.as_ref().expect("the order aggregate");
            assert_eq!(order.decided_on(), [c.arg::<u64>(0)]);
            let events = c.arg(0);
            Box::pin(async move { undecoded_by_its_logic(events).await })
        },
    ),
    then(
        r#"^the log names order "([\w-]+)" and why its snapshot could not be read$"#,
        |w, c| {
            told_of(w, c.text(0), "angzarr-embedded-payload-decode");
            done()
        },
    ),
    when(r"^a snapshot of it at sequence (\d+) is saved$", |w, c| {
        saves_snapshot(w, "order-1", c.arg(0));
        done()
    }),
    then(
        r#"^order "([\w-]+)" has exactly one snapshot, at sequence (\d+)$"#,
        |w, c| {
            let cover = order_named(w, c.text(0));
            let stored = w.stored_snapshot(&cover).expect("a snapshot");
            assert_eq!(stored.plain_sequence(), c.arg::<u64>(1));
            done()
        },
    ),
    given(
        r#"^a snapshot of order "([\w-]+)" is due with its next events, and it is larger than the store takes$"#,
        |w, c| {
            events_at(w, c.arg(0), 0, 0);
            saves_snapshot(w, c.text(0), 0);
            w.snapshot_refused = Some(StoreError::TooLarge {
                cause: Cause::new("test-too-large", []),
            });
            done()
        },
    ),
    given(r"^the platform names no number$", |w, _| {
        w.snapshots = None;
        done()
    }),
    given(
        r#"^the platform has (?:a snapshot|one) taken after (\d+) events(?: for "(\w+)" alone)?$"#,
        |w, c| {
            let events = c.arg(0);
            w.snapshots = Some(match c.text(1) {
                "" => SnapshotPolicy::every(events),
                alone => SnapshotPolicy::default().aggregate(alone, events),
            });
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" has gained (\d+) events since its last snapshot$"#,
        |w, c| {
            events_at(w, c.arg(0), 0, c.arg(1));
            saves_snapshot(w, c.text(0), 0);
            done()
        },
    ),
    when(r"^an AddItem command records one event on it$", |w, _| {
        Box::pin(async move {
            let order = w.order();
            let command = w.command(&order, "AddItem");
            w.handle(command).await;
        })
    }),
    then(
        r#"^order "([\w-]+)" (keeps the snapshot that it has|has a new snapshot, at its last event)$"#,
        |w, c| {
            let cover = order_named(w, c.text(0));
            let last = w.pages(&cover).len() as u64 - 1;
            let at = match c.text(1) {
                "keeps the snapshot that it has" => 0,
                _ => last,
            };
            let stored = w.stored_snapshot(&cover).expect("a snapshot");
            assert_eq!(stored.plain_sequence(), at, "the last event: {last}");
            done()
        },
    ),
    then(
        r"^the command is accepted, and its event is recorded$",
        |w, _| {
            assert!(w.handled[0].1.is_ok(), "{:?}", w.handled[0].1);
            assert_eq!(w.pages(&w.order()).len(), 2);
            done()
        },
    ),
    then(
        r#"^the snapshot stored before is as it was, and the log names order "([\w-]+)" and why the new one failed$"#,
        |w, c| {
            left_out(w, c.text(0));
            done()
        },
    ),
    then(
        r#"^once that has passed, the next command to order "([\w-]+)" records its event and a snapshot with it$"#,
        |w, c| {
            Box::pin(async move {
                delivers_add_item(w, c.arg(0)).await;
                assert_eq!(w.pages(&w.order()).len(), 3);
                let stored = w.stored_snapshot(&w.order()).expect("a snapshot");
                assert_eq!(stored.plain_sequence(), 2);
            })
        },
    ),
    when(
        r#"^the coordinator delivers (?:an|the next) AddItem command for order "([\w-]+)"$"#,
        |w, c| Box::pin(async move { delivers_add_item(w, c.arg(0)).await }),
    ),
    then(
        r"^business code receives the events at sequences (\d+) (?:and|to) (\d+)$",
        |w, c| {
            receives_events(w, c.arg(0), c.arg(1));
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

/// A snapshot of `order` at `sequence`, as its registered aggregate writes one.
fn saves_snapshot(w: &mut Coordinator, order: &str, sequence: u64) {
    let cover = order_named(w, order);
    let registered = w.aggregate("order");
    let state = format!("/{}", registered.state_type);
    let version = registered.rules_version.clone();
    w.snapshot(&cover, sequence, &state, &version);
}

/// The scenario, its order having `events` events, where the state is the
/// business logic's own, and only the logic finds that the snapshot does not
/// decode (a hand-written aggregate, or one of another process).
async fn undecoded_by_its_logic(events: u64) {
    let mut w = Coordinator::empty();
    let order = w.business("order");
    order.decodes_its_state();
    events_at(&mut w, "order-1".to_string(), 0, events - 1);
    saves_snapshot(&mut w, "order-1", events - 3);
    delivers_add_item(&mut w, "order-1".to_string()).await;
    assert!(w.handled[0].1.is_ok(), "{:?}", w.handled[0].1);
    receives_events(&mut w, 0, events - 1);
    let delivered = order.delivered().pop().expect("delivered");
    let history = delivered.history().expect("its events");
    assert_eq!(history.snapshot, None);
    told_of(&w, "order-1", "ANGZARR_REASON_PAYLOAD_UNDECODABLE");
}

/// The one snapshot of `order` is the one given, and one line says why.
fn left_out(w: &mut Coordinator, order: &str) {
    let cover = order_named(w, order);
    let stored = w.stored_snapshot(&cover).expect("the one before");
    assert_eq!(stored.plain_sequence(), 0);
    assert_eq!(stored.state.expect("a state").value.as_ref(), b"given");
    told_of(w, order, "angzarr-ports-store-too-large");
}

/// One line of the log is about a store: it names `order`, and `reason`.
fn told_of(w: &Coordinator, order: &str, reason: &str) {
    let logged = w.logged.of(log::STORE);
    assert_eq!(logged.len(), 1, "{logged:?}");
    let field = |name| logged[0].field(name).unwrap_or_default();
    assert!(field(log::STREAM).contains(&root(order).to_string()));
    assert_eq!(field(log::REASON), reason);
}

fn events_at(w: &mut Coordinator, order: String, first: u64, last: u64) {
    let cover = order_named(w, &order);
    assert!(
        w.pages(&cover).len() as u64 >= first,
        "no gap before sequence {first}"
    );
    events_up_to(w, &cover, last);
}

async fn delivers_add_item(w: &mut Coordinator, order: String) {
    let cover = order_named(w, &order);
    w.begin();
    let book = w.command(&cover, "AddItem");
    w.handle(book).await;
}

fn receives_events(w: &mut Coordinator, first: u64, last: u64) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let sequences: Vec<u64> = (delivered.history()).map_or(Vec::new(), |e| {
        e.pages.iter().map(|p| p.plain_sequence()).collect()
    });
    assert_eq!(sequences, (first..=last).collect::<Vec<_>>());
}
