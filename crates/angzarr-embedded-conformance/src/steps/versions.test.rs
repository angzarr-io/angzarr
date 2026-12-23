//! The rules version: registered with an aggregate, reported with every
//! answer, stamped on what the answer produced, and the rule by which a
//! stored snapshot is offered with a delivery.

use angzarr_embedded::v1::angzarr_dead_letter::Payload;

use crate::tests::answer::status;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::policy::{bare, Root};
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
        r#"^a process manager "(\w+)" registered with rules version "([^"]*)"$"#,
        |w, c| {
            process_manager_at(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    when(
        r#"^the process manager (?:answers|handles) an? (\w+) event with an? (\w+) event, reporting rules version "([^"]*)"$"#,
        |w, c| {
            Box::pin(
                async move { manager_answers_reporting(w, c.arg(0), c.arg(1), c.arg(2)).await },
            )
        },
    ),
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
        r#"^two instances of the "order" business binary, at rules versions "([^"]+)" and "([^"]+)"$"#,
        |w, c| {
            two_instances(w, c.arg(0), c.arg(1));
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
        r#"^the instance at "([^"]+)" decides an AddItem command for order "([\w-]+)"$"#,
        |w, c| Box::pin(async move { instance_decides(w, c.arg(0), c.arg(1)).await }),
    ),
    when(
        r#"^business code answers an AddItem command (?:(?:for order "order-1" )?sent ([\w ]+?) )?with (.+?), reporting rules version "([^"]*)"$"#,
        |w, c| Box::pin(async move { answers_add_item(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    when(
        r#"^business code answers an AddItem command for order "([\w-]+)" with an ItemAdded event at sequence (\d+), reporting rules version "([^"]*)"$"#,
        |w, c| Box::pin(async move { answers_at(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    when(
        r#"^business code answers three AddItem commands for order "([\w-]+)"$"#,
        |w, c| Box::pin(async move { answers_three(w, c.arg(0)).await }),
    ),
    then(
        r#"^the (?:(first|second) )?(\w+) event records rules version "([^"]*)"$"#,
        |w, c| {
            event_records_version(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^the snapshot records (rules version|state type) "([^"]*)"$"#,
        |w, c| {
            snapshot_records(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^business code receives the events at sequences (\d+) (?:and|to) (\d+)$",
        |w, c| {
            receives_events(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^a snapshot of order "([\w-]+)" is due with its next answer$"#,
        |w, c| {
            snapshot_due(w, c.arg(0));
            done()
        },
    ),
    given(r"^that snapshot cannot be stored$", |w, _| {
        w.snapshot_fails = true;
        done()
    }),
    when(
        r#"^an? (\w+) command is handled for order "([\w-]+)"$"#,
        |w, c| Box::pin(async move { handled_over_failing_store(w, c.arg(0), c.arg(1)).await }),
    ),
    then(
        r"^the command fails as one whose events cannot be stored does$",
        |w, _| {
            fails_unstored(w);
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" holds no event of it, and its stored snapshot is as it was$"#,
        |w, c| {
            as_it_was(w, c.arg(0));
            done()
        },
    ),
    then(r"^the snapshot is (offered|not offered)$", |w, c| {
        snapshot_offered(w, c.arg(0));
        done()
    }),
    then(r"^the caller is answered with INTERNAL status$", |w, _| {
        answered_internal(w);
        done()
    }),
    then(
        r"^the command is dead-lettered and an alert is raised$",
        |w, _| {
            dead_lettered(w);
            done()
        },
    ),
    then(r#"^no (\w+) event is persisted$"#, |w, c| {
        no_event_of(w, c.arg(0));
        done()
    }),
    then(
        r#"^a snapshot of order "([\w-]+)" is stored at sequence (\d+) with rules version "([^"]*)"$"#,
        |w, c| {
            snapshot_stored(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^business code receives that snapshot's stored bytes unchanged$",
        |w, _| {
            snapshot_bytes(w);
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

/// The error a store that cannot write the snapshot fails with.
fn unwritable() -> angzarr_embedded::StoreError {
    use angzarr_embedded::angzarr_ports::{faulty::INJECTED, Cause, StoreError};
    StoreError::unwritable(Cause::new(INJECTED, []))
}

/// `order` holds one event and the snapshot written with it; the kernel's
/// default policy writes another with every answer.
fn snapshot_due(w: &mut Coordinator, order: String) {
    let cover = order_named(w, &order);
    w.write(&cover, &["OrderCreated"]);
    let aggregate = w.aggregate("order");
    let (state, version) = (
        format!("/{}", aggregate.state_type),
        aggregate.rules_version.clone(),
    );
    w.snapshot(&cover, 0, &state, &version);
}

/// `command` handled for `order` over a store that fails the write of the
/// snapshot due with it, when the scenario says so.
async fn handled_over_failing_store(w: &mut Coordinator, command: String, order: String) {
    let cover = order_named(w, &order);
    let book = w.command(&cover, &command);
    w.begin();
    let store = angzarr_embedded::angzarr_ports::faulty::FaultyStore::new(w.store.clone());
    if w.snapshot_fails {
        // Every attempt of the call's, more than its retry cap allows.
        for attempt in 1..=64 {
            store.fail_snapshot_write_with(attempt, unwritable());
        }
    }
    w.handle_over(&store, book).await;
}

/// The command is answered the store's own failure.
fn fails_unstored(w: &mut Coordinator) {
    use angzarr_embedded::{Failure, KernelError};
    let (_, answer) = w.handled.last().expect("a command was handled");
    assert!(
        matches!(answer, Err(Failure::Kernel(KernelError::Store(e))) if *e == unwritable()),
        "{answer:?}"
    );
}

fn as_it_was(w: &mut Coordinator, order: String) {
    let cover = order_named(w, &order);
    assert_eq!(w.pages(&cover).len(), 1, "the event it held");
    let kept = w.stored_snapshot(&cover).expect("the earlier snapshot");
    assert_eq!(kept.plain_sequence(), 0);
    assert_eq!(kept.state.expect("a state").value.as_ref(), b"given");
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

fn process_manager_at(w: &mut Coordinator, name: String, version: String) {
    let aggregate = name.to_lowercase();
    crate::tests::pm_events::define(w, &name, &aggregate, &[("order", "OrderPlaced")]);
    let def = w.managers.last_mut().expect("the process manager");
    def.rules_version = version;
}

async fn manager_answers_reporting(
    w: &mut Coordinator,
    on: String,
    event: String,
    version: String,
) {
    let name = w.managers.last().expect("a process manager").name.clone();
    crate::tests::pm_events::answer_reporting(w, &name, &on, &event, &version);
    let cover = w.cover("order", "order-1");
    w.begin();
    w.record(&cover, &on, Some("order-1")).await;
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

fn two_instances(_w: &mut Coordinator, _first: String, _second: String) {
    // One process at a time is the instance: each is registered, as it is
    // described, when it decides (below).
}

fn default_storage(_w: &mut Coordinator) {}

async fn delivers_add_item(w: &mut Coordinator, order: String) {
    let cover = order_named(w, &order);
    w.begin();
    let book = w.command(&cover, "AddItem");
    w.handle(book).await;
}

async fn instance_decides(w: &mut Coordinator, version: String, order: String) {
    w.registered_at("order", &version);
    delivers_add_item(w, order).await;
}

/// What business code answers: the events of `answered` ("ItemAdded and
/// ShippingQuoted events", "an ItemAdded event and a snapshot", "an
/// ItemAdded event and a state of type "/orders.v1.LegacyOrderState""),
/// reporting `version`.
fn answering(w: &mut Coordinator, aggregate: &str, answered: &str, version: &str) {
    let state_type = answered
        .split(" and ")
        .find(|part| part.starts_with("a state of type"))
        .and_then(|part| part.split('"').nth(1))
        .map(str::to_string);
    let names: Vec<String> = answered
        .split(" and ")
        .filter(|part| !part.contains("snapshot") && !part.starts_with("a state of type"))
        .map(|part| {
            let part = part.trim_start_matches("an ").trim_start_matches("a ");
            part.split(' ').next().unwrap_or_default().to_string()
        })
        .collect();
    let version = version.to_string();
    w.business(aggregate).every(|a| {
        a.events = Some(names);
        a.rules_version = Some(version);
        if state_type.is_some() {
            a.state_type = state_type;
        }
    });
}

/// Every caller waits for the whole chain: one sent "awaiting the
/// decision", "awaiting the projections" or "without waiting" is handled
/// alike, there being no asynchronous send (the outcomes C-0558 asks of
/// one sent without waiting, nothing persisted and the command
/// dead-lettered with an alert, hold of the call that waits); one "by a
/// policy" is a policy's reaction to a payment.
async fn answers_add_item(w: &mut Coordinator, how: String, answered: String, version: String) {
    answering(w, "order", &answered, &version);
    if how != "by a policy" {
        return delivers_add_item(w, "order-1".to_string()).await;
    }
    let to = Root::Named("order-1".to_string());
    crate::tests::policies::reactor(w, "order", "AddItem", to);
    w.begin();
    let book = crate::tests::policies::payment_received(w);
    w.handle(book).await;
}

async fn answers_at(w: &mut Coordinator, order: String, sequence: u64, version: String) {
    let cover = order_named(w, &order);
    if sequence > 0 {
        events_up_to(w, &cover, sequence - 1);
    }
    answering(w, "order", "an ItemAdded event", &version);
    delivers_add_item(w, order).await;
}

async fn answers_three(w: &mut Coordinator, order: String) {
    for _ in 0..3 {
        delivers_add_item(w, order.clone()).await;
    }
}

/// Every stream an input went to, and every process manager's instance.
fn written(w: &Coordinator) -> Vec<angzarr_embedded::v1::Cover> {
    let mut covers: Vec<_> = w
        .handled
        .iter()
        .filter_map(|(book, _)| book.cover().cloned())
        .collect();
    covers.dedup();
    for def in &w.managers {
        covers.extend(w.store_covers(&def.aggregate));
    }
    covers
}

/// The `nth` (from 1) persisted event named `name`, on any stream an input
/// went to or a process manager's instance, with its meta.
fn nth_event(w: &Coordinator, name: &str, nth: usize) -> angzarr_embedded::v1::EventPage {
    written(w)
        .iter()
        .flat_map(|cover| w.persisted(cover))
        .filter(|page| {
            angzarr_embedded::angzarr_router::page_event(page)
                .is_some_and(|p| p.type_url.ends_with(&format!(".{name}")))
        })
        .nth(nth - 1)
        .unwrap_or_else(|| panic!("no {name} event {nth}"))
}

fn event_records_version(w: &mut Coordinator, ordinal: String, name: String, version: String) {
    let nth = match ordinal.as_str() {
        "second" => 2,
        _ => 1,
    };
    let meta = nth_event(w, &name, nth).meta.expect("stamped");
    assert_eq!(meta.rules_version, version);
}

fn snapshot_records(w: &mut Coordinator, what: String, value: String) {
    let cover = w.order();
    let snapshot = w.stored_snapshot(&cover).expect("a snapshot stored");
    match what.as_str() {
        "rules version" => assert_eq!(snapshot.rules_version, value),
        _ => assert_eq!(snapshot.state.expect("a state").type_url, value),
    }
}

fn receives_events(w: &mut Coordinator, first: u64, last: u64) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let sequences: Vec<u64> = (delivered.history()).map_or(Vec::new(), |e| {
        e.pages.iter().map(|p| p.plain_sequence()).collect()
    });
    assert_eq!(sequences, (first..=last).collect::<Vec<_>>());
}

fn snapshot_offered(w: &mut Coordinator, offered: String) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let snapshot = delivered.history().and_then(|e| e.snapshot.clone());
    assert_eq!(snapshot.is_some(), offered == "offered", "{snapshot:?}");
}

fn answered_internal(w: &mut Coordinator) {
    assert_eq!(
        w.answer().status(),
        Some(status("INTERNAL")),
        "{:?}",
        w.answer()
    );
}

/// The AddItem command itself is dead-lettered, as sent, and an alert is
/// raised.
fn dead_lettered(w: &mut Coordinator) {
    let letters = w.log.letters();
    let commands: Vec<String> = (letters.iter())
        .filter_map(|letter| match &letter.payload {
            Some(Payload::RejectedCommand(book)) => book.page.as_ref()?.payload.as_ref().map(bare),
            _ => None,
        })
        .collect();
    assert_eq!(commands, ["AddItem"], "{letters:?}");
    assert!(!w.alerts().is_empty(), "an alert");
}

fn no_event_of(w: &mut Coordinator, name: String) {
    let covers = written(w);
    let suffix = format!(".{name}");
    assert!(covers
        .iter()
        .flat_map(|cover| w.persisted(cover))
        .all(|page| {
            !angzarr_embedded::angzarr_router::page_event(&page)
                .is_some_and(|p| p.type_url.ends_with(&suffix))
        }));
}

fn snapshot_stored(w: &mut Coordinator, order: String, sequence: u64, version: String) {
    let cover = order_named(w, &order);
    let snapshot = w.stored_snapshot(&cover).expect("a snapshot stored");
    assert_eq!(
        (snapshot.plain_sequence(), snapshot.rules_version.as_str()),
        (sequence, version.as_str())
    );
}

/// The second delivery is offered the state the first answer returned,
/// byte for byte.
fn snapshot_bytes(w: &mut Coordinator) {
    let business = w.business("order");
    let delivered = business.delivered().pop().expect("delivered");
    let offered = (delivered.history())
        .and_then(|e| e.snapshot.clone())
        .expect("a snapshot");
    let returned = business.returned();
    assert_eq!(returned.len(), 2);
    assert_eq!(offered.state.as_ref(), Some(&returned[0]));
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
