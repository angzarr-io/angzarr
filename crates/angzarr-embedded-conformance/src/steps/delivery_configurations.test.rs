//! delivery_configurations.feature (decision 14.171), its Background's
//! projectors and policy as sync_modes.feature's steps register them, here
//! the registry's for every call: every event receiver
//! fed by the bus, run sync inline (a driven bus, the call delivering until
//! nothing is owed: `Driven::new`) or async in-process (a served bus, made
//! deterministic: `Driven::serving`), and switched between them mid-scenario
//! by the world's configuration alone, the registry built once from the
//! same components. Over a broker is not bound here (the tags say why).
//!
//! A handler's readiness is read as an App with no bus served reads it
//! (the store's letters and park marks, the runtime's memory of its held
//! streams, its halt read from the marks), from the world's own store and
//! memory.

use angzarr_embedded::angzarr_ports::HeldCovers as _;
use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

use angzarr_embedded::angzarr_ports::{held_at_failure, DeadLetterStore, Holds};
use angzarr_embedded::angzarr_router::error::Code;
use angzarr_embedded::v1::{ComponentReadiness, Cover, EventBook, ReadinessCondition};
use angzarr_embedded::{FailureSetting, OnHandlerFailure};
use angzarr_proto_transport_distributed::v1::ReplayOutcome;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::policies::also_sends;
use crate::tests::policy::{internal, locked, Translation};
use crate::tests::readiness::event_names;
use crate::tests::world::{package, Coordinator};

/// The policy the feature's Background registers.
const POLICY: &str = "OrderFulfillment";

/// The fact its refusal callback answers as the order's compensation.
const COMPENSATION: &str = "ReservationFailed";

/// What a scenario of the feature keeps between its steps.
#[derive(Debug, Default)]
pub(crate) struct Configured {
    /// The Background's projectors are the registry's, every call's.
    pub(crate) registered: bool,
    /// The order's stream a handler processed before a switch, and how
    /// many books it had been handed by then.
    switched: Option<(Cover, usize)>,
    /// How many triggers the policy had been handed when its business code
    /// was mended.
    mended_at: usize,
}

/// The request each handler was handed the OrderCreated event in, by
/// handler, as the first configuration run handed it: every other
/// configuration's must be the same (C-1265).
static HANDED: Mutex<BTreeMap<String, EventBook>> = Mutex::new(BTreeMap::new());

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an "order" aggregate that accepts CreateOrder$"#,
        |w, _| {
            w.business("order").sent("CreateOrder");
            done()
        },
    ),
    given(
        r#"^an "inventory" aggregate whose ReserveStock names the refusal OutOfStock$"#,
        |w, _| {
            w.business("inventory")
                .declare_refusal("ReserveStock", "OutOfStock");
            done()
        },
    ),
    given(
        r"^the application's components were registered once, unchanged$",
        |w, _| {
            registered_once(w);
            done()
        },
    ),
    given(
        r"^the application (?:now )?runs (sync inline|async in-process)$",
        |w, c| {
            runs(w, &c.arg::<String>(0));
            done()
        },
    ),
    given(
        r#"^the application runs sync inline, and "(\w+)"'s failure setting is HALT$"#,
        |w, c| {
            runs(w, "sync inline");
            halts(w, &c.arg::<String>(0));
            done()
        },
    ),
    when(r"^a CreateOrder command is handled$", |w, _| {
        Box::pin(async move { create(w, "order-1").await })
    }),
    when(
        r"^a CreateOrder command for another order is handled$",
        |w, _| Box::pin(async move { create(w, "order-2").await }),
    ),
    then(
        r#"^"(\w+)" is handed the OrderCreated event once, as the same request in every configuration$"#,
        |w, c| {
            same_request(w, &c.arg::<String>(0));
            done()
        },
    ),
    given(
        r#"^"(\w+)" has processed an order's events up to a position, running (sync inline|async in-process)$"#,
        |w, c| {
            let (name, from) = (c.arg::<String>(0), c.arg::<String>(1));
            Box::pin(async move { processed_running(w, &name, &from).await })
        },
    ),
    when(r"^the order's next event is committed$", |w, _| {
        Box::pin(async move { next_event(w).await })
    }),
    when(
        r"^a command to that order writes its next event$",
        |w, _| Box::pin(async move { next_event(w).await }),
    ),
    then(
        r#"^"(\w+)" is handed each of the order's events from its position on, exactly once, in sequence order$"#,
        |w, c| {
            from_its_position(w, &c.arg::<String>(0));
            done()
        },
    ),
    then(r"^it is handed no event below its position$", |w, _| {
        none_below(w);
        done()
    }),
    then(
        r#"^before the answer was returned "(\w+)" and "(\w+)" had projected the OrderCreated event$"#,
        |w, c| {
            for name in [c.arg::<String>(0), c.arg::<String>(1)] {
                projected_created(w, &name, "order-1");
            }
            done()
        },
    ),
    then(
        r#"^before the answer was returned "inventory" had decided the ReserveStock command "OrderFulfillment" sent, and "(\w+)" had projected its outcome$"#,
        |w, c| {
            inventory_decided(w, &c.arg::<String>(0));
            done()
        },
    ),
    then(
        r#"^its projections hold exactly one Projection, projector "(\w+)", covering the OrderCreated event$"#,
        |w, c| {
            crate::tests::sync_modes::one_projection_covering(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^"(\w+)" had projected the OrderCreated event before the answer was returned, and is not in the answer$"#,
        |w, c| {
            let name = c.arg::<String>(0);
            projected_created(w, &name, "order-1");
            assert!(
                w.projections.iter().all(|p| p.projector != name),
                "{name} is not answered: {:?}",
                w.projections
            );
            done()
        },
    ),
    given(
        r#"^"OrderFulfillment" fails (with a retryable status|INTERNAL, as its own bug) on every OrderCreated event$"#,
        |w, c| {
            fails(w, &c.arg::<String>(0));
            done()
        },
    ),
    then(
        r#"^"OrderFulfillment" was handed the OrderCreated event once, and not again within the call$"#,
        |w, _| {
            assert_eq!(created_handed(w), 1, "once in the call");
            done()
        },
    ),
    then(
        r#"^"OrderFulfillment"'s position on the order stays at the OrderCreated event$"#,
        |w, _| {
            assert_eq!(w.position(POLICY, &w.cover("order", "order-1")), 0);
            done()
        },
    ),
    then(
        r#"^"(\w+)" reports degraded and not halted, with (\d+) unreplayed letters? and (the order|only the first order) among its held streams$"#,
        |w, c| {
            let (name, letters) = (c.arg::<String>(0), c.arg::<u64>(1));
            Box::pin(async move { degraded_holding(w, &name, letters).await })
        },
    ),
    given(
        r#"^"OrderFulfillment" failed on an order's OrderCreated event, and its position stayed there$"#,
        |w, _| {
            Box::pin(async move {
                failed_on_created(w, "with a retryable status").await;
            })
        },
    ),
    given(
        r#"^"OrderFulfillment" failed INTERNAL on an order's OrderCreated event, which was dead-lettered, and its position stayed there$"#,
        |w, _| {
            Box::pin(async move {
                failed_on_created(w, "INTERNAL, as its own bug").await;
                assert_eq!(w.log.letters().len(), 1, "dead-lettered");
            })
        },
    ),
    then(
        r#"^"OrderFulfillment" is handed the OrderCreated event and then the new event, in sequence order, before the call returns$"#,
        |w, _| {
            handed_since_mended(w, &["OrderCreated", "ItemAdded"]);
            done()
        },
    ),
    then(r#"^"(\w+)" reports no held stream$"#, |w, c| {
        let name = c.arg::<String>(0);
        Box::pin(async move {
            let readiness = readiness(w, &name).await;
            assert_eq!(readiness.held, [], "{readiness:?}");
        })
    }),
    given(
        r#"^"inventory" refuses every ReserveStock command with an OutOfStock refusal$"#,
        |w, _| {
            refuses_stock(w);
            done()
        },
    ),
    given(
        r#"^"OrderFulfillment"'s refusal callback answers a compensation for the order$"#,
        |w, _| {
            compensates(w);
            done()
        },
    ),
    then(
        r#"^before the answer was returned "OrderFulfillment"'s refusal callback had been handed the OutOfStock refusal, and its compensation had been decided on the order's stream$"#,
        |w, _| {
            compensated(w);
            done()
        },
    ),
    given(
        r#"^"(\w+)" failed INTERNAL on an event of one order, which was dead-lettered, and its position on that order stayed there$"#,
        |w, c| {
            let name = c.arg::<String>(0);
            Box::pin(async move { projector_failed(w, &name).await })
        },
    ),
    then(
        r#"^"(\w+)" projects the other order's OrderCreated event$"#,
        |w, c| {
            projected_created(w, &c.arg::<String>(0), "order-2");
            done()
        },
    ),
    given(r"^a replay of the letter was recorded APPLIED$", |w, _| {
        Box::pin(async move {
            let order = w.cover("order", "order-1");
            let replayed = crate::tests::handler_failure::replayed(w, POLICY, &order).await;
            assert_eq!(replayed, [ReplayOutcome::Applied]);
        })
    }),
    then(
        r#"^"OrderFulfillment" reacted to the OrderCreated event exactly once, and is handed the new event$"#,
        |w, _| {
            handed_since_mended(w, &["OrderCreated", "ItemAdded"]);
            done()
        },
    ),
    then(r#"^"(\w+)" reports no condition$"#, |w, c| {
        let name = c.arg::<String>(0);
        Box::pin(async move {
            let readiness = readiness(w, &name).await;
            assert_eq!(readiness.conditions, Vec::<i32>::new(), "{readiness:?}");
            assert_eq!(readiness.held, [], "{readiness:?}");
        })
    }),
];

/// The components are the world's, registered into each call's registry
/// from the same definitions whatever the configuration: nothing is
/// registered per configuration.
fn registered_once(w: &mut Coordinator) {
    w.configured.registered = true;
    let registry = w.registry();
    for name in ["OrderSummary", "OrderAudit", "StockLevels", POLICY] {
        assert!(registry.kind_of(name).is_some(), "{name} registered");
    }
}

/// The world's driver: sync inline drives the bus on the call; async
/// in-process serves it. Either way the Background's projectors are the
/// registry's, every call's.
fn runs(w: &mut Coordinator, configuration: &str) {
    w.configured.registered = true;
    w.served = match configuration {
        "sync inline" => false,
        "async in-process" => true,
        other => panic!("no configuration {other}"),
    };
}

/// `name`'s failure setting HALT, its park bound one.
fn halts(w: &mut Coordinator, name: &str) {
    let setting = FailureSetting {
        mode: OnHandlerFailure::Halt,
        park_bound: std::num::NonZeroU32::MIN,
    };
    w.failures = std::mem::take(&mut w.failures).component(name, setting);
}

/// A CreateOrder command for order `order`, handled.
async fn create(w: &mut Coordinator, order: &str) {
    w.begin();
    let cover = w.cover("order", order);
    let book = w.command(&cover, "CreateOrder");
    w.handle(book).await;
}

/// The books handler `name` was handed: a projector's, or the policy's
/// triggers.
fn handed(w: &Coordinator, name: &str) -> Vec<EventBook> {
    if let Some(projected) = w.projectors.get(name) {
        return projected.books.lock().unwrap().clone();
    }
    let def = (w.policies.iter()).find(|def| def.name == name);
    let def = def.unwrap_or_else(|| panic!("a handler {name}"));
    locked(&def.script).sources.clone()
}

/// The books of `books` holding an event of type `event` (a bare name).
fn holding<'b>(books: &'b [EventBook], event: &str) -> Vec<&'b EventBook> {
    (books.iter())
        .filter(|book| event_names(book).iter().any(|name| name == event))
        .collect()
}

/// `name` handed the OrderCreated event once, in the request the first
/// configuration run handed it in.
fn same_request(w: &mut Coordinator, name: &str) {
    let books = handed(w, name);
    let [book] = holding(&books, "OrderCreated")[..] else {
        panic!("{name} handed OrderCreated once: {books:?}");
    };
    let mut handed = HANDED.lock().unwrap_or_else(PoisonError::into_inner);
    let first = handed
        .entry(name.to_string())
        .or_insert_with(|| book.clone());
    assert_eq!(
        book, first,
        "{name}: the same request in every configuration"
    );
}

/// `name` handed an order's two events, running `from`; the books it was
/// handed by then kept.
async fn processed_running(w: &mut Coordinator, name: &str, from: &str) {
    runs(w, from);
    create(w, "order-1").await;
    next_event(w).await;
    let order = w.cover("order", "order-1");
    assert_eq!(w.position(name, &order), 2, "its position");
    w.configured.switched = Some((order, handed(w, name).len()));
}

/// An AddItem command for order `order-1`: its next event.
async fn next_event(w: &mut Coordinator) {
    w.begin();
    let cover = w.cover("order", "order-1");
    let book = w.command(&cover, "AddItem");
    w.handle(book).await;
}

/// The sequences of `cover`'s events in `books`, in the order handed.
fn sequences(books: &[EventBook], cover: &Cover) -> Vec<u64> {
    (books.iter())
        .filter(|book| book.cover.as_ref() == Some(cover))
        .flat_map(|book| book.pages.iter().map(|page| page.plain_sequence()))
        .collect()
}

fn from_its_position(w: &mut Coordinator, name: &str) {
    let (order, _) = w.configured.switched.clone().expect("a switch");
    let books = handed(w, name);
    assert_eq!(sequences(&books, &order), [0, 1, 2], "each once, in order");
}

fn none_below(w: &mut Coordinator) {
    let (order, before) = w.configured.switched.clone().expect("a switch");
    let books = handed(w, "OrderSummary");
    assert_eq!(
        sequences(&books[before..], &order),
        [2],
        "past its position"
    );
}

/// `name` projected order `order`'s OrderCreated event, once.
fn projected_created(w: &Coordinator, name: &str, order: &str) {
    let cover = w.cover("order", order);
    let books = handed(w, name);
    let created: Vec<_> = (holding(&books, "OrderCreated").into_iter())
        .filter(|book| book.cover.as_ref() == Some(&cover))
        .collect();
    assert_eq!(created.len(), 1, "{name} projected {order}: {books:?}");
}

/// Inventory decided the policy's ReserveStock, and `projector` projected
/// the event it recorded.
fn inventory_decided(w: &mut Coordinator, projector: &str) {
    let delivered = w.business("inventory").delivered();
    let reserved = (delivered.iter())
        .filter_map(|d| d.payload())
        .filter(|payload| crate::tests::policy::bare(payload) == "ReserveStock")
        .count();
    assert_eq!(reserved, 1, "the ReserveStock decided: {delivered:?}");
    let books = handed(w, projector);
    let outcomes: Vec<u64> = (books.iter())
        .filter(|book| {
            book.cover
                .as_ref()
                .is_some_and(|c| c.aggregate == "inventory")
        })
        .flat_map(|book| book.pages.iter().map(|page| page.plain_sequence()))
        .collect();
    assert_eq!(outcomes, [0], "its outcome projected");
}

/// The policy's business code failing so on every trigger.
fn fails(w: &mut Coordinator, failure: &str) {
    let error = match failure {
        "with a retryable status" => {
            let mut unavailable = internal("ANGZARR_REASON_HANDLER_UNAVAILABLE");
            unavailable.code = Code::Unavailable;
            unavailable
        }
        _ => internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"),
    };
    let script = w.policy(POLICY, "order", "inventory");
    locked(&script).fails = Some(error);
}

/// How many triggers holding OrderCreated the policy was handed.
fn created_handed(w: &Coordinator) -> usize {
    holding(&handed(w, POLICY), "OrderCreated").len()
}

/// The policy failed so on order `order-1`'s OrderCreated, sync inline,
/// its position kept there.
async fn failed_on_created(w: &mut Coordinator, failure: &str) {
    runs(w, "sync inline");
    fails(w, failure);
    create(w, "order-1").await;
    assert_eq!(w.position(POLICY, &w.cover("order", "order-1")), 0);
}

/// Policy `name`'s business code fixed, what it had been handed so far
/// kept.
pub(crate) fn mended(w: &mut Coordinator, name: &str) {
    let def = (w.policies.iter()).find(|def| def.name == name);
    let script = &def.unwrap_or_else(|| panic!("a policy {name}")).script;
    let mut script = locked(script);
    script.fails = None;
    script.fails_on.clear();
    w.configured.mended_at = script.sources.len();
}

/// The policy handed, since it was mended, one event of each of `events`,
/// in that order, each once.
fn handed_since_mended(w: &Coordinator, events: &[&str]) {
    let books = handed(w, POLICY);
    let since: Vec<String> = (books[w.configured.mended_at..].iter())
        .flat_map(event_names)
        .collect();
    assert_eq!(since, events, "{books:?}");
}

/// Inventory refusing every ReserveStock with its typed OutOfStock.
fn refuses_stock(w: &mut Coordinator) {
    let package = package("inventory");
    w.business("inventory").rule(crate::tests::business::Rule {
        input: "ReserveStock".to_string(),
        once: None,
        refusal: crate::tests::business::rejection(&package, "OutOfStock"),
    });
}

/// The policy's refusal callback answering the order's compensation: a
/// fact for the trigger's root, an output its sends lists.
fn compensates(w: &mut Coordinator) {
    also_sends(w, POLICY, "order", COMPENSATION);
    let script = w.policy(POLICY, "order", "inventory");
    locked(&script).translation = Some(Translation::Fact(COMPENSATION.to_string()));
}

fn compensated(w: &mut Coordinator) {
    let script = w.policy(POLICY, "order", "inventory");
    let refused: Vec<String> = (locked(&script).refusals.iter())
        .filter_map(|refused| refused.refusal.as_ref())
        .map(crate::tests::policy::bare)
        .collect();
    assert_eq!(refused, ["OutOfStock"], "handed the refusal");
    let order = w.cover("order", "order-1");
    let names: Vec<String> = (w.pages(&order).iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(crate::tests::policy::bare)
        .collect();
    assert_eq!(
        names,
        ["OrderCreated", COMPENSATION],
        "decided on the order"
    );
}

/// Projector `name` failing INTERNAL on order `order-1`'s OrderCreated,
/// sync inline: dead-lettered, its position kept there.
async fn projector_failed(w: &mut Coordinator, name: &str) {
    let projected = w.projectors.get(name).expect("the projector");
    let bug = internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    *projected.fails.lock().unwrap() = Some(bug);
    create(w, "order-1").await;
    assert_eq!(w.log.letters().len(), 1, "dead-lettered");
    assert_eq!(w.position(name, &w.cover("order", "order-1")), 0);
}

/// `name` degraded, not halted, with `letters` unreplayed letters, holding
/// order `order-1` alone.
async fn degraded_holding(w: &mut Coordinator, name: &str, letters: u64) {
    let readiness = readiness(w, name).await;
    let degraded = ReadinessCondition::Degraded as i32;
    assert_eq!(readiness.conditions, [degraded], "{readiness:?}");
    assert_eq!(readiness.unreplayed_letters, letters, "{readiness:?}");
    let order = w.cover("order", "order-1");
    assert_eq!(readiness.held_covers(), [order], "{readiness:?}");
}

/// `name`'s readiness as an App with no bus served reads it: its letters
/// and the streams their park marks hold, in the store; the streams the
/// runtime's memory holds; its halt, as its failure setting says of the
/// streams parked.
async fn readiness(w: &mut Coordinator, name: &str) -> ComponentReadiness {
    let registry = w.registry();
    let kind = registry.kind_of(name).expect("a component");
    let counts = w.store.letter_counts().await.expect("counted");
    let aggregates = registry.catalog().aggregates();
    let held = held_at_failure(&w.store, name, aggregates).await;
    let mut held = held.expect("the park marks");
    let kernel = w.kernel(&registry);
    let halted = kernel.halted(name, held.len());
    for stream in kernel.held_in_memory(name) {
        if !held.contains(&stream) {
            held.push(stream);
        }
    }
    let holds = Holds {
        streams: held,
        halted,
    };
    counts.of(name).readiness(name, kind, holds)
}
