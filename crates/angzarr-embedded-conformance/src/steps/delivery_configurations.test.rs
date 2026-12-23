//! delivery_configurations.feature (decision 14.171), its Background's
//! projectors and policy as sync_modes.feature's steps register them, here
//! the registry's for every call: every event receiver fed by the
//! in-process bus, served, made deterministic (`Driven::serving`). Over a
//! broker is not bound here (the tags say why).

use angzarr_embedded::angzarr_ports::{held_at_failure, DeadLetterStore, Holds};
use angzarr_embedded::v1::{ComponentReadiness, EventBook};
use std::sync::Arc;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::policy::locked;
use crate::tests::readiness::event_names;
use crate::tests::world::Coordinator;

/// The policy the feature's Background registers.
const POLICY: &str = "OrderFulfillment";

/// What a scenario of the feature keeps between its steps.
#[derive(Debug, Default)]
pub(crate) struct Configured {
    /// The Background's projectors are the registry's, every call's.
    pub(crate) registered: bool,
}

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
    given(r"^the application runs in process$", |w, _| {
        in_process(w);
        done()
    }),
    when(r"^a CreateOrder command is handled$", |w, _| {
        Box::pin(async move { create(w, "order-1").await })
    }),
    then(
        r#"^"(\w+)" is handed the OrderCreated event once, as the same request in every configuration$"#,
        |w, c| {
            same_request(w, &c.arg::<String>(0));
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
    then(r#"^"(\w+)" reports no held stream$"#, |w, c| {
        let name = c.arg::<String>(0);
        Box::pin(async move {
            let readiness = readiness(w, &name).await;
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

/// The world's driver serves the in-process bus, the Background's
/// projectors the registry's, every call's.
fn in_process(w: &mut Coordinator) {
    w.configured.registered = true;
    w.served = true;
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

/// `name` handed the OrderCreated event once, its request the stored
/// event alone, on its stream: what every configuration hands, whatever
/// carried the event (C-1265).
fn same_request(w: &mut Coordinator, name: &str) {
    let books = handed(w, name);
    let [book] = holding(&books, "OrderCreated")[..] else {
        panic!("{name} handed OrderCreated once: {books:?}");
    };
    let order = w.cover("order", "order-1");
    let stored = w.pages(&order);
    assert_eq!(book.cover, Some(order), "{name}: the event's stream");
    assert_eq!(book.pages, stored, "{name}: the event as stored");
}

/// `name`'s readiness as an App with no bus served reads it: its letters
/// and the streams their park marks hold, in the store; the streams the
/// runtime's memory holds; its halt, as its failure setting says of the
/// streams parked.
async fn readiness(w: &mut Coordinator, name: &str) -> ComponentReadiness {
    let registry = Arc::new(w.registry());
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
