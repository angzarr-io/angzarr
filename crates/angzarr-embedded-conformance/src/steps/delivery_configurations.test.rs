//! delivery_configurations.feature (decision 14.171), its Background's
//! projectors and policy as sync_modes.feature's steps register them, here
//! the registry's for every call, run where a row says and fed by what it says
//! ([`Coordinator::configured_as`]).

use angzarr_embedded::angzarr_bus::format;
use angzarr_embedded::v1::{EventBook, EventPage};

use crate::tests::apps::records_each;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::buses::MOST;
use crate::tests::event_buses::messages;
use crate::tests::policy::locked;
use crate::tests::projecting::event_names;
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
    given(
        r"^the application's event bus is <event bus>, and its handlers run <handler runs>$",
        |w, _| {
            let (runs, bus) = (w.row["handler runs"].clone(), w.row["event bus"].clone());
            w.configured_as(&runs, &bus);
            done()
        },
    ),
    // C-1266
    given(
        r#"^"(\w+)" has processed the first of an order's three events, running <handler runs>, over <event bus>$"#,
        |w, c| {
            Box::pin(async move {
                w.configured.registered = true;
                let (runs, bus) = (w.row["handler runs"].clone(), w.row["event bus"].clone());
                w.configured_as(&runs, &bus);
                create(w, "order-1").await;
                assert_eq!(sequences(w, c.text(0)), [0]);
            })
        },
    ),
    given(
        r"^it now runs <new handler runs>, over <new event bus>$",
        |w, _| {
            moves(w);
            done()
        },
    ),
    when(r"^the order's next event is committed$", |w, _| {
        Box::pin(async move { records_each(w, &[("order-1", "AddItem")]).await })
    }),
    then(
        r#"^"(\w+)" is handed each of the order's events from its position on, exactly once, in sequence order$"#,
        |w, c| {
            // The first was the other configuration's.
            assert_eq!(sequences(w, c.text(0)), [0, 1, 2]);
            done()
        },
    ),
    then(r"^it is handed no event below its position$", |w, _| {
        w.quiet();
        assert_eq!(sequences(w, "OrderSummary"), [0, 1, 2]);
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
    // C-2375
    given(
        r"^an application whose platform has business messages written in ([^,]+), its events carried by <event bus>, a broker$",
        |w, _| {
            assert_eq!(
                w.row["format"],
                format::PROTOBUF,
                "the platform hands in none"
            );
            w.configured.registered = true;
            let bus = w.row["event bus"].clone();
            w.configured_as("in another process", &bus);
            if let Some(bus) = w.apps.rabbit.take() {
                bus.witnesses(w, "order");
                w.apps.rabbit = Some(bus);
            }
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" records an event, and then one that is larger than the broker carries$"#,
        |w, c| {
            let order = c.arg::<String>(0);
            Box::pin(async move {
                for size in [1, MOST + 1] {
                    let cover = w.cover("order", &order);
                    let mut book = w.command(&cover, "AddItem");
                    let page = book.page.as_mut().expect("a page");
                    page.payload.as_mut().expect("a payload").value = vec![7; size].into();
                    w.handle(book).await;
                }
            })
        },
    ),
    then(
        r#"^"(\w+)" is handed both, the same as in every other format$"#,
        |w, c| {
            let books = handed(w, c.text(0));
            let pages = books.into_iter().flat_map(|book| book.pages);
            let stored = w.pages(&w.cover("order", "order-1"));
            assert_eq!(stored.len(), 2);
            assert!(pages.collect::<Vec<_>>() == stored, "each whole, as stored");
            done()
        },
    ),
    then(
        r"^what the store keeps and the broker is sent names (.+) for each of the two$",
        |w, c| {
            let name = c.text(0).to_string();
            let stored = w.pages(&w.cover("order", "order-1"));
            assert_eq!(
                stored.iter().map(format::of).collect::<Vec<_>>(),
                [&name; 2]
            );
            let sent = messages(w).into_iter();
            let (pages, names): (Vec<_>, Vec<_>) = sent.unzip();
            assert!(pages[1].body.is_none(), "it was too large");
            assert_eq!(names, [Some(name.clone()), Some(name)]);
            done()
        },
    ),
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

/// The application stopped, and started as the row says next, the handlers' records
/// with them wherever they run; the order's second event was committed between.
fn moves(w: &mut Coordinator) {
    w.hosted().stops();
    let records = w.hosted().backed_up();
    w.write(&w.cover("order", "order-1"), &["ItemAdded"]);
    let runs = w.row["new handler runs"].clone();
    let bus = w.row["new event bus"].clone();
    w.configured_as(&runs, &bus);
    if w.apps.apart.is_some() {
        w.handlers().hosted().moves_to(records);
    }
}

/// The sequences of the order that `name` was handed, in the order handed.
fn sequences(w: &Coordinator, name: &str) -> Vec<u64> {
    let books = handed(w, name);
    let pages = books.iter().flat_map(|book| &book.pages);
    pages.map(EventPage::plain_sequence).collect()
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
