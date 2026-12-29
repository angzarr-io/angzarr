//! Handlers in another process than the events they follow
//! ([`crate::tests::apart`]): what they are handed, and what stops them.

use std::sync::Arc;

use angzarr_embedded::v1::{Cover, EventPage};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;

use crate::tests::apps::{of_order, records_each};
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::hosted::Hosted;
use crate::tests::moved_store::{exported, imported};
use crate::tests::processed::{handed, Projected};
use crate::tests::projecting::run_inline_of;
use crate::tests::upcasting::Keying;
use crate::tests::world::{sref, Coordinator};

/// The projector of the scenarios that name one.
const ARCHIVE: &str = "OrderArchive";

/// The order of catch_up.feature.
const ORDER: &str = "0192a6b0-0000-7000-8000-000000000090";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-1518, C-1519
    given(
        r#"^a projector "(\w+)" of aggregate "order" running <handler runs>, fed over <event bus> by the coordinator that holds "order"$"#,
        |w, c| {
            let (runs, bus) = (w.row["handler runs"].clone(), w.row["event bus"].clone());
            follows_orders(w, c.text(0), &runs, &bus);
            done()
        },
    ),
    given(
        r#"^"(\w+)" has processed order "([\w-]+)" to next_sequence (\d+), its events at sequences 3 and 4 committed while the stream was lost$"#,
        |w, c| {
            has_processed(w, c.text(0), c.text(1), c.arg(2));
            w.started();
            w.loses_the_line();
            done()
        },
    ),
    when(r"^the stream is restored$", |w, _| {
        w.starts_apart();
        done()
    }),
    then(
        r#"^no event of order "([\w-]+)" is handed to "(\w+)", and the connection listed no stream$"#,
        |w, c| {
            w.quiet();
            w.apart().world.quiet();
            assert_eq!(sequences(w, c.text(1), c.text(0)), Vec::<u64>::new());
            let asked = w.apart().asked();
            assert!(asked.iter().all(|call| call == "Subscribe"), "{asked:?}");
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" records the event at sequence 5$"#,
        |w, c| Box::pin(async move { records_each(w, &[(c.text(0), "RecordHappened")]).await }),
    ),
    when(
        r#"^an operator asks for "(\w+)" to be caught up on that order$"#,
        |w, c| {
            let order = Scope::Stream(w.cover("order", ORDER));
            let world = &mut w.apart().world;
            let caught = world.started().caught_up_on(c.text(0), order);
            assert_eq!(caught.len(), 1, "{caught:?}");
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed the events of order "([\w-]+)" from sequence (\d+) on, each once, in sequence order$"#,
        |w, c| {
            let stored = w.pages(&w.cover("order", c.text(1))).len() as u64;
            let from: u64 = c.arg(2);
            let expected: Vec<u64> = (from..stored).collect();
            assert_eq!(sequences(w, c.text(0), c.text(1)), expected);
            done()
        },
    ),
    given(
        r#"^an event of order "([\w-]+)" cannot be upcast where it is held$"#,
        |w, _| {
            let rule = ("OrderPlacedV1".to_string(), "OrderPlaced".to_string());
            let mut sidecar = w.sidecar("order");
            sidecar.rules.extend([rule]);
            // The upcaster gives nothing for it.
            sidecar.keying = Keying::Without(0);
            done()
        },
    ),
    when(
        r#"^that event is committed, and then an event of order "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                let old = ("order-1", "RecordOrderPlacedV1");
                records_each(w, &[old, (c.text(0), "RecordOrderPlaced")]).await;
            })
        },
    ),
    then(
        r#"^"(\w+)" is handed the event of order "([\w-]+)"$"#,
        |w, c| {
            assert_eq!(sequences(w, c.text(0), c.text(1)), [0]);
            done()
        },
    ),
    then(
        r#"^its dead letter names that event of order "([\w-]+)", and no later event of that order is handed to it$"#,
        |w, c| {
            let order = w.cover("order", c.text(0));
            let letters = w.apart().world.letters();
            let [letter] = &letters[..] else {
                panic!("one dead letter: {letters:?}");
            };
            assert_eq!((&letter.stream, letter.event.plain_sequence()), (&order, 0));
            Box::pin(async move {
                // One that needs no history to be recorded.
                w.business("order").declare_fact("OrderNoted");
                let fact = w.fact(&order, "OrderNoted", "noted-1");
                w.handle(fact).await;
                assert_eq!(sequences(w, ARCHIVE, "order-1"), Vec::<u64>::new());
            })
        },
    ),
    then(
        r"^its connection to the coordinator was not dropped$",
        |w, _| {
            let subscribed = w.apart().asked();
            let subscribed = subscribed.iter().filter(|call| *call == "Subscribe");
            assert_eq!(subscribed.count(), 1);
            done()
        },
    ),
    // C-1520
    given(
        r#"^the projector "(\w+)" keeps its records in a store of its own, SQLite, which holds no order$"#,
        |w, c| {
            follows_orders(w, c.text(0), "in another process", "the in-process bus");
            done()
        },
    ),
    given(
        r#"^its position on order "([\w-]+)" is past sequence (\d+)$"#,
        |w, c| {
            let last: usize = c.arg(1);
            let events = vec!["Happened"; last + 1];
            w.write(&w.cover("order", c.text(0)), &events);
            has_processed(w, ARCHIVE, c.text(0), last as u64 + 1);
            w.started();
            assert_eq!(w.apart().world.store_covers("order"), []);
            done()
        },
    ),
    when(
        r#"^<what happens> and "OrderArchive" is started on it$"#,
        |w, _| {
            let what = w.row["what happens"].clone();
            w.apart().world.hosted().stops();
            match what.as_str() {
                "that store is opened again" => {}
                "that store is exported and imported into an empty one," => moves_apart(w),
                other => panic!("no such thing happens: {other}"),
            }
            w.starts_apart();
            done()
        },
    ),
    then(r"^nothing is refused or reported missing$", |w, _| {
        w.settled();
        assert_eq!(w.alerts(), Vec::<String>::new());
        assert_eq!(w.apart().world.letters(), []);
        done()
    }),
    then(
        r#"^the next event that "(\w+)" is handed of order "([\w-]+)" is the one at sequence (\d+)$"#,
        |w, c| {
            Box::pin(async move {
                records_each(w, &[(c.text(1), "RecordHappened")]).await;
                assert_eq!(sequences(w, c.text(0), c.text(1)), [c.arg::<u64>(2)]);
            })
        },
    ),
    // C-1452
    given(
        r#"^aggregate "order" is held by a coordinator in another process$"#,
        |w, _| {
            w.business("order").sent("RecordOrderPlaced");
            w.configured_as("in another process", "the in-process bus");
            done()
        },
    ),
    given(
        r#"^the projector "(\w+)" follows aggregates "order" and "payment"$"#,
        |w, c| {
            run_inline_of(w, c.text(0), &["order", "payment"]);
            // The projector's own process has the payments.
            w.absent.insert("payment".to_string());
            let payments = w.apart().world.business("payment");
            payments.sent("RecordPaymentCaptured");
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" records OrderPlaced and payment "([\w-]+)" records PaymentCaptured$"#,
        |w, c| {
            Box::pin(async move {
                records_each(w, &[(c.text(0), "RecordOrderPlaced")]).await;
                let payment = w.cover("payment", c.text(1));
                let world = &mut w.apart().world;
                world.record(&payment, "PaymentCaptured", None).await;
                let answer = world.answer();
                assert_eq!(answer.delivery(), Some("APPLIED"), "{answer:?}");
            })
        },
    ),
    then(
        r#"^"(\w+)" is handed the OrderPlaced event and the PaymentCaptured event, once each$"#,
        |w, c| {
            let board = w.projecting.iter().find(|one| one.name == c.text(0));
            let board = Arc::clone(&board.expect("the projector").handed);
            assert_eq!(of_order(w, "order-1", &board), ["OrderPlaced"]);
            let payment = w.cover("payment", "pay-1");
            let handed = board.lock().unwrap().clone();
            let payments = handed.iter().filter(|(of, _)| *of == payment);
            let payments: Vec<&str> = payments.map(|(_, event)| &**event).collect();
            assert_eq!(payments, ["PaymentCaptured"]);
            done()
        },
    ),
    // C-1532
    given(
        r#"^events reach "(\w+)" over <event bus>, a broker$"#,
        |w, c| {
            let bus = w.row["event bus"].clone();
            follows_orders(w, c.text(0), "in another process", &bus);
            w.ran_apart(c.text(0), "order");
            done()
        },
    ),
    given(
        r#"^"(\w+)" has processed order "([\w-]+)" to next_sequence (\d+), its events at sequences 3 and 4 committed while "\w+" was away and held by the broker$"#,
        |w, c| {
            has_processed(w, c.text(0), c.text(1), c.arg(2));
            w.apart().away = true;
            w.started();
            // The events were put in the store by nobody who told of them.
            let order = w.cover("order", c.text(1));
            let (pages, hosted) = (w.pages(&order), w.hosted());
            let broker = hosted.publishes_to.clone().expect("a broker");
            let sent = hosted.block_outside(broker.publish_committed(&order, &pages));
            sent.expect("the broker has them");
            done()
        },
    ),
    when(r#"^"(\w+)" connects again$"#, |w, _| {
        w.apart().away = false;
        w.starts_apart();
        w.settled();
        done()
    }),
    then(
        r#"^it is handed the events at sequences 3 and 4 of it, each once, in sequence order, with no later event committed$"#,
        |w, _| {
            assert_eq!(sequences(w, "OrderSummary", ORDER), [3, 4]);
            assert_eq!(w.pages(&w.cover("order", ORDER)).len(), 5);
            done()
        },
    ),
];

/// The projector `name` of the orders, its events carried as the words say.
pub(crate) fn follows_orders(w: &mut Coordinator, name: &str, runs: &str, bus: &str) {
    w.business("order").sent("RecordHappened");
    let orders = || Projected {
        aggregates: vec!["order".to_string()],
        ..Projected::default()
    };
    w.projectors.entry(name.to_string()).or_insert_with(orders);
    w.caught.inline = true;
    w.configured_as(runs, bus);
}

/// `name`, in its own process, is past the events of `order` before `next`.
fn has_processed(w: &mut Coordinator, name: &str, order: &str, next: u64) {
    let order = w.cover("order", order);
    let marked = (w.apart().world.hosted())
        .outside(|store| angzarr_embedded::testing::mark(store, name, sref(&order), next));
    marked.expect("the position is written");
}

/// The sequences that `name` was handed of `order`, in the order handed.
fn sequences(w: &Coordinator, name: &str, order: &str) -> Vec<u64> {
    let order: Cover = w.cover("order", order);
    let books = handed(w, name, &order);
    let pages = books.iter().flat_map(|book| &book.pages);
    pages.map(EventPage::plain_sequence).collect()
}

/// The store of the handlers' process, which ended, exported and imported into an
/// empty one that it then runs on.
fn moves_apart(w: &mut Coordinator) {
    let hosted = w.apart().world.hosted();
    let mut next = Hosted::new();
    next.clock = Arc::clone(&hosted.clock);
    let first = std::mem::replace(hosted, next);
    imported(hosted, &exported(&first));
}
