//! What an application puts on its event bus for the handlers of other processes
//! (C-1506, C-2466, C-2474, C-2479, C-1541), over a real nats-server ([`crate::tests::buses`]) or RabbitMQ
//! ([`crate::tests::rabbit`]).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_bus_rabbitmq::RabbitError;
use angzarr_embedded::angzarr_bus::Outcome;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::v1::{Cover, EventPage};
use angzarr_embedded::{Answer, PublishFailure, Publishes, PUBLISHER};

use crate::tests::apart::Events;
use crate::tests::apps::records_each;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::buses::Message;
use crate::tests::fed_elsewhere::follows_orders;
use crate::tests::hosted::{until, until_passing};
use crate::tests::policy::locked;
use crate::tests::processed::handed;
use crate::tests::world::Coordinator;

/// Longer than any pause between two tries: gRPC's longest, and a fifth.
const A_PAUSE: Duration = Duration::from_secs(144);

/// How many events of one stream are recorded before the one that the broker does not take.
const BEFORE: u64 = 5;

/// A broker that does not take one event, though it is there.
pub(crate) struct Unwilling {
    to: Events,
    /// It does not take the event at this sequence, until it is `willing`.
    not: u64,
    willing: AtomicBool,
    /// How often it was sent that by then.
    refused: AtomicUsize,
}

impl Publishes for Unwilling {
    fn publish_committed<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> BoxFuture<'a, Result<(), Box<dyn PublishFailure + 'a>>> {
        let is_it = |page: &EventPage| page.plain_sequence() == self.not;
        if self.willing.load(Ordering::SeqCst) || !pages.iter().any(is_it) {
            return self.to.publish_committed(stream, pages);
        }
        self.refused.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            let refused = RabbitError::Publish {
                aggregate: stream.aggregate.clone(),
                sequence: self.not,
                ext_err_txt: "not this one".to_string(),
            };
            Err(Box::new(refused) as Box<dyn PublishFailure>)
        })
    }
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^(?:a runtime that publishes its events|an application whose events go) to <event bus>, a broker, which is away, and a projector "(\w+)" in another program$"#,
        |w, c| {
            let bus = w.row["event bus"].clone();
            follows_orders(w, c.text(0), "in another process", &bus);
            // Its queue is there from before, and it runs again once the broker does.
            w.ran_apart(c.text(0), "order");
            w.apart().away = true;
            goes_away(w);
            done()
        },
    ),
    when(r"^an order records three events$", |w, _| {
        Box::pin(async move {
            let events = ["OrderPlaced", "OrderPaid", "OrderShipped"];
            let records = events.map(|event| format!("Record{event}"));
            let order = w.business("order");
            records.iter().for_each(|record| order.sent(record));
            for (before, record) in records.iter().enumerate() {
                records_each(w, &[("order-1", record)]).await;
                // A new event is tried at once, and what is told of during a try joins the next.
                until("it is tried", || tried(w).len() > before);
            }
        })
    }),
    then(
        r"^an alert is raised at every try to connect that fails, once the few quick ones are spent, and no dead letter is written$",
        |w, _| {
            let quick = w.retry.max_retries as usize;
            // One for each event as it came, and none of them after a pause.
            let first = tried(w).len();
            let clock = Arc::clone(&w.hosted().clock);
            for tries in 1..=quick + 3 {
                until("the next try failed", || {
                    clock.advance(A_PAUSE);
                    tried(w).len() >= first + tries
                });
            }
            for (before, outcome) in tried(w).into_iter().enumerate() {
                let alert = before + 1 >= first + quick;
                assert_eq!(outcome, Outcome::Held { alert }, "after {before} tries");
            }
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    when(
        r"^the broker (?:comes back|is back, and no order records anything more)$",
        |w, _| {
            w.apart().away = false;
            comes_back(w);
            w.starts_apart();
            w.settled();
            done()
        },
    ),
    then(r"^the broker is sent the order's three events$", |w, _| {
        let stored = w.pages(&w.cover("order", "order-1"));
        assert_eq!(stored.len(), 3);
        assert_eq!(sent(w), stored);
        done()
    }),
    then(
        r#"^"(\w+)" handles each of them once, in sequence order$"#,
        |w, c| {
            let handed = handed(w, c.text(0), &w.cover("order", "order-1"));
            let pages = handed.into_iter().flat_map(|book| book.pages);
            let stored = w.pages(&w.cover("order", "order-1"));
            let (pages, stored) = (pages.map(sequence), stored.iter().cloned().map(sequence));
            assert_eq!(pages.collect::<Vec<_>>(), stored.collect::<Vec<_>>());
            done()
        },
    ),
    // C-2466
    given(
        r#"^orders "([\w-]+)" and "([\w-]+)" recorded OrderPlaced, and order "([\w-]+)" then OrderConfirmed$"#,
        |w, c| {
            Box::pin(async move {
                let records = [
                    (c.text(0), "RecordOrderPlaced"),
                    (c.text(1), "RecordOrderPlaced"),
                    (c.text(2), "RecordOrderConfirmed"),
                ];
                records_each(w, &records).await;
                until("the broker was tried", || !tried(w).is_empty());
            })
        },
    ),
    then(r"^the broker is sent the three events$", |w, _| {
        let sent = sent(w);
        let of = |order| w.pages(&w.cover("order", order));
        let orders = [of("order-1"), of("order-2")];
        assert_eq!(sent.len(), 3, "each once");
        for stored in orders {
            let theirs = sent.iter().filter(|page| stored.contains(page));
            assert_eq!(
                theirs.collect::<Vec<_>>(),
                stored.iter().collect::<Vec<_>>()
            );
        }
        done()
    }),
    then(
        r#"^"(\w+)" handles each of them once, each order's in sequence$"#,
        |w, c| {
            assert_eq!(handled(w, c.text(0), "order-1"), [0, 1]);
            assert_eq!(handled(w, c.text(0), "order-2"), [0]);
            done()
        },
    ),
    // C-2474
    given(
        r"^an application whose events go to <event bus>, a broker, which is away$",
        |w, _| {
            let bus = w.row["event bus"].clone();
            w.configured_as("beside the store", &bus);
            goes_away(w);
            done()
        },
    ),
    when(
        r#"^a client sends a command that order "([\w-]+)" accepts, naming no handler to wait for$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                let book = w.command(&order, "RecordOrderPlaced");
                w.handle(book).await;
            })
        },
    ),
    then(
        r"^the client is told at once that it is accepted, with the event that it recorded$",
        |w, _| {
            let answer = w.answer();
            assert_eq!(answer.delivery(), Some("APPLIED"), "{answer:?}");
            let stored = w.pages(&w.cover("order", "order-1"));
            assert_eq!(stored.len(), 1);
            let Some((_, Ok(Answer::Accepted(accepted)))) = w.handled.last() else {
                panic!("it is accepted");
            };
            let books = accepted.books().into_iter();
            assert_eq!(
                books.flat_map(|book| book.pages).collect::<Vec<_>>(),
                stored
            );
            done()
        },
    ),
    then(
        r"^that event is sent to the broker once that is back, also if the application was started again meanwhile$",
        |w, _| {
            until("the broker was tried", || !tried(w).is_empty());
            let before = tried(w).len();
            w.hosted().crash();
            w.hosted().settles = false;
            w.started();
            until("it is tried again", || tried(w).len() > before);
            comes_back(w);
            let stored = w.pages(&w.cover("order", "order-1"));
            assert_eq!(sent(w), stored);
            done()
        },
    ),
    // C-1541
    given(
        r"^a runtime whose event bus is <event bus>, and that bus, a broker, is itself the listener$",
        |w, _| {
            let bus = w.row["event bus"].clone();
            w.configured_as("beside the store", &bus);
            if let Some(bus) = w.apps.rabbit.take() {
                bus.witnesses(w, "order");
                w.apps.rabbit = Some(bus);
            }
            done()
        },
    ),
    then(r"^that broker is sent (\w+), once$", |w, _| {
        let stored = w.pages(&w.cover("order", "order-1"));
        assert_eq!(stored.len(), 1);
        assert_eq!(sent(w), stored);
        done()
    }),
    // C-2479
    given(
        r#"^an application over a store, SQLite, whose events go to <event bus>, a broker, and a projector "(\w+)" in another program$"#,
        |w, c| {
            let bus = w.row["event bus"].clone();
            follows_orders(w, c.text(0), "in another process", &bus);
            if let Some(bus) = w.apps.rabbit.take() {
                bus.witnesses(w, "order");
                w.apps.rabbit = Some(bus);
            }
            done()
        },
    ),
    given(
        r#"^the broker does not take the event at sequence (\d+) of order "([\w-]+)", though it is there$"#,
        |w, c| {
            Box::pin(async move {
                assert_eq!(c.arg::<u64>(0), BEFORE);
                let to = w.hosted().publishes_to.take().expect("a broker");
                let unwilling = Arc::new(Unwilling {
                    to,
                    not: BEFORE,
                    willing: AtomicBool::new(false),
                    refused: AtomicUsize::new(0),
                });
                w.hosted().publishes_to = Some(Arc::clone(&unwilling) as Events);
                w.apps.unwilling = Some(unwilling);
                w.hosted().settles = false;
                let order = w.cover("order", c.text(1));
                for _ in 0..=BEFORE {
                    let book = w.command(&order, "RecordHappened");
                    w.handle(book).await;
                }
                until("it was sent the event", || refused(w) > 0);
            })
        },
    ),
    when(
        r#"^order "([\w-]+)" records the event at sequence (\d+), which the broker takes, and nothing more$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                let book = w.command(&order, "RecordHappened");
                w.handle(book).await;
                let last = w.pages(&order).pop().map(sequence);
                assert_eq!(last, Some(c.arg(1)));
            })
        },
    ),
    then(
        r#"^"(\w+)" handles the events at sequences 5 and 6, in that order, each once$"#,
        |w, c| {
            let clock = Arc::clone(&w.hosted().clock);
            until_passing(&clock, "it is handed the last", || {
                handled(w, c.text(0), "order-1").len() > 6
            });
            let all: Vec<u64> = (0..=6).collect();
            assert_eq!(handled(w, c.text(0), "order-1"), all);
            done()
        },
    ),
    then(
        r"^the event at sequence 5 is sent to the broker again, until it takes it$",
        |w, _| {
            let (clock, before) = (Arc::clone(&w.hosted().clock), refused(w));
            until("it is sent again", || {
                clock.advance(A_PAUSE);
                refused(w) > before
            });
            let unwilling = w.apps.unwilling.as_ref().expect("a broker");
            unwilling.willing.store(true, Ordering::SeqCst);
            sends_all(w);
            let sent: Vec<u64> = sent(w).into_iter().map(sequence).collect();
            assert_eq!(sent, [0, 1, 2, 3, 4, 6, 5]);
            done()
        },
    ),
];

/// How often the broker was sent the event that it does not take.
fn refused(w: &Coordinator) -> usize {
    let unwilling = w.apps.unwilling.as_ref().expect("a broker");
    unwilling.refused.load(Ordering::SeqCst)
}

/// The broker goes away, and what sends to it is not done until it is back.
fn goes_away(w: &mut Coordinator) {
    if let Some(mut bus) = w.apps.bus.take() {
        bus.server_goes();
        w.apps.bus = Some(bus);
    }
    if let Some(bus) = w.apps.rabbit.take() {
        bus.witnesses(w, "order");
        bus.goes(w);
        w.apps.rabbit = Some(bus);
    }
    w.hosted().settles = false;
}

/// It is back, and has all that waited for it.
fn comes_back(w: &mut Coordinator) {
    if let Some(mut bus) = w.apps.bus.take() {
        bus.server_comes_back(w);
        w.apps.bus = Some(bus);
    }
    if let Some(bus) = w.apps.rabbit.take() {
        bus.comes_back(w);
        w.apps.rabbit = Some(bus);
    }
    w.hosted().settles = true;
    sends_all(w);
}

/// Pauses pass until nothing waits for the broker any more.
fn sends_all(w: &mut Coordinator) {
    let clock = Arc::clone(&w.hosted().clock);
    until("all is sent", || {
        clock.advance(A_PAUSE);
        waiting(w) == 0
    });
}

/// How many streams have something that waits for the broker, 256 at most.
fn waiting(w: &mut Coordinator) -> usize {
    use angzarr_embedded::angzarr_ports::EventStore as _;
    let open = (w.hosted()).outside(|store| store.open_streams(PUBLISHER, None, 256));
    open.expect("read").len()
}

/// What the broker was sent, in the order that it took it. It is asked once.
fn sent(w: &mut Coordinator) -> Vec<EventPage> {
    match (w.apps.bus.take(), w.apps.rabbit.take()) {
        (Some(bus), _) => bus.this.sent(w),
        (None, bus) => bus.expect("a bus").sent(w),
    }
}

/// The same, each with the format that its header names.
pub(crate) fn messages(w: &mut Coordinator) -> Vec<Message> {
    match (w.apps.bus.take(), w.apps.rabbit.take()) {
        (Some(bus), _) => bus.this.messages(w),
        (None, bus) => bus.expect("a bus").messages(w),
    }
}

/// The sequences that the projector `name` was handed of order `order`, as it was.
fn handled(w: &Coordinator, name: &str, order: &str) -> Vec<u64> {
    let handed = handed(w, name, &w.cover("order", order));
    let pages = handed.into_iter().flat_map(|book| book.pages);
    pages.map(sequence).collect()
}

fn sequence(page: EventPage) -> u64 {
    page.plain_sequence()
}

/// What the host was told of each try of the publisher's.
fn tried(w: &Coordinator) -> Vec<Outcome> {
    let failed = locked(&w.failed);
    let of = failed.iter().filter(|one| one.subscription == PUBLISHER);
    of.map(|one| one.outcome).collect()
}
