//! What an application puts on its event bus for the handlers of other processes
//! (C-1506), over a real nats-server ([`crate::tests::buses`]) or RabbitMQ
//! ([`crate::tests::rabbit`]).

use std::time::Duration;

use angzarr_embedded::angzarr_bus::Outcome;
use angzarr_embedded::v1::EventPage;
use angzarr_embedded::PUBLISHER;

use crate::tests::apps::records_each;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::fed_elsewhere::follows_orders;
use crate::tests::hosted::until;
use crate::tests::policy::locked;
use crate::tests::processed::handed;
use crate::tests::world::Coordinator;

/// Longer than any pause between two tries: gRPC's longest, and a fifth.
const A_PAUSE: Duration = Duration::from_secs(144);

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a runtime that publishes its events to <event bus>, a broker, which is away, and a projector "(\w+)" in another program$"#,
        |w, c| {
            let bus = w.row["event bus"].clone();
            follows_orders(w, c.text(0), "in another process", &bus);
            // Its queue is there from before, and it runs again once the broker does.
            w.ran_apart(c.text(0), "order");
            w.apart().away = true;
            if let Some(mut bus) = w.apps.bus.take() {
                bus.server_goes();
                w.apps.bus = Some(bus);
            }
            if let Some(bus) = w.apps.rabbit.take() {
                bus.witnesses(w, "order");
                bus.goes(w);
                w.apps.rabbit = Some(bus);
            }
            // The publisher is not done until the broker is back.
            w.hosted().settles = false;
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
            for tries in tried(w).len()..quick + 4 {
                until("the next try failed", || tried(w).len() == tries);
                w.hosted().clock.advance_ending(A_PAUSE);
            }
            until("the last failed", || tried(w).len() == quick + 4);
            let alerts = tried(w).into_iter().enumerate();
            for (before, outcome) in alerts {
                let alert = before >= quick;
                assert_eq!(outcome, Outcome::Held { alert }, "after {before} tries");
            }
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    when(r"^the broker comes back$", |w, _| {
        if let Some(mut bus) = w.apps.bus.take() {
            bus.server_comes_back(w);
            w.apps.bus = Some(bus);
        }
        if let Some(bus) = w.apps.rabbit.take() {
            bus.comes_back(w);
            w.apps.rabbit = Some(bus);
        }
        // It waits for its next try.
        w.hosted().clock.advance_ending(A_PAUSE);
        w.hosted().settles = true;
        w.apart().away = false;
        w.starts_apart();
        w.settled();
        done()
    }),
    then(r"^the broker is sent the order's three events$", |w, _| {
        let stored = w.pages(&w.cover("order", "order-1"));
        assert_eq!(stored.len(), 3);
        let sent = match (w.apps.bus.take(), w.apps.rabbit.take()) {
            (Some(bus), _) => bus.this.sent(w),
            (None, bus) => bus.expect("a bus").sent(w),
        };
        assert_eq!(sent, stored);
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
];

fn sequence(page: EventPage) -> u64 {
    page.plain_sequence()
}

/// What the host was told of each try of the publisher's.
fn tried(w: &Coordinator) -> Vec<Outcome> {
    let failed = locked(&w.failed);
    let of = failed.iter().filter(|one| one.subscription == PUBLISHER);
    of.map(|one| one.outcome).collect()
}
