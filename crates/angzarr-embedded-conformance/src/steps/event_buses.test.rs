//! What an application puts on its event bus for the handlers of other processes
//! (C-1506), over a real nats-server ([`crate::tests::buses`]).

use std::time::Duration;

use angzarr_embedded::angzarr_bus::Outcome;
use angzarr_embedded::PUBLISHER;

use crate::tests::apps::records_each;
use crate::tests::bind::{done, given, then, when, Binding};
use crate::tests::buses::Bus;
use crate::tests::hosted::until;
use crate::tests::policy::locked;
use crate::tests::server::NatsServer;
use crate::tests::world::Coordinator;

/// Longer than any pause between two tries: gRPC's longest, and a fifth.
const A_PAUSE: Duration = Duration::from_secs(144);

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r"^a runtime that publishes its events to <event bus>, a broker, which is away$",
        |w, _| {
            w.holds_for("event bus", "NATS");
            let mut bus = Bus::joined_by(w, NatsServer::start());
            w.hosted().publishes_to = Some(bus.this.events(w));
            bus.server_goes();
            w.apps.bus = Some(bus);
            // The publisher is not done until the broker is back.
            w.hosted().settles = false;
            done()
        },
    ),
    when(r"^an order records three events$", |w, _| {
        Box::pin(async move {
            let events = ["OrderPlaced", "OrderPaid", "OrderShipped"];
            let records = events.map(|event| format!("Record{event}"));
            let records = records.each_ref().map(|one| ("order-1", one.as_str()));
            records_each(w, &records).await;
        })
    }),
    then(
        r"^an alert is raised at every try to connect that fails, once the few quick ones are spent, and no dead letter is written$",
        |w, _| {
            let quick = w.retry.max_retries as usize;
            for tries in 1..quick + 4 {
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
        let mut bus = w.apps.bus.take().expect("a bus");
        bus.server_comes_back(w);
        w.apps.bus = Some(bus);
        // It waits for its next try.
        w.hosted().clock.advance_ending(A_PAUSE);
        w.hosted().settles = true;
        w.settled();
        done()
    }),
    then(
        r"^the broker is sent the order's three events, once each, in sequence order$",
        |w, _| {
            let bus = w.apps.bus.take().expect("a bus");
            let stored = w.pages(&w.cover("order", "order-1"));
            assert_eq!(stored.len(), 3);
            assert_eq!(bus.this.sent(w), stored);
            w.apps.bus = Some(bus);
            done()
        },
    ),
];

/// What the host was told of each try of the publisher's.
fn tried(w: &Coordinator) -> Vec<Outcome> {
    let failed = locked(&w.failed);
    let of = failed.iter().filter(|one| one.subscription == PUBLISHER);
    of.map(|one| one.outcome).collect()
}
