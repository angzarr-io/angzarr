//! A target that restarts, away for longer than the few tries of a step take
//! (docs/intent/bus/bus-design.md, *How long it waits*): nothing is left for a
//! person, and with more tries nobody is alerted either.
//!
//! Two programs, each an App on a file of its own, over the command bus of a real
//! nats-server ([`crate::tests::buses`]): the policy of one sends the inventory of
//! the other a command for each order's event. The time is the sender's clock,
//! which the test moves; what happens to the target waits for what the sender
//! has met, never for time.

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::v1::{event_meta, Cover};
use angzarr_embedded::OnRetryable;

use crate::tests::application::sends_elsewhere;
use crate::tests::apps::{records_each, sends};
use crate::tests::block_on;
use crate::tests::buses::{Other, To};
use crate::tests::command_buses::takes_from_a_bus;
use crate::tests::hosted::{until, until_passing, TEN_SECONDS};
use crate::tests::policy::Arm;
use crate::tests::server::NatsServer;
use crate::tests::world::Coordinator;

const POLICY: &str = "OrderToInventory";
const SIX_HOURS: Duration = Duration::from_secs(6 * 60 * 60);
/// Longer than any test lets pass: no call here ends because time does.
const NEVER: Duration = Duration::from_secs(365 * 24 * 60 * 60);
/// More orders than a policy handles at once.
const ORDERS: usize = 12;

/// The two programs.
struct Programs {
    /// The sender's, the target's beside it on the bus.
    w: Coordinator,
    inventory: Cover,
    orders: Vec<String>,
    /// How many events the orders have recorded.
    recorded: u64,
}

impl Programs {
    /// Both, the sender set to more tries than a restart takes, if it is `patient`.
    fn new(patient: bool) -> Programs {
        let mut w = Coordinator::on_an_app();
        let reserve = (Arm::Command, "ReserveStock");
        let reserve = sends("OrderPlaced", "inventory", reserve, "inv-7");
        sends_elsewhere(&mut w, POLICY, "inventory", vec![reserve]);
        w.business("order").sent("RecordOrderPlaced");
        if patient {
            w.retry = OnRetryable {
                max_retries: 8,
                ..OnRetryable::default()
            };
        }
        let hosted = w.hosted();
        hosted.waits_between_tries = true;
        hosted.settles = false;
        hosted.elsewhere_within = Some(NEVER);
        hosted.logic_within = Some(NEVER);
        let inventory = w.cover("inventory", "inv-7");
        takes_from_a_bus(&mut w, NatsServer::start(), &inventory);
        let orders = (0..ORDERS).map(|n| format!("order-{n}")).collect();
        Programs {
            w,
            inventory,
            orders,
            recorded: 0,
        }
    }

    /// Each of `orders` records one more event.
    fn record(&mut self, orders: Range<usize>) {
        self.recorded += orders.len() as u64;
        let orders = self.orders[orders].iter();
        let records: Vec<_> = orders.map(|one| (&**one, "RecordOrderPlaced")).collect();
        block_on(records_each(&mut self.w, &records));
    }

    /// The waits between tries that the sender has asked for, each about as long as
    /// `of`.
    fn waited(&mut self, of: Duration) -> usize {
        let slept = self.w.hosted().slept.lock().expect("not poisoned");
        let about = of * 9 / 10..of * 11 / 10;
        slept.iter().filter(|wait| about.contains(*wait)).count()
    }

    /// Time passes until `holds`.
    fn passes_until(&mut self, what: &str, holds: impl Fn(&mut Programs) -> bool) {
        let clock = Arc::clone(&self.w.hosted().clock);
        until_passing(&clock, what, || holds(self));
    }

    /// The target stops in good order with one command under way, which it answers,
    /// once the sender was refused another. It is away from then on, and each of
    /// `again` records another event meanwhile.
    fn target_stops(&mut self, again: Range<usize>) {
        self.record(0..1);
        until("the first command is recorded", || {
            self.w.other(0).joined.taken().answers().len() == 1
        });
        let root = self.inventory.root.clone().expect("a root");
        let target = self.w.elsewhere(0).business("inventory");
        let hold = target.hangs_on(vec![root]);
        self.record(1..2);
        hold.blocks(1);
        let stopped = self.w.other(0).joined.stops();
        self.record(2..ORDERS);
        until("the sender is refused", || {
            self.waited(Duration::from_millis(100)) > 0
        });
        hold.let_go();
        let ended = async { tokio::time::timeout(TEN_SECONDS, stopped).await };
        let ended = self.w.elsewhere(0).hosted().block_outside(ended);
        ended.expect("it ends").expect("it does not panic");
        assert_eq!(self.w.other(0).joined.taken().given(), 2);
        self.w.elsewhere(0).hosted().stops();
        self.record(again);
    }

    /// The target starts again, on what it kept.
    fn target_starts(&mut self) {
        let Other { world, joined } = self.w.other(0);
        joined.taken = None;
        joined.listens(world, To::Stream(&self.inventory));
    }

    /// How many events of the orders the policy is past.
    fn handled(&self) -> u64 {
        let orders = self.orders.iter().map(|one| self.w.cover("order", one));
        orders.map(|order| self.w.position(POLICY, &order)).sum()
    }

    /// The inventory recorded the command for each event that the policy is past,
    /// each once.
    fn recorded_once(&mut self) {
        let pages = self.w.elsewhere(0).persisted(&self.inventory);
        let causes: BTreeSet<Vec<u8>> = (pages.iter())
            .map(|page| {
                let meta = page.meta.as_ref().expect("its meta");
                match &meta.causation {
                    Some(event_meta::Causation::Command(cause)) => {
                        cause.command_id.as_ref().expect("its id").value.to_vec()
                    }
                    other => panic!("a command caused it: {other:?}"),
                }
            })
            .collect();
        assert_eq!(causes.len(), pages.len(), "one was recorded twice");
        assert_eq!(pages.len() as u64, self.handled());
    }
}

/// WHY: a program that is released again is away for seconds, and whoever runs its
/// senders should not hear of it (ruling 583). With more tries they
/// last for longer than the restart does: no dead letter is written, so nobody is
/// alerted, though the default tries of every command were over by then.
#[test]
fn a_restart_passes_unnoticed_where_the_tries_outlast_it() {
    let mut programs = Programs::new(true);
    programs.target_stops(0..ORDERS);
    programs.passes_until("a try more than the default", |all| {
        all.waited(Duration::from_millis(800)) > 0
    });
    programs.target_starts();
    programs.passes_until("every event is handled", |all| {
        all.handled() == all.recorded
    });
    programs.recorded_once();
    assert_eq!(programs.w.letters(), []);
    assert_eq!(programs.w.alerts(), Vec::<String>::new());
}

/// WHY: a restart can take longer than any number of tries, and whoever runs the
/// senders has nothing to do after it all the same (rulings 686, 690). With the
/// defaults the tries are over in less than a second: each order waits, somebody is
/// told, and it goes on by itself with what follows, no order recording again.
#[test]
fn a_longer_absence_leaves_no_dead_letter() {
    let mut programs = Programs::new(false);
    programs.target_stops(0..ORDERS);
    programs.passes_until("every order's tries are over", |all| {
        all.w.alerts().len() >= ORDERS
    });
    assert_eq!(programs.w.letters(), []);
    let clock = Arc::clone(&programs.w.hosted().clock);
    clock.advance(SIX_HOURS);
    assert_eq!(programs.handled(), 2, "those before it stopped");
    programs.target_starts();
    programs.passes_until("every event is handled", |all| {
        all.handled() == all.recorded
    });
    programs.recorded_once();
    assert_eq!(programs.w.letters(), []);
}
