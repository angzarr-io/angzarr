//! A target that restarts, away for longer than the few tries of a step take: what
//! its senders' platform sets so that nothing is left for a person
//! (docs/intent/bus/bus-design.md, *A target that restarts*), and what is left
//! where it sets nothing.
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
/// The age that the platform has dead letters put back at.
const TEN_MINUTES: Duration = Duration::from_secs(10 * 60);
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
    /// Both, the sender set as the Bus page says for a target that restarts, if it
    /// is `patient`.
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
        hosted.put_back_after = patient.then_some(TEN_MINUTES);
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
/// senders should not hear of it (ruling 583). With the two settings the tries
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

/// WHY: a restart can take longer than any number of tries. The dead letters that it
/// left are put back by their age, so none is left for a person then either
/// (ruling 583). Here each is of its order's last event: what waited behind it would
/// come with the order's next (docs/intent/bus/bus-design.md, *Putting back*).
#[test]
fn what_a_longer_absence_left_is_put_back_by_its_age() {
    let mut programs = Programs::new(true);
    programs.target_stops(0..2);
    programs.passes_until("every order's tries are over", |all| {
        all.w.letters().len() == ORDERS
    });
    programs.target_starts();
    programs.passes_until("every event is handled", |all| {
        all.handled() == all.recorded
    });
    programs.recorded_once();
    assert_eq!(programs.w.letters(), []);
}

/// WHY: every order that recorded again while the target was away has events behind
/// the one that the dead letter is of. Nothing is left for a person only if they are
/// handled too, and not when that order next records something, which may be never
/// (ruling 583; docs/intent/bus/bus-design.md, *A target that restarts*: the age
/// serves "for whatever lasts longer").
#[test]
fn what_waited_behind_a_dead_letter_is_handled_after_it_is_put_back() {
    let mut programs = Programs::new(true);
    programs.target_stops(0..ORDERS);
    programs.passes_until("every order's tries are over", |all| {
        all.w.letters().len() == ORDERS
    });
    programs.target_starts();
    programs.passes_until("every event is handled", |all| {
        all.handled() == all.recorded
    });
    programs.recorded_once();
    assert_eq!(programs.w.letters(), []);
}

/// WHY: this is why a platform sets them. With the defaults the tries are over in
/// less than a second, and each order's dead letter still waits for a person
/// long after the target is back, holding up what follows it.
#[test]
fn with_the_defaults_a_restart_leaves_dead_letters() {
    let mut programs = Programs::new(false);
    programs.target_stops(0..ORDERS);
    programs.passes_until("every order's tries are over", |all| {
        all.w.letters().len() == ORDERS
    });
    programs.target_starts();
    let clock = Arc::clone(&programs.w.hosted().clock);
    clock.advance(2 * TEN_MINUTES);
    programs.w.hosted().settles = true;
    programs.w.settled();
    assert_eq!(programs.w.letters().len(), ORDERS);
    programs.recorded_once();
    assert_eq!(programs.handled(), 2, "those before it stopped");
}
