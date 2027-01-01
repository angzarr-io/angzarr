//! A target that restarts (docs/intent/bus/bus-design.md, *How long it waits*): nothing is
//! left for a person, and after a short absence nobody is alerted either.
//!
//! Two programs, each an App on a file of its own, the one reached over gRPC
//! ([`crate::tests::processes`]): the policy of one sends the inventory of
//! the other a command for each order's event. The time is the sender's clock,
//! which the test moves; what happens to the target waits for what the sender
//! has met, never for time.

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::v1::{event_meta, Cover};
use angzarr_embedded::PAUSES;

use crate::tests::application::sends_elsewhere;
use crate::tests::apps::{records_each, sends};
use crate::tests::block_on;
use crate::tests::hosted::{until, until_passing, TEN_SECONDS};
use crate::tests::other_processes::{answers, reached_elsewhere};
use crate::tests::policy::Arm;
use crate::tests::world::Coordinator;

const POLICY: &str = "OrderToInventory";
const SIX_HOURS: Duration = Duration::from_secs(6 * 60 * 60);
/// Longer than any test lets pass: no call here ends because time does.
const NEVER: Duration = Duration::from_secs(365 * 24 * 60 * 60);
/// More orders than a policy handles at once.
const ORDERS: usize = 12;

/// The two programs.
struct Programs {
    /// The sender's, the target's beside it.
    w: Coordinator,
    inventory: Cover,
    orders: Vec<String>,
    /// How many events the orders have recorded.
    recorded: u64,
}

impl Programs {
    /// Both, set as they are by default.
    fn new() -> Programs {
        let mut w = Coordinator::on_an_app();
        let reserve = (Arm::Command, "ReserveStock");
        let reserve = sends("OrderPlaced", "inventory", reserve, "inv-7");
        sends_elsewhere(&mut w, POLICY, "inventory", vec![reserve]);
        w.business("order").sent("RecordOrderPlaced");
        let hosted = w.hosted();
        hosted.waits_between_tries = true;
        hosted.settles = false;
        hosted.elsewhere_within = Some(NEVER);
        hosted.logic_within = Some(NEVER);
        let inventory = w.cover("inventory", "inv-7");
        reached_elsewhere(&mut w, std::slice::from_ref(&inventory));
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

    /// Whether the sender waits for the first pause of some order.
    fn waits(&mut self) -> bool {
        let slept = self.w.hosted().slept.lock().expect("not poisoned");
        slept.contains(&PAUSES.initial.unsigned_abs())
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
            answers(&self.w).len() == 1
        });
        let root = self.inventory.root.clone().expect("a root");
        let target = self.w.elsewhere(0).business("inventory");
        let hold = target.hangs_on(vec![root]);
        self.record(1..2);
        hold.blocks(1);
        let stopping = self.w.apps.processes[0].stopping(TEN_SECONDS);
        self.record(2..ORDERS);
        until("the sender is refused", || self.waits());
        hold.let_go();
        self.w.apps.processes[0].stops(stopping);
        let given = self.w.elsewhere(0).business("inventory").delivered();
        assert_eq!(given.len(), 2);
        self.record(again);
    }

    /// The target starts again, on what it kept.
    fn target_starts(&mut self) {
        self.w.apps.processes[0].starts();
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
/// senders should not hear of it (ruling 583). It is back before the third try, of which
/// somebody would be told.
#[test]
fn a_short_restart_passes_unnoticed() {
    let mut programs = Programs::new();
    programs.target_stops(0..0);
    programs.target_starts();
    programs.passes_until("every event is handled", |all| {
        all.handled() == all.recorded
    });
    programs.recorded_once();
    assert_eq!(programs.w.letters(), []);
    assert_eq!(programs.w.alerts(), Vec::<String>::new());
}

/// WHY: a restart can take hours, and whoever runs the senders has nothing to do after it
/// all the same (rulings 686, 690): each order waits, somebody is told, and it goes on by
/// itself with what follows, no order recording again.
#[test]
fn a_longer_absence_leaves_no_dead_letter() {
    let mut programs = Programs::new();
    programs.target_stops(0..ORDERS);
    programs.passes_until("somebody is told of every order", |all| {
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
