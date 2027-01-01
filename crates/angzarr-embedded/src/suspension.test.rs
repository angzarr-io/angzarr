//! A handler suspended for the streams it stopped at, over a store in memory:
//! the scenarios of handler_failure.feature and handler_suspension.feature with
//! the toy aggregates in the shop's place, the account for the order and the
//! ledger for the payment. What the store makes of each write is
//! angzarr-ports' suite's.
//!
//! The clock is tokio's, stopped: it moves only when every task waits.

use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::{Outcome, Report};
use angzarr_ports::{tombstone, BoxFuture, RuntimeStore, Suspended, Suspension};
use tokio::sync::Barrier;

use angzarr_store_sqlite::SqliteStore;

use crate::angzarr_proto_transport_distributed::v1::{
    CatchUpOutcome, ResumeSuspensionRequest, StreamCatchUp,
};
use crate::angzarr_router::aggregate::AggregateDispatch;
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::CodedError;
use crate::angzarr_router::policy::{self, PolicyDispatch};
use crate::angzarr_router::Deadline;
use crate::event_handler::tests::{
    away, bug, Books, Scripted, Tasks, World, POLICY, PROJECTOR, RETRY,
};
use crate::testing::{to_end, Logged};
use crate::toys::account::cmd;
use crate::toys::prelude::*;
use crate::toys::{
    accepted, at, command, cover, failing_ledger, ledger, letters, looked, registry, Account,
    Edit as _, Ledger, Named, Scope, RECORD,
};
use crate::v1::{
    diagnostic_arg, handler_result, ComponentKind, Cover, DeliveryOutcome, EventPage,
    HandlerAnswer, ReadinessCondition,
};
use crate::Timestamp;
use crate::{
    Aggregate, EventHandlers, Letter, OnTasks, Payload as _, Registry, StoreError, Upcaster,
    WireTime,
};

/// How the projector takes an event of a stream: an error, or a panic.
type Takes = Arc<dyn Fn(&Cover, &EventPage) -> Result<(), CodedError> + Send + Sync>;

/// The projector of the accounts and the ledgers.
#[derive(Clone)]
struct Summary(Arc<Mutex<State>>);

struct State {
    takes: Takes,
    /// Every event it was handed, each attempt.
    handed: Vec<(Cover, u64)>,
    /// Awaited before it answers for an account's event.
    gate: Option<Arc<Barrier>>,
}

impl Summary {
    fn taking(
        takes: impl Fn(&Cover, &EventPage) -> Result<(), CodedError> + Send + Sync + 'static,
    ) -> Summary {
        Summary(Arc::new(Mutex::new(State {
            takes: Arc::new(takes),
            handed: Vec::new(),
            gate: None,
        })))
    }

    /// One that fails for good on every account's first event, and handles any
    /// other.
    fn broken() -> Summary {
        Summary::taking(|stream, page| match first_of_account(stream, page) {
            true => Err(bug()),
            false => Ok(()),
        })
    }

    /// A corrected release of it: from now on it handles everything. What it
    /// was handed before is forgotten.
    fn repaired(&self) {
        let mut state = self.0.lock().unwrap();
        state.takes = Arc::new(|_, _| Ok(()));
        state.handed.clear();
    }

    /// What it was handed since last asked.
    fn handed(&self) -> Vec<(Cover, u64)> {
        std::mem::take(&mut self.0.lock().unwrap().handed)
    }

    /// From now on an account's event is answered once `waiting` wait there.
    fn gated(&self, waiting: usize) -> Arc<Barrier> {
        let gate = Arc::new(Barrier::new(waiting));
        self.0.lock().unwrap().gate = Some(Arc::clone(&gate));
        gate
    }
}

fn first_of_account(stream: &Cover, page: &EventPage) -> bool {
    stream.aggregate == "account" && page.plain_sequence() == 0
}

impl cpb::ProjectorService for Summary {
    fn project<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        let stream = request.cover.clone();
        let page = &request.event;
        let (takes, gate) = {
            let mut state = self.0.lock().unwrap();
            state.handed.push((stream.clone(), page.plain_sequence()));
            (Arc::clone(&state.takes), state.gate.clone())
        };
        Box::pin(async move {
            if let Some(gate) = gate.filter(|_| stream.aggregate == "account") {
                gate.wait().await;
            }
            takes(&stream, page).map(|()| cpb::ProjectResponse::default())
        })
    }
}

impl Named for Summary {
    fn name(&self) -> &str {
        PROJECTOR
    }
}

const AUDIT: &str = "audit";

/// [`Summary`] as another projector.
struct Audit(Summary);

impl cpb::ProjectorService for Audit {
    fn project<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        within: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        self.0.project(request, within)
    }
}

impl Named for Audit {
    fn name(&self) -> &str {
        AUDIT
    }
}

/// What the host was told of: each suspension, by the handler it names, and
/// how many letters.
#[derive(Clone, Default)]
struct Alerts(Arc<Mutex<(Vec<String>, usize)>>);

impl Alerts {
    fn telling(&self) -> crate::Telling {
        let alerts = Arc::clone(&self.0);
        Arc::new(move |report: &Report<'_>| {
            let mut alerts = alerts.lock().unwrap();
            match report {
                Report::Suspended { subscription } => alerts.0.push(subscription.to_string()),
                Report::Failed(failed) => {
                    alerts.1 +=
                        usize::from(failed.outcome == Outcome::DeadLettered { behind: false });
                }
                Report::Disconnected { .. } => panic!("it has no connection"),
            }
        })
    }

    fn suspended(&self) -> Vec<String> {
        self.0.lock().unwrap().0.clone()
    }

    fn letters(&self) -> usize {
        self.0.lock().unwrap().1
    }
}

/// An application whose handlers run, and what they told of.
struct Shop {
    world: World,
    alerts: Alerts,
    handlers: EventHandlers,
}

impl Shop {
    /// `registry`'s handlers, each suspended at `limit` streams; the default,
    /// with none.
    async fn open(registry: Registry, limit: Option<u32>) -> Shop {
        let world = World::new(registry, |settings| match limit {
            Some(limit) => settings.suspend_after(NonZeroU32::new(limit).unwrap()),
            None => settings,
        });
        let alerts = Alerts::default();
        let handlers = started(&world, &alerts).await;
        Shop {
            world,
            alerts,
            handlers,
        }
    }

    /// `summary` alone, suspended at `limit` accounts.
    async fn of(summary: &Summary, limit: u32) -> Shop {
        Shop::open(with(registry(), summary), Some(limit)).await
    }

    /// Accounts 1 to `last` opened, one after the other, `summary` having
    /// stopped at each and been suspended by the last, then repaired.
    async fn suspended(summary: &Summary, last: u32) -> Shop {
        let shop = Shop::of(summary, last).await;
        shop.world.pay(1).await;
        shop.quiet().await;
        for n in 1..=last {
            assert!(!shop.is_suspended(PROJECTOR).await, "{n} of {last}");
            shop.world.open(n.into()).await;
            shop.quiet().await;
        }
        assert!(shop.is_suspended(PROJECTOR).await);
        summary.repaired();
        shop
    }

    async fn quiet(&self) {
        self.handlers.quiet().await;
    }

    /// The application started again on its store, nothing of it left.
    async fn restarted(self) -> Shop {
        self.handlers.shutdown(Duration::ZERO).await;
        let kernel = self.world.kernel.clone();
        let world = World {
            store: Arc::clone(&self.world.store),
            kernel: kernel.remember_in(Arc::default()),
            unwritable: Default::default(),
        };
        let alerts = Alerts::default();
        let handlers = started(&world, &alerts).await;
        Shop {
            world,
            alerts,
            handlers,
        }
    }

    /// Whether `handler` is suspended whole: on every aggregate, by the one
    /// suspension.
    async fn is_suspended(&self, handler: &str) -> bool {
        let store = &*self.world.store;
        let kept = store.suspensions(handler).await.unwrap();
        let kept: Vec<_> = kept.into_iter().map(|held| held.suspension).collect();
        assert!(kept.is_empty() || kept == [Suspension::of_handler(handler)]);
        !kept.is_empty()
    }

    /// An operator resumes `PROJECTOR`.
    async fn resume(&self) -> Result<(), StoreError> {
        let whole = Suspension::of_handler(PROJECTOR);
        let store = &*self.world.store;
        self.world.kernel.resume(store, &whole).await
    }

    fn letters(&self) -> Vec<Letter> {
        letters(&*self.world.store)
    }
}

/// `registry` and `summary`, the projector of its accounts and ledgers.
fn with(mut registry: Registry, summary: &Summary) -> Registry {
    let summary = summary.clone();
    (registry.handler_projector(&["account", "ledger"], summary)).unwrap();
    registry
}

async fn started(world: &World, alerts: &Alerts) -> EventHandlers {
    let on = OnTasks {
        spawn: &Tasks,
        retry: RETRY,
        conditions: &world.unwritable,
        told: alerts.telling(),
    };
    looked(
        EventHandlers::start(&world.kernel, &world.store, &on),
        &*world.store,
    )
    .await
}

impl World {
    /// Account `n` opened: its event 0.
    async fn open(&self, n: u128) {
        self.take::<Account>("account", n, 0, crate::pack(&cmd::Open {}))
            .await;
    }

    /// Account `n`'s event `sequence`, a deposit.
    async fn deposit(&self, n: u128, sequence: u64) {
        let deposit = cmd::Deposit { cents: 5 };
        self.take::<Account>("account", n, sequence, crate::pack(&deposit))
            .await;
    }

    /// Ledger `n` given a record.
    async fn pay(&self, n: u128) {
        let store = &*self.store;
        let sequence = crate::toys::head(store, &cover("ledger", n));
        let record = ledger::Record {
            source_sequence: 0,
            cents: 1,
        };
        self.take::<Ledger>("ledger", n, sequence, crate::pack(&record))
            .await;
    }

    async fn take<A: Aggregate>(
        &self,
        aggregate: &str,
        n: u128,
        sequence: u64,
        payload: angzarr_proto::Any,
    ) {
        let book = command(cover(aggregate, n), payload).id(u128::from(sequence) + 1);
        let when = at(1);
        let handled = self.kernel.handle::<A, _>(&*self.store, book, when);
        accepted(handled.await.expect("handled"));
        let head = crate::toys::head(&*self.store, &cover(aggregate, n));
        assert_eq!(head, sequence + 1, "{aggregate} {n}");
    }

    /// Account `n`, at `head`, deleted.
    #[cfg(feature = "delete")]
    async fn delete(&self, n: u128, head: u64) {
        crate::toys::deletes(&self.kernel, &*self.store, &cover("account", n), head).await;
    }
}

/// Events `sequences` of `account` `n`, as the projector is handed them.
fn of_account(n: u128, sequences: impl IntoIterator<Item = u64>) -> Vec<(Cover, u64)> {
    let account = cover("account", n);
    sequences
        .into_iter()
        .map(|at| (account.clone(), at))
        .collect()
}

// ------------------------------------------------------- too many streams

/// Why (C-1716, BUS-STUCK-006): a handler that stops at stream after stream is
/// broken, and every further event of it is a letter more for somebody to put
/// right. It is suspended at the number the application set, 128 where it set
/// none, by a crash as by a bug, on every aggregate it follows and after a
/// restart; one alert says so, and the other handlers of the same events go on.
#[tokio::test(start_paused = true)]
async fn a_handler_stopped_on_too_many_streams_is_suspended_whole_and_others_go_on() {
    let crashing = || {
        Summary::taking(|stream, page| {
            assert!(!first_of_account(stream, page), "it crashes");
            Ok(())
        })
    };
    for (summary, limit, last) in [
        (Summary::broken(), None, 128),
        (crashing(), None, 128),
        (Summary::broken(), Some(3), 3),
    ] {
        let books = Scripted::default();
        let mut registry = with(registry(), &summary);
        registry.component_policy(Books(books.clone())).unwrap();
        let shop = Shop::open(registry, limit).await;
        for n in 1..last {
            shop.world.open(n).await;
        }
        shop.quiet().await;
        assert!(!shop.is_suspended(PROJECTOR).await, "one before {last}");
        shop.world.open(last).await;
        shop.quiet().await;
        assert!(shop.is_suspended(PROJECTOR).await, "at {last}");
        assert_eq!(shop.alerts.suspended(), [PROJECTOR], "an alert of its own");
        assert_eq!(shop.alerts.letters() as u128, last, "beside each letter's");

        let before = books.handed().len();
        summary.handed();
        shop.world.open(900).await;
        shop.world.pay(1).await;
        shop.quiet().await;
        assert_eq!(summary.handed(), [], "neither aggregate's");
        assert_eq!(books.handed().len(), before + 1, "the policy goes on");
        assert!(!shop.is_suspended(POLICY).await);

        let shop = shop.restarted().await;
        assert!(shop.is_suspended(PROJECTOR).await, "after a restart");
        shop.world.pay(1).await;
        shop.quiet().await;
        assert_eq!(summary.handed(), [], "still");
        assert_eq!(shop.alerts.suspended(), [""; 0], "told once");
    }
}

/// Why (C-1723): a target that takes nothing a policy sends stops the policy on
/// stream after stream, as its own bug would.
#[tokio::test(start_paused = true)]
async fn a_target_that_fails_for_good_suspends_the_policy_that_sends_to_it() {
    let books = Scripted::default();
    let failing = failing_ledger(|| angzarr_router::error::HandlerError::from(bug()));
    let mut registry = failing;
    registry.component_policy(Books(books.clone())).unwrap();
    let shop = Shop::open(registry, Some(3)).await;
    for n in 1..=3 {
        assert!(!shop.is_suspended(POLICY).await, "{n} of 3");
        shop.world.open(n).await;
        shop.quiet().await;
    }
    assert!(shop.is_suspended(POLICY).await);
    assert_eq!(shop.alerts.suspended(), [POLICY]);
    let before = books.handed().len();
    shop.world.open(4).await;
    shop.quiet().await;
    assert_eq!(books.handed().len(), before, "handed nothing");
}

/// Why (C-1723): of the two messages one event led to, a wait mends only the
/// one whose target is away. The event stays failed by the other, so its stream
/// counts whichever was sent last; were both to pass, it would not.
#[tokio::test(start_paused = true)]
async fn one_target_that_fails_for_good_is_enough_beside_one_that_is_away() {
    /// The ledger answers a record of this many cents that it has a bug, and
    /// any other that it is away.
    const BUG: i64 = 7;
    for (cents, counts) in [([BUG, 1], true), ([1, BUG], true), ([1, 1], false)] {
        let mut registry = Registry::new();
        crate::toys::register::<Account>(&mut registry, Upcaster::new("account-up", "account"))
            .unwrap();
        let upcaster = Upcaster::new("ledger-up", "ledger");
        let answers = |table: AggregateDispatch<_>| {
            table.on_command(RECORD, |record, _, _| {
                match ledger::Record::from_any(record).expect("a record").cents {
                    BUG => Err(bug().into()),
                    _ => Err(away().into()),
                }
            })
        };
        (registry.register::<Ledger>(crate::toys::generated::<Ledger>(), upcaster, answers))
            .unwrap();
        let policy = PolicyDispatch::new(POLICY).sending([RECORD]).on_event(
            "account",
            "toy.account.v1.Opened",
            move |_, _| {
                let to = |(n, cents)| {
                    let record = ledger::Record {
                        source_sequence: 0,
                        cents,
                    };
                    policy::command(cover("ledger", n).root, crate::pack(&record))
                };
                Ok([(1, cents[0]), (2, cents[1])].map(to).into())
            },
        );
        registry.dispatch_policy(policy).unwrap();
        let shop = Shop::open(registry, Some(1)).await;
        shop.world.open(1).await;
        shop.quiet().await;
        let letters = shop.letters();
        assert_eq!(letters.len(), 1, "{cents:?}");
        assert_eq!(letters[0].failures, 2, "{cents:?}: each was sent");
        assert_eq!(shop.is_suspended(POLICY).await, counts, "{cents:?}");
    }
}

/// Why (C-1716): what outlives a restart is in the store's file, not in the
/// process: the handlers of a runtime on a database opened again are as
/// suspended as those that stopped.
#[tokio::test]
async fn a_handler_suspended_over_a_file_is_so_once_the_file_is_opened_again() {
    let path = test_dir::TestFile::new(
        concat!(env!("CARGO_PKG_NAME"), "-suspended-on-sqlite"),
        "state.db",
    );
    let summary = Summary::broken();
    let world = World::new(with(registry(), &summary), |settings| {
        settings.suspend_after(NonZeroU32::new(3).unwrap())
    });
    let accounts = [1..=3, 4..=4];
    for (opened, accounts) in accounts.into_iter().enumerate() {
        let open = angzarr_store_sqlite::connect::to_write(&path, &Default::default()).await;
        let store = Arc::new(SqliteStore::over(open.expect("open")));
        let kernel = world.kernel.clone().remember_in(Arc::default());
        let alerts = Alerts::default();
        let on = OnTasks {
            spawn: &Tasks,
            retry: RETRY,
            conditions: &world.unwritable,
            told: alerts.telling(),
        };
        let handlers = EventHandlers::start(&kernel, &store, &on);
        // The second start finds what the first left: [`looked`] would not wait for its look.
        handlers.quiet().await;
        for n in accounts {
            let book = command(cover("account", n), crate::pack(&cmd::Open {})).id(1);
            let handled = kernel.handle::<Account, _>(&*store, book, at(1)).await;
            accepted(handled.expect("handled"));
            handlers.quiet().await;
        }
        let kept = store.suspensions(PROJECTOR).await.unwrap();
        let kept: Vec<_> = kept.into_iter().map(|held| held.suspension).collect();
        assert_eq!(kept, [Suspension::of_handler(PROJECTOR)]);
        let (handed, told) = match opened {
            0 => ((1..=3).flat_map(|n| of_account(n, [0])).collect(), 1),
            _ => (Vec::new(), 0),
        };
        assert_eq!(summary.handed(), handed);
        assert_eq!(alerts.suspended().len(), told);
        handlers.shutdown(Duration::ZERO).await;
        store.close().await.unwrap();
    }
}

/// Two accounts at which a projector suspended at three stopped for good.
async fn one_before_the_limit(summary: &Summary) -> Shop {
    let shop = Shop::of(summary, 3).await;
    for n in [1, 2] {
        shop.world.open(n).await;
    }
    shop.quiet().await;
    assert_eq!(shop.letters().len(), 2);
    shop
}

/// `shop`'s projector is not suspended, and handles further streams.
async fn goes_on(shop: &Shop, summary: &Summary) {
    assert!(!shop.is_suspended(PROJECTOR).await);
    assert_eq!(shop.alerts.suspended(), [""; 0]);
    summary.repaired();
    shop.world.open(50).await;
    shop.quiet().await;
    assert_eq!(summary.handed(), of_account(50, [0]), "a further one");
}

/// Why (C-1717, ruling 315): a handler that cannot be reached for a while is
/// not broken. Counted, a short outage would suspend every handler, and each
/// would wait for an operator when the outage is over.
#[tokio::test(start_paused = true)]
async fn a_failure_that_may_pass_does_not_count() {
    let summary = Summary::taking(|stream, page| match first_of_account(stream, page) {
        true if stream.root == cover("account", 3).root => Err(away()),
        true => Err(bug()),
        false => Ok(()),
    });
    let shop = one_before_the_limit(&summary).await;
    shop.world.open(3).await;
    shop.quiet().await;
    assert_eq!(shop.letters().len(), 3, "its letter is kept");
    goes_on(&shop, &summary).await;
}

/// Why (C-1717, BUS-STUCK-006): an outage that a stopped stream's next try
/// meets mends nothing of what stopped it: a stream counts until its failed
/// event is handled. Taken out by the outage, the streams it touches would keep
/// a broken handler going.
#[tokio::test(start_paused = true)]
async fn a_stopped_stream_counts_on_though_its_next_try_meets_an_outage() {
    let summary = Summary::broken();
    let shop = one_before_the_limit(&summary).await;
    let takes = Summary::taking(|_, _| Err(away()))
        .0
        .lock()
        .unwrap()
        .takes
        .clone();
    let broken = std::mem::replace(&mut summary.0.lock().unwrap().takes, takes);
    shop.world.deposit(1, 1).await;
    shop.quiet().await;
    let letters = shop.letters();
    let first = letters.iter().find(|one| one.stream == cover("account", 1));
    assert_eq!(first.unwrap().failures, 2, "tried again, and away");
    assert!(!shop.is_suspended(PROJECTOR).await, "2 of 3");
    summary.0.lock().unwrap().takes = broken;
    shop.world.open(3).await;
    shop.quiet().await;
    assert!(shop.is_suspended(PROJECTOR).await, "3 of 3");
    assert_eq!(shop.alerts.suspended(), [PROJECTOR]);
}

/// Why (C-1717, ruling 431b): a deleted stream stops nothing any more.
#[cfg(feature = "delete")]
#[tokio::test(start_paused = true)]
async fn a_deleted_stream_does_not_count() {
    let summary = Summary::broken();
    let shop = one_before_the_limit(&summary).await;
    shop.world.delete(1, 1).await;
    shop.quiet().await;
    shop.world.open(3).await;
    shop.quiet().await;
    assert_eq!(shop.letters().len(), 2, "of 2 and of 3");
    goes_on(&shop, &summary).await;
}

/// Why (C-1717, ruling 431b): a handler that cannot forget a stream may well
/// handle every event; its letter says what it did not delete.
#[cfg(feature = "delete")]
#[tokio::test(start_paused = true)]
async fn a_failure_on_a_streams_delete_does_not_count() {
    let summary = Summary::taking(|stream, page| {
        let handled = stream.root == cover("account", 3).root && !tombstone::is(page);
        match stream.aggregate == "account" && !handled {
            true => Err(bug()),
            false => Ok(()),
        }
    });
    let shop = one_before_the_limit(&summary).await;
    shop.world.open(3).await;
    shop.quiet().await;
    assert_eq!(shop.letters().len(), 2, "account 3 is handled");
    shop.world.delete(3, 1).await;
    shop.quiet().await;
    let letters = shop.letters();
    assert_eq!(letters.len(), 3);
    assert!(tombstone::is(&letters[2].event), "failed on the delete");
    goes_on(&shop, &summary).await;
}

// ------------------------------------------------------- while suspended

/// Why (C-1458, BUS-CALL-002): a caller that names a suspended projector would
/// wait for a person. It hears so at once, never at its deadline, as that
/// projector's own failure: its command stands, and what the other it names
/// made of the events is not kept from it.
#[tokio::test(start_paused = true)]
async fn a_caller_is_told_at_once_of_a_suspended_projector_beside_the_others_results() {
    let (summary, audit) = (Summary::broken(), Summary::taking(|_, _| Ok(())));
    let mut registry = registry();
    (registry.handler_projector(&["account"], Audit(audit.clone()))).unwrap();
    let shop = Shop::open(with(registry, &summary), Some(1)).await;
    shop.world.open(1).await;
    shop.quiet().await;
    assert!(shop.is_suspended(PROJECTOR).await);
    summary.repaired();
    let began = tokio::time::Instant::now();
    let names = [PROJECTOR, AUDIT].map(str::to_string);
    let book = command(cover("account", 9), crate::pack(&cmd::Open {})).id(1);
    let (store, when) = (&*shop.world.store, at(1));
    let answered = (shop.world.kernel).handle_sync(store, book, &names, when);
    let answered = answered.await.expect("handled").accepted();
    let answered = answered.expect("accepted");
    assert_eq!(tokio::time::Instant::now(), began, "at once");
    assert_eq!(answered.handled.delivery(), DeliveryOutcome::Applied);
    assert_eq!(pages(store, &cover("account", 9)).len(), 1, "recorded");
    let [ours, others] = &answered.results[..] else {
        panic!("one of each: {:?}", answered.results);
    };
    assert_eq!((&*ours.handler, &*others.handler), (PROJECTOR, AUDIT));
    let Some(handler_result::Outcome::Failed(why)) = &ours.outcome else {
        panic!("its own failure: {ours:?}");
    };
    assert_eq!(why.code, "ANGZARR_REASON_SYNC_HANDLER_FAILED");
    let named = (why.typed_args.iter()).find(|arg| arg.name == "handler");
    let value = named.and_then(|arg| arg.value.clone());
    let text = diagnostic_arg::Value::Text(PROJECTOR.to_string());
    assert_eq!(value, Some(text));
    let done = handler_result::Outcome::Answered(HandlerAnswer::default());
    assert_eq!(others.outcome, Some(done));
    assert_eq!(summary.handed(), [], "handed none of them");
    assert_eq!(
        audit.handed().last(),
        of_account(9, [0]).last(),
        "the other"
    );
}

/// Why (C-1178, C-1716): an operator's suspension of one stream holds beside
/// angzarr's of the whole handler, and outlives its resume: that stream goes on
/// once its own is lifted, in order, and no other waits for it.
#[tokio::test(start_paused = true)]
async fn a_streams_own_suspension_holds_it_after_the_whole_handlers_resume() {
    let summary = Summary::broken();
    let shop = Shop::suspended(&summary, 2).await;
    let stream = cover("account", 1);
    let own = Suspension::of_stream(sref(&stream), PROJECTOR);
    let suspended = angzarr_ports::Suspended {
        suspension: own.clone(),
        since: crate::toys::instant(1),
    };
    let (kernel, store) = (&shop.world.kernel, &*shop.world.store);
    store.suspend(&suspended).await.unwrap();
    assert_eq!(shop.resume().await, Ok(()));
    for n in [1, 2] {
        shop.world.deposit(n, 1).await;
    }
    shop.quiet().await;
    assert_eq!(summary.handed(), of_account(2, [0, 1]), "the other alone");
    assert_eq!(kernel.resume(store, &own).await, Ok(()));
    shop.world.deposit(1, 2).await;
    shop.quiet().await;
    assert_eq!(summary.handed(), of_account(1, [0, 1, 2]));
}

/// What a request to resume `component` names, on `stream` or on all of
/// `aggregate`; with neither, the whole handler.
fn resumes(component: &str, aggregate: &str, stream: Option<Cover>) -> ResumeSuspensionRequest {
    ResumeSuspensionRequest {
        component: component.to_string(),
        aggregate: aggregate.to_string(),
        stream,
    }
}

/// Why (C-1903): an operator is told what became of his act, and each act,
/// done or not, is one line of the log, or nobody can say later who let a
/// broken handler go on. A request that names what cannot be suspended is
/// refused by the field or the reason to mend, and lifts nothing.
#[tokio::test(start_paused = true)]
async fn a_resume_asked_for_is_answered_and_leaves_one_line() {
    let shop = Shop::suspended(&Summary::broken(), 1).await;
    let (kernel, store) = (&shop.world.kernel, &*shop.world.store);
    let rootless = Cover {
        root: None,
        ..cover("account", 1)
    };
    let cases = [
        (
            resumes("", "", None),
            "ANGZARR_REASON_SUSPENSION_REQUEST_INVALID",
        ),
        (
            resumes(PROJECTOR, "", Some(rootless)),
            "ANGZARR_REASON_SUSPENSION_REQUEST_INVALID",
        ),
        (
            resumes("nobody", "", None),
            "ANGZARR_REASON_COMPONENT_NOT_FOUND",
        ),
        (
            resumes(PROJECTOR, "shipping", None),
            "ANGZARR_REASON_SUSPENSION_SCOPE_UNREAD",
        ),
        (
            resumes(PROJECTOR, "account", None),
            "ANGZARR_REASON_SUSPENSION_NOT_FOUND",
        ),
        (
            resumes(PROJECTOR, "", Some(cover("account", 1))),
            "ANGZARR_REASON_SUSPENSION_NOT_FOUND",
        ),
    ];
    for (request, reason) in cases {
        let logged = Logged::new();
        let answered = logged.during(kernel.resume_suspension(store, &request));
        let refused = answered.await.expect_err(reason);
        assert_eq!(refused.key, reason, "{request:?}");
        assert_eq!(acts(&logged), [("resume".to_string(), reason.to_string())]);
        assert!(shop.is_suspended(PROJECTOR).await, "{request:?}");
    }
    let whole = resumes(PROJECTOR, "", None);
    for outcome in ["resumed: 1", "ANGZARR_REASON_SUSPENSION_NOT_FOUND"] {
        let logged = Logged::new();
        let answered = logged.during(kernel.resume_suspension(store, &whole)).await;
        assert_eq!(answered.is_ok(), outcome == "resumed: 1");
        assert_eq!(acts(&logged), [("resume".to_string(), outcome.to_string())]);
        assert!(!shop.is_suspended(PROJECTOR).await);
    }
}

/// Why (C-2290, C-1138, C-1501, C-1152, ruling 529): what stands still is seen by
/// asking, and since when, whoever suspended it and on what. A handler that only
/// left a dead letter is not suspended, an aggregate never is, and a name that
/// nothing runs as must not look healthy. Asking is not an act: it is not logged
/// as one, and lifts nothing, however often it is done.
#[tokio::test(start_paused = true)]
async fn how_a_component_stands_is_answered_and_changes_nothing() {
    let shop = Shop::suspended(&Summary::broken(), 1).await;
    let (kernel, store) = (&shop.world.kernel, &*shop.world.store);
    let whole = store.suspensions(PROJECTOR).await.unwrap()[0].clone();
    let one = cover("ledger", 7);
    for suspension in [
        Suspension::of_stream(crate::StreamRef::try_from(&one).unwrap(), PROJECTOR),
        Suspension::of_aggregate("account", PROJECTOR),
        Suspension::of_aggregate("account", POLICY),
    ] {
        let since = Timestamp::constant(9, 0);
        let held = Suspended { suspension, since };
        store.suspend(&held).await.unwrap();
    }
    let told = |aggregate: &str, stream: Option<&Cover>, since: Timestamp| crate::v1::Suspension {
        component: PROJECTOR.to_string(),
        aggregate: aggregate.to_string(),
        stream: stream.cloned(),
        since: Some(WireTime::of(since)),
    };
    let nine = Timestamp::constant(9, 0);
    let logged = Logged::new();
    let handed = shop.alerts.letters();
    for _ in 0..3 {
        let asked = kernel.component_readiness(store, PROJECTOR);
        let stands = logged.during(asked).await.unwrap();
        assert_eq!(stands.component, PROJECTOR);
        assert_eq!(stands.component_kind(), ComponentKind::Projector);
        let conditions: Vec<_> = stands.conditions().collect();
        assert_eq!(conditions, [ReadinessCondition::Suspended], "once");
        let each = [
            told("", None, whole.since),
            told("account", None, nine),
            told("ledger", Some(&one), nine),
        ];
        assert_eq!(stands.suspensions, each, "each, and nobody else's");
    }
    assert_eq!(acts(&logged), []);
    assert_eq!(shop.alerts.letters(), handed);
    assert_eq!(store.suspensions(PROJECTOR).await.unwrap().len(), 3);

    let account = kernel.component_readiness(store, "account").await.unwrap();
    let stands = (
        account.component_kind(),
        account.conditions,
        account.suspensions,
    );
    assert_eq!(stands, (ComponentKind::Aggregate, vec![], vec![]));
    for unknown in ["nobody", ""] {
        let refused = kernel.component_readiness(store, unknown).await;
        let refused = refused.expect_err("it runs nowhere");
        assert_eq!(refused.key, "ANGZARR_REASON_COMPONENT_NOT_FOUND");
        assert_eq!(refused.args["component"], unknown);
    }
}

/// Each operator's act that was logged, and its outcome.
fn acts(logged: &Logged) -> Vec<(String, String)> {
    let lines = logged.of(crate::log::ACTS).into_iter().map(|line| {
        let field = |name| line.field(name).unwrap_or_default().to_string();
        (field(crate::log::ACT), field(crate::log::OUTCOME))
    });
    lines.collect()
}

/// Why (C-1905): that a corrected release runs, that events come, that a
/// stream that stopped the handler is gone, and that the application starts
/// again, are all things that happen to a handler nobody has looked at.
#[tokio::test(start_paused = true)]
async fn nothing_but_a_resume_lets_a_suspended_handler_go_on() {
    let summary = Summary::broken();
    let shop = Shop::suspended(&summary, 3).await;
    shop.world.deposit(1, 1).await;
    shop.world.open(4).await;
    shop.quiet().await;
    assert_eq!(summary.handed(), [], "an event of each");
    #[cfg(feature = "delete")]
    {
        shop.world.delete(2, 1).await;
        shop.quiet().await;
        assert_eq!(shop.letters().len(), 2, "fewer than three stopped it");
        assert!(shop.is_suspended(PROJECTOR).await, "a stream deleted");
        assert_eq!(summary.handed(), []);
    }
    let shop = shop.restarted().await;
    shop.world.deposit(1, 2).await;
    shop.quiet().await;
    assert!(shop.is_suspended(PROJECTOR).await, "started again");
    assert_eq!(summary.handed(), []);
}

/// Why: the streams of a handler are worked on side by side, so one is still at
/// its business code when another has the handler suspended. It finishes: a bug
/// there is a letter more, and no second alert for the one suspension.
#[tokio::test(start_paused = true)]
async fn an_event_in_flight_as_the_handler_is_suspended_is_finished_with_no_second_alert() {
    let summary = Summary::broken();
    let shop = Shop::of(&summary, 2).await;
    let gate = summary.gated(4);
    for n in 1..=3 {
        shop.world.open(n).await;
    }
    // The clock moves once every task waits: all three are being worked on.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(summary.handed().len(), 3);
    gate.wait().await;
    shop.quiet().await;
    assert_eq!(shop.letters().len(), 3, "each has its letter");
    assert_eq!(shop.alerts.suspended(), [PROJECTOR]);
}

/// Why: a release rolls over two copies of a handler, and both are handed the
/// event of the last stream before the limit. Both fail it, neither having seen
/// the other's letter: there is one letter, one suspension and one alert.
#[tokio::test(start_paused = true)]
async fn two_copies_at_the_last_stream_suspend_the_handler_once() {
    let summary = Summary::broken();
    let shop = one_before_the_limit(&summary).await;
    let copy = started(&shop.world, &shop.alerts).await;
    let gate = summary.gated(3);
    summary.handed();
    // The copy that saved it is woken; the other finds it, as at its start.
    shop.world.open(3).await;
    shop.handlers.told(&cover("account", 3), 1);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        summary.handed(),
        of_account(3, [0, 0]),
        "each copy is at it"
    );
    gate.wait().await;
    shop.quiet().await;
    copy.quiet().await;
    assert!(shop.is_suspended(PROJECTOR).await);
    assert_eq!(shop.alerts.suspended(), [PROJECTOR], "of the two copies");
    let letters = shop.letters();
    assert_eq!(letters.len(), 3);
    assert_eq!(letters[2].failures, 2, "each copy's try");
}

// --------------------------------------------------------------- a resume

/// Why (C-1718, C-1906, MANAGE-RESUME-001): events that came while the handler
/// was suspended are not lost. After the one resume a stream goes on where it
/// stopped with its next event, in order and each event once; no other of the
/// streams that stopped it is touched.
#[tokio::test(start_paused = true)]
async fn after_a_resume_a_stream_goes_on_where_it_stopped_with_its_next_event() {
    let summary = Summary::broken();
    let shop = Shop::suspended(&summary, 3).await;
    shop.world.deposit(1, 1).await;
    shop.world.pay(1).await;
    shop.quiet().await;
    assert_eq!(summary.handed(), []);

    assert_eq!(shop.resume().await, Ok(()));
    shop.world.deposit(1, 2).await;
    shop.quiet().await;
    assert_eq!(summary.handed(), of_account(1, [0, 1, 2]));
    let left: Vec<_> = shop.letters().into_iter().map(|one| one.stream).collect();
    assert_eq!(left, [cover("account", 2), cover("account", 3)]);
    assert!(!shop.is_suspended(PROJECTOR).await);
}

/// Why (C-1718, ruling 429): the operator was wrong and the handler is still
/// broken. Its first failure after the resume alerts and counts on the letter
/// it has; suspending it at once, for streams that stopped it before, would let
/// no handler ever be tried on one stream.
#[tokio::test(start_paused = true)]
async fn a_handler_still_broken_after_its_resume_is_suspended_by_new_stops_alone() {
    let summary = Summary::broken();
    let shop = Shop::suspended(&summary, 3).await;
    summary.0.lock().unwrap().takes = Summary::broken().0.lock().unwrap().takes.clone();
    assert_eq!(shop.resume().await, Ok(()));
    let alerted = shop.alerts.letters();
    shop.world.deposit(1, 1).await;
    shop.quiet().await;
    assert_eq!(summary.handed(), of_account(1, [0]), "that one alone");
    let counted: Vec<_> = shop.letters().iter().map(|one| one.failures).collect();
    assert_eq!(counted, [2, 1, 1]);
    assert_eq!(shop.alerts.letters(), alerted + 1, "an alert");
    assert!(!shop.is_suspended(PROJECTOR).await, "1 of 3 since");

    for n in [4, 5] {
        shop.world.open(n).await;
        shop.quiet().await;
    }
    assert!(shop.is_suspended(PROJECTOR).await, "3 of 3 since");
    assert_eq!(shop.alerts.suspended(), [PROJECTOR, PROJECTOR]);
}

/// Why (C-1906): an operator wants one stream's read model now, on a stream
/// that may never have another event.
#[tokio::test(start_paused = true)]
async fn after_a_resume_a_catch_up_hands_the_stream_it_names_alone() {
    let summary = Summary::broken();
    let shop = Shop::suspended(&summary, 2).await;
    shop.world.pay(1).await;
    let (store, ledger) = (&*shop.world.store, cover("ledger", 1));
    let catch_up = async || {
        let scope = Scope::Stream(ledger.clone());
        let caught = (shop.world.kernel).catch_up(store, PROJECTOR, scope);
        let caught = to_end(caught).await.expect("answered");
        caught
            .iter()
            .map(StreamCatchUp::outcome)
            .collect::<Vec<_>>()
    };
    assert_eq!(catch_up().await, [CatchUpOutcome::Suspended]);
    assert_eq!(summary.handed(), [], "a catch-up lifts no suspension");
    assert_eq!(shop.resume().await, Ok(()));
    assert_eq!(catch_up().await, [CatchUpOutcome::CaughtUp]);
    shop.quiet().await;
    assert_eq!(summary.handed(), [(ledger.clone(), 1)]);
}

/// Why (C-2287, ruling 420): a resume that read every stream again would hand a
/// repaired handler thousands at once, or an unrepaired one every failure again.
/// It is told of nothing: neither a stream with a letter nor one whose event
/// came while it was suspended.
#[tokio::test(start_paused = true)]
async fn a_resume_leaves_every_quiet_stream_alone() {
    let summary = Summary::broken();
    let shop = Shop::suspended(&summary, 1).await;
    shop.world.open(2).await;
    shop.quiet().await;
    let letters = shop.letters();
    assert_eq!(shop.resume().await, Ok(()));
    tokio::time::sleep(Duration::from_secs(3600)).await;
    shop.quiet().await;
    assert!(!shop.is_suspended(PROJECTOR).await);
    assert_eq!(summary.handed(), []);
    let mut kept = shop.letters();
    kept[0].counts = letters[0].counts;
    assert_eq!(kept, letters, "as it was, but that it counts no more");
}

/// Why: a stream may be at its business code as the operator resumes. Its
/// failure, written after, is the first of the new count: not lost, and not
/// enough to suspend the handler again.
#[tokio::test(start_paused = true)]
async fn a_failure_in_flight_over_a_resume_is_the_first_of_the_new_count() {
    let summary = Summary::broken();
    let shop = one_before_the_limit(&summary).await;
    let gate = summary.gated(2);
    shop.world.open(3).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let whole = Suspension::of_handler(PROJECTOR);
    let suspended = angzarr_ports::Suspended {
        suspension: whole,
        since: crate::toys::instant(1),
    };
    shop.world.store.suspend(&suspended).await.unwrap();
    assert_eq!(shop.resume().await, Ok(()), "while account 3 is worked on");
    gate.wait().await;
    shop.quiet().await;
    let counting: Vec<_> = shop.letters().iter().map(|one| one.counts).collect();
    assert_eq!(counting, [false, false, true]);
    assert!(!shop.is_suspended(PROJECTOR).await);
}

/// Why: an operator that resumes what is not suspended, or resumes twice, has
/// the wrong handler in mind. It is told so, and nothing changes.
#[tokio::test(start_paused = true)]
async fn a_resume_of_a_handler_that_is_not_suspended_is_refused_naming_it() {
    let summary = Summary::broken();
    let shop = Shop::suspended(&summary, 1).await;
    assert_eq!(shop.resume().await, Ok(()));
    let again = shop.resume().await;
    let whole = Suspension::of_handler(PROJECTOR);
    assert_eq!(again, Err(whole.not_found()));
}
