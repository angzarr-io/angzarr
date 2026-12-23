//! The buy-in, a generated process manager, on the kernel: its handler's
//! `Bug`, marked retryable, reacted to again to the kernel's cap, driven
//! with a served bus's semantics and served; a plain one dead-lettered at
//! once, as its bug setting says.

use angzarr_embedded::Settings;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::Driven;
use angzarr_embedded::angzarr_bus::{self, Bus as _};
use angzarr_embedded::testing::block_on_ready;
use angzarr_embedded::v1::AngzarrDeadLetter;
use angzarr_embedded::{
    Answer, Bus, DeadLetterStore as _, Failure, Host, Kernel, MemoryDeadLetters, Registry,
    StreamRef,
};

use super::*;
use crate::adapters;
use crate::fixtures::*;

/// The buy-in, its handler of a seat request finding the wallet down for
/// its next `down` reactions (a retryable bug, UNAVAILABLE), or `broken`
/// (a plain bug); else the first implementation's. Every reaction to a
/// seat request counted in `tries`. Built fresh per instance, the switch
/// shared.
#[derive(Clone, Debug, Default)]
struct Flaky {
    inner: DefaultBuyIn,
    switch: Switch,
}

/// What every instance of a [`Flaky`] shares.
#[derive(Clone, Debug, Default)]
struct Switch {
    down: Arc<AtomicU32>,
    broken: bool,
    tries: Arc<AtomicU32>,
}

impl Switch {
    /// Down for the first `n` reactions.
    fn down_for(n: u32) -> Switch {
        let switch = Switch::default();
        switch.down.store(n, Ordering::SeqCst);
        switch
    }

    /// A plain bug on every reaction.
    fn broken() -> Switch {
        Switch {
            broken: true,
            ..Switch::default()
        }
    }

    fn tries(&self) -> u32 {
        self.tries.load(Ordering::SeqCst)
    }

    /// Whether this reaction finds the wallet down, counting it off.
    fn is_down(&self) -> bool {
        let less = |left: u32| left.checked_sub(1);
        self.down
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, less)
            .is_ok()
    }

    /// Fresh instances sharing this switch.
    fn factory(&self) -> impl Fn() -> Flaky + Send + Sync + 'static {
        let switch = self.clone();
        move || Flaky {
            inner: DefaultBuyIn::default(),
            switch: switch.clone(),
        }
    }
}

impl BuyIn for Flaky {
    fn held(
        &self,
        event: &Held,
        ctx: &PolicyContext,
    ) -> Result<Managed<BuyInEvent, BuyInSends>, Bug> {
        BuyIn::held(&self.inner, event, ctx)
    }

    fn seat_requested(
        &self,
        event: &SeatRequested,
        ctx: &PolicyContext,
    ) -> Result<Managed<BuyInEvent, BuyInSends>, Bug> {
        self.switch.tries.fetch_add(1, Ordering::SeqCst);
        if self.switch.broken {
            return Err(Bug::new("buyin-seat-broken").arg("cents", event.cents));
        }
        if self.switch.is_down() {
            return Err(Bug::new("buyin-wallet-unreachable")
                .arg("cents", event.cents)
                .retryable(RetryableStatus::Unavailable));
        }
        self.inner.seat_requested(event, ctx)
    }

    fn refused(
        &self,
        command: BuyInCommand,
        refusal: BuyInRefusal,
        ctx: &Refused,
    ) -> Result<Managed<BuyInEvent, BuyInSends>, Bug> {
        self.inner.refused(command, refusal, ctx)
    }

    fn apply_buy_in_started(state: &mut Self, event: &BuyInStarted, page: &PageContext<'_>) {
        DefaultBuyIn::apply_buy_in_started(&mut state.inner, event, page);
    }

    fn apply_buy_in_held(state: &mut Self, event: &BuyInHeld, page: &PageContext<'_>) {
        DefaultBuyIn::apply_buy_in_held(&mut state.inner, event, page);
    }

    fn apply_buy_in_failed(state: &mut Self, event: &BuyInFailed, page: &PageContext<'_>) {
        DefaultBuyIn::apply_buy_in_failed(&mut state.inner, event, page);
    }
}

/// The wallet that funds the seat, and the table it is asked at.
fn wallet() -> Uuid {
    root(1)
}

fn table() -> Uuid {
    root(2)
}

/// The wallet and the table, and the buy-in on `switch` inline when given.
fn registry(switch: Option<&Switch>) -> Registry {
    let mut registry = Registry::new();
    crate::register_wallet(&mut registry, crate::default_wallet::DefaultWallet::default).unwrap();
    crate::register_table(&mut registry, crate::default_table::DefaultTable::default).unwrap();
    if let Some(switch) = switch {
        crate::register_buy_in(&mut registry, switch.factory()).unwrap();
    }
    registry
}

/// The wallet funded with 100 by command 1, through `registry`, retrying
/// nothing.
fn funded(store: &Mem, registry: &Arc<Registry>) {
    let deposit = book::<adapters::Wallet, _>(1, wallet(), Deposit { cents: 100 });
    let kernel = Kernel::new(Settings::new(registry.clone()).on_retryable(
        angzarr_embedded::OnRetryable {
            max_retries: 0,
            ..angzarr_embedded::OnRetryable::default()
        },
    ));
    let handled = block_on_ready(kernel.handle::<adapters::Wallet, _>(store, deposit, &sampled(1)));
    assert!(matches!(handled, Ok(Answer::Accepted(_))), "{handled:?}");
}

/// A seat of 30 asked at the table, command 2, naming the wallet.
fn join() -> angzarr_embedded::v1::CommandBook {
    let join = JoinTable {
        wallet: wallet().value.to_vec(),
        cents: 30,
    };
    book::<adapters::Table, _>(2, table(), join)
}

/// Whether the wallet holds the seat's stake: the buy-in sent its Hold.
fn held(store: &Mem) -> bool {
    let pages = pages(store, &cover_of("wallet", wallet()));
    let mut events = pages
        .iter()
        .filter_map(angzarr_embedded::angzarr_router::page_event);
    events.any(|event| *event == angzarr_embedded::markup::pack_message(&Held { cents: 30 }))
}

/// What [`joined_retrying`] came to: what the call answered, the bus's
/// reports, its dead letters, the waits and the store.
struct Joined {
    answered: Result<Answer, Failure<Infallible>>,
    failed: Vec<angzarr_bus::Failed>,
    letters: Vec<AngzarrDeadLetter>,
    waited: Vec<Duration>,
    store: Mem,
}

/// The wallet funded, then a seat asked at the table through a kernel
/// retrying as [`two_retries`], the buy-in on `switch` registered, its bus
/// driven with a served bus's semantics.
fn joined_retrying(switch: &Switch) -> Joined {
    let registry = Arc::new(registry(Some(switch)));
    let store = Mem::new();
    funded(&store, &registry);
    let (log, waits, reports) = (
        Arc::new(MemoryDeadLetters::new()),
        Arc::new(Waits::default()),
        Reports::new(),
    );
    let kernel = Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(two_retries())
            // SKIP, so a dead-lettered trigger is passed, never held for
            // its letter's operator (PARK, the default).
            .on_handler_failure(angzarr_embedded::OnHandlerFailure::Skip)
            .time_with(waits.clone()),
    ))
    .told(reports.told());
    let answered = block_on(kernel.handle::<adapters::Table, _>(&store, join(), &sampled(2)));
    Joined {
        answered,
        failed: reports.failed(),
        letters: log.letters(),
        waited: waits.waited(),
        store,
    }
}

/// Why: a process manager whose dependency is down for now marks its bug
/// retryable (`Bug::retryable`, UNAVAILABLE), and the kernel reacts to the
/// trigger again after each backoff rather than dead-lettering a reaction
/// a retry would have made: two failed reactions, then the Hold lands, no
/// letter.
#[test]
fn a_retryable_bug_is_retried_until_the_process_manager_recovers() {
    let switch = Switch::down_for(2);
    let Joined {
        answered,
        letters,
        waited,
        store,
        ..
    } = joined_retrying(&switch);
    assert!(matches!(answered, Ok(Answer::Accepted(_))), "{answered:?}");
    assert_eq!(switch.tries(), 3, "a reaction and two retries");
    assert_eq!(
        waited,
        [Duration::from_millis(10), Duration::from_millis(20)]
    );
    assert!(held(&store), "the hold landed");
    assert!(letters.is_empty(), "{letters:?}");
}

/// Why: a retryable bug is retried to the cap, never forever: then the
/// step fails, reported by the bus (never the caller's, decision 14.171),
/// its trigger dead-lettered with the retries it had, and nothing is sent.
#[test]
fn a_retryable_bug_fails_the_step_at_the_cap() {
    let switch = Switch::down_for(u32::MAX);
    let Joined {
        answered,
        failed,
        letters,
        waited,
        store,
    } = joined_retrying(&switch);
    assert!(matches!(answered, Ok(Answer::Accepted(_))), "{answered:?}");
    assert_eq!(failed.len(), 1, "given up once: {failed:?}");
    assert_eq!(switch.tries(), 3, "a reaction and two retries");
    assert_eq!(waited.len(), 2, "{waited:?}");
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].retry_count, 2);
    assert!(!held(&store), "nothing sent");
}

/// Why: a plain `Bug` keeps its meaning, a defect, under its bug setting:
/// with retrying on it is still reacted once, never waited on, and its
/// trigger dead-lettered.
#[test]
fn a_plain_bug_is_dead_lettered_at_once_with_retrying_on() {
    let switch = Switch::broken();
    let Joined {
        answered,
        failed,
        letters,
        waited,
        store,
    } = joined_retrying(&switch);
    assert!(matches!(answered, Ok(Answer::Accepted(_))), "{answered:?}");
    assert_eq!(failed.len(), 1, "reported once: {failed:?}");
    assert_eq!(switch.tries(), 1, "reacted once");
    assert!(waited.is_empty(), "{waited:?}");
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].retry_count, 0);
    assert!(!held(&store));
}

/// The wallet funded and a seat asked at the table with no buy-in, then
/// the buy-in on `switch` served on a bus over `store`, retrying as
/// [`two_retries`], until it is at the table's and the wallet's heads:
/// what the bus reported and its backoffs.
fn served_retrying(
    switch: &Switch,
    store: &Mem,
) -> (angzarr_embedded::testing::Tally, Vec<Duration>) {
    let served = Arc::new(registry(Some(switch)));
    let registry = Arc::new(registry(None));
    funded(store, &registry);
    let kernel = Kernel::new(Settings::new(registry.clone()).on_retryable(
        angzarr_embedded::OnRetryable {
            max_retries: 0,
            ..angzarr_embedded::OnRetryable::default()
        },
    ));
    let asked = block_on_ready(kernel.handle::<adapters::Table, _>(store, join(), &sampled(2)));
    assert!(matches!(asked, Ok(Answer::Accepted(_))), "{asked:?}");
    let waits = Arc::new(Waits::default());
    // SKIP, so a dead-lettered trigger is passed and the drain reaches the
    // head; under PARK (the default) the parked stream waits for its
    // letter's operator.
    let kernel = Kernel::new(
        Settings::new(served.clone())
            .on_retryable(two_retries())
            .on_handler_failure(angzarr_embedded::OnHandlerFailure::Skip)
            .time_with(waits.clone()),
    );
    let every = Duration::from_secs(3600);
    let host = Host::new(
        store,
        &kernel,
        &waits,
        every,
        angzarr_bus::Following::FullScan,
    );
    let mut bus = Bus::new(host);
    bus.registered().unwrap();
    let scope = angzarr_bus::Scope::of("table", &["wallet"]);
    let served = block_on(async {
        let subscriptions = [("pmg-buyin", &scope)];
        let standing = bus.standing();
        let (stop, watching) =
            angzarr_embedded::testing::drain_to_heads(store, &standing, &subscriptions)
                .await
                .unwrap();
        let served = angzarr_embedded::testing::Tally::new();
        bus.serve(stop, served.and(watching)).await.unwrap();
        served
    });
    // The backoffs alone: the transport's polls wait `every`.
    let waited = waits.waited().into_iter().filter(|w| *w < every);
    (served, waited.collect())
}

/// The table's dead letters, as the store keeps them.
fn kept_letters(store: &Mem) -> Vec<AngzarrDeadLetter> {
    let cover = cover_of("table", table());
    let stream = StreamRef::try_from(&cover).unwrap();
    block_on_ready(store.dead_letters(stream))
        .unwrap()
        .into_iter()
        .map(|kept| kept.letter)
        .collect()
}

/// Why: a served process manager's retryable bug holds its trigger and
/// the bus reacts again on the kernel's backoff; at the cap it is
/// dead-lettered, its letter kept at the trigger, and nothing is sent.
#[test]
fn a_retryable_bug_is_held_on_the_bus_then_dead_lettered_at_the_cap() {
    let switch = Switch::down_for(u32::MAX);
    let store = Mem::new();
    let (served, waited) = served_retrying(&switch, &store);
    assert_eq!(switch.tries(), 3, "a reaction and two retries");
    assert!(!served.failures().is_empty(), "{:?}", served.failures());
    assert!(!waited.is_empty(), "held on a backoff");
    assert_eq!(kept_letters(&store).len(), 1);
    assert!(!held(&store), "nothing sent");
}

/// Why: a served process manager that recovers before the cap sends what
/// it answers the held trigger with, nothing dead-lettered.
#[test]
fn a_retryable_bug_is_held_on_the_bus_until_the_process_manager_recovers() {
    let switch = Switch::down_for(1);
    let store = Mem::new();
    served_retrying(&switch, &store);
    assert_eq!(switch.tries(), 2, "a reaction and a retry");
    assert!(held(&store), "the hold landed");
    assert!(kept_letters(&store).is_empty());
}

/// Why: on the bus too, a plain `Bug` is dead-lettered at once, reacted
/// once, never held for a retry.
#[test]
fn a_plain_bug_is_dead_lettered_at_once_on_the_bus() {
    let switch = Switch::broken();
    let store = Mem::new();
    let (_, waited) = served_retrying(&switch, &store);
    assert_eq!(switch.tries(), 1, "reacted once");
    assert!(waited.is_empty(), "{waited:?}");
    assert_eq!(kept_letters(&store).len(), 1);
    assert!(!held(&store));
}

/// The failures each drive of a [`Driven`] reported, kept in the order
/// reported ([`Reports::told`] is its observer): a reaction's failure is
/// read here, never in a call's answer.
pub(crate) struct Reports {
    kept: Arc<Mutex<Vec<angzarr_bus::Failed>>>,
    told: Box<angzarr_embedded::Told>,
}

impl Reports {
    /// Nothing reported yet.
    pub(crate) fn new() -> Reports {
        let kept = Arc::<Mutex<Vec<angzarr_bus::Failed>>>::default();
        let keeping = Arc::clone(&kept);
        let told = move |report: &angzarr_bus::Report<'_>| {
            if let angzarr_bus::Report::Failed(failed) = report {
                keeping.lock().unwrap().push((*failed).clone());
            }
        };
        Reports {
            kept,
            told: Box::new(told),
        }
    }

    /// The observer a [`Driven`] is told its reports by.
    pub(crate) fn told(&self) -> &angzarr_embedded::Told {
        &*self.told
    }

    /// Every failure reported, in order.
    pub(crate) fn failed(&self) -> Vec<angzarr_bus::Failed> {
        self.kept.lock().unwrap().clone()
    }
}
