//! The fixture's own proof: a call through it returns with every
//! reaction run, as an App given no bus runs them (decision 14.171).

use super::*;
use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::testing::{MemoryStore, Samples};
use crate::toys::prelude::*;
use crate::toys::{command, cover, Account, AccountCmd, Bookkeeping, Edit as _};
use crate::Settings;
use crate::{Payload as _, Registry};
use std::sync::Arc;

/// The toys' aggregates with bookkeeping, account to ledger.
fn bookkeeping() -> Registry {
    let mut registry = crate::toys::registry();
    registry.declared_policy(Bookkeeping).unwrap();
    registry
}

/// The events on the ledger.
fn ledger(store: &MemoryStore) -> usize {
    let ledger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(crate::toys::ledger_root()),
        edition: None,
    };
    crate::toys::pages(store, &ledger).len()
}

/// Why: the fixture stands for the sync inline App; were its drive not
/// run, no policy would step and every test built on it would test
/// nothing of the bus. An account opened through it has bookkeeping's
/// entry on the ledger when the call returns, and a drive after finds
/// nothing more owed.
#[tokio::test]
async fn a_call_through_it_returns_with_its_reactions_run() {
    let (store, registry) = (MemoryStore::new(), Arc::new(bookkeeping()));
    let driven = Driven::new(Kernel::new(Settings::new(registry.clone())));
    let mut samples = Samples::starting_at(10);
    let book = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
    let sampled = samples.next_sample();
    let answer = driven.handle::<Account, _>(&store, book, &sampled);
    answer.await.expect("handled");
    assert_eq!(ledger(&store), 1, "the policy ran");
    driven.drive(&store, None, None).await.expect("driven");
    assert_eq!(ledger(&store), 1, "nothing owed");
}

/// Waits that complete at once, counted.
#[derive(Default)]
struct Waits(std::sync::Mutex<usize>);

impl crate::Time for Waits {
    fn sleep(
        &self,
        _: std::time::Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        *self.0.lock().unwrap() += 1;
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::EPOCH
    }
}

/// A projector of the account answering UNAVAILABLE (retryable) its first
/// `failing` books, then success; counting what it is handed.
#[derive(Clone)]
struct Flaky {
    failing: std::sync::Arc<std::sync::Mutex<u32>>,
    handed: std::sync::Arc<std::sync::Mutex<u32>>,
}

impl crate::angzarr_router::cpb::ProjectorService for Flaky {
    fn project<'a>(
        &'a self,
        _: &'a crate::angzarr_router::cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<
        'a,
        Result<
            crate::angzarr_router::cpb::ProjectResponse,
            crate::angzarr_router::error::CodedError,
        >,
    > {
        Box::pin(async move {
            *self.handed.lock().unwrap() += 1;
            let mut failing = self.failing.lock().unwrap();
            if *failing == 0 {
                return Ok(Default::default());
            }
            *failing -= 1;
            let unavailable = crate::angzarr_router::error::RetryableStatus::Unavailable;
            Err(crate::angzarr_router::error::CodedError::retryable_bug(
                unavailable,
                "toy-flaky-away",
                [],
            ))
        })
    }
}

impl crate::toys::Named for Flaky {
    fn name(&self) -> &str {
        "flaky"
    }
}

/// Why: the served fixture stands for the async configuration, where a
/// retryable failure is retried under the retry policy (the driven one
/// retries nothing, decision 14.171); tests of retries are built on it.
/// A projector away twice is handed the event three times in the one
/// call, each retry waited on the kernel's timer, and the call returns
/// with it handled.
#[tokio::test]
async fn a_call_through_the_served_one_retries_under_the_policy() {
    let store = MemoryStore::new();
    let mut registry = crate::toys::registry();
    let flaky = Flaky {
        failing: std::sync::Arc::new(std::sync::Mutex::new(2)),
        handed: std::sync::Arc::default(),
    };
    registry
        .handler_projector(&["account"], flaky.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let waits = Arc::new(Waits::default());
    let retry = crate::OnRetryable {
        max_retries: 3,
        ..crate::OnRetryable::default()
    };
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(retry)
            .time_with(waits.clone()),
    );
    let driven = Driven::serving(kernel);
    let book = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
    let sampled = Samples::starting_at(10).next_sample();
    let answer = driven.handle::<Account, _>(&store, book, &sampled);
    answer.await.expect("handled");
    assert_eq!(
        *flaky.handed.lock().unwrap(),
        3,
        "two retries, then handled"
    );
    assert_eq!(
        *waits.0.lock().unwrap(),
        2,
        "each retry waited on the timer"
    );
}

/// Why: with retrying off, a served bus's retry budget is zero (the
/// owner's ruling, 2026-12-17): the first retryable failure is the
/// budget spent, dead-lettered and then under the handler's failure
/// setting, as a spent budget of any size is. Guards a served drive that
/// holds the stream and hands it again for ever, never going quiet.
#[tokio::test]
async fn a_served_drive_with_retrying_off_goes_quiet_after_one_attempt_with_a_letter() {
    let store = MemoryStore::new();
    let mut registry = crate::toys::registry();
    let flaky = Flaky {
        failing: std::sync::Arc::new(std::sync::Mutex::new(u32::MAX)),
        handed: std::sync::Arc::default(),
    };
    registry
        .handler_projector(&["account"], flaky.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let (waits, log) = (
        Arc::new(Waits::default()),
        Arc::new(crate::MemoryDeadLetters::new()),
    );
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(crate::toys::no_retries())
            .time_with(waits.clone()),
    );
    let driven = Driven::serving(kernel);
    let book = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
    let sampled = Samples::starting_at(10).next_sample();
    let answer = driven.handle::<Account, _>(&store, book, &sampled);
    answer.await.expect("handled");
    assert_eq!(*flaky.handed.lock().unwrap(), 1, "one attempt");
    assert_eq!(log.letters().len(), 1, "dead-lettered once");
    let account = cover("account", 1);
    let stream = angzarr_ports::StreamRef::try_from(&account).unwrap();
    let letters = store.letter_reads().expect("the store keeps letters");
    let parked = angzarr_ports::parked(letters, "flaky", stream).await;
    assert!(
        parked.unwrap(),
        "then its setting (PARK, the default) parks it"
    );
}

/// A projector of the account keeping each (root's last byte, sequence)
/// it is handed, in order; while `closed` holds, the step handed the
/// event at `gated` (a root's last byte, a sequence) parks before it
/// answers, until the test opens it. What a slow reader looks like to the
/// drives racing it: one mid-step on its stream, forced.
#[derive(Clone, Default)]
struct Gate {
    gated: (u8, u64),
    closed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    parked: std::sync::Arc<std::sync::atomic::AtomicBool>,
    handed: std::sync::Arc<std::sync::Mutex<Vec<(u8, u64)>>>,
}

impl Gate {
    /// Gating the event at `sequence` of account `root`, closed.
    fn at(root: u8, sequence: u64) -> Gate {
        let gate = Gate {
            gated: (root, sequence),
            ..Gate::default()
        };
        gate.closed.store(true, std::sync::atomic::Ordering::SeqCst);
        gate
    }

    fn open(&self) {
        self.closed
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// Ready once it is open; parked, and said so, while it is closed.
    fn passed(&self) -> std::task::Poll<()> {
        match self.closed.load(std::sync::atomic::Ordering::SeqCst) {
            true => {
                self.parked.store(true, std::sync::atomic::Ordering::SeqCst);
                std::task::Poll::Pending
            }
            false => std::task::Poll::Ready(()),
        }
    }

    fn parked(&self) -> bool {
        self.parked.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn handed(&self) -> Vec<(u8, u64)> {
        self.handed.lock().unwrap().clone()
    }
}

impl crate::angzarr_router::cpb::ProjectorService for Gate {
    fn project<'a>(
        &'a self,
        request: &'a crate::angzarr_router::cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<
        'a,
        Result<
            crate::angzarr_router::cpb::ProjectResponse,
            crate::angzarr_router::error::CodedError,
        >,
    > {
        Box::pin(async move {
            let book = request.events.clone().unwrap_or_default();
            let cover = book.cover.unwrap_or_default();
            let root = cover.root.and_then(|root| root.value.last().copied());
            let root = root.unwrap_or_default();
            for page in &book.pages {
                let sequence = page.sequence.as_ref().map_or(0, |at| at.sequence);
                if (root, sequence) == self.gated {
                    std::future::poll_fn(|_| self.passed()).await;
                }
                self.handed.lock().unwrap().push((root, sequence));
            }
            Ok(Default::default())
        })
    }
}

impl crate::toys::Named for Gate {
    fn name(&self) -> &str {
        "gate"
    }
}

/// `future` polled with a waker that wakes nothing, at most `polls`
/// times, until it is ready: in-memory store and toys, nothing it awaits
/// is woken from outside, so pending after them is blocked, never slow.
fn polled<F: std::future::Future>(
    mut future: std::pin::Pin<&mut F>,
    polls: usize,
) -> std::task::Poll<F::Output> {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..polls {
        if let std::task::Poll::Ready(out) = future.as_mut().poll(&mut cx) {
            return std::task::Poll::Ready(out);
        }
    }
    std::task::Poll::Pending
}

/// How many polls a blocked call is given: far more than a call over the
/// in-memory store needs to finish.
const POLLS: usize = 1_000;

/// Why: concurrent sync calls on different streams over one store must
/// not wait on each other's drives (the regression a consumer reported:
/// 16 callers queued behind one another's drives, 0.6 to 2.9 s for a
/// 70 ms call). A reader parked mid-step on account 1 holds the first
/// call's drive; a call on account 2 commits, its drive hands account 2,
/// and it returns while the first is still parked. Forced: the park is a
/// gate the test opens, never a timing.
#[tokio::test]
async fn a_call_never_waits_for_a_drive_parked_on_another_stream() {
    let store = MemoryStore::new();
    let mut registry = crate::toys::registry();
    let gate = Gate::at(1, 0);
    registry
        .handler_projector(&["account"], gate.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let driven = Driven::new(Kernel::new(Settings::new(registry.clone())));
    let mut samples = Samples::starting_at(10);
    let (first, second) = (samples.next_sample(), samples.next_sample());
    let book = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
    let mut parked = std::pin::pin!(driven.handle::<Account, _>(&store, book, &first));
    assert!(polled(parked.as_mut(), POLLS).is_pending());
    assert!(
        gate.parked(),
        "the first call's drive is parked on account 1"
    );

    let book = command(cover("account", 2), AccountCmd::Open.to_any()).id(2);
    let mut other = std::pin::pin!(driven.handle::<Account, _>(&store, book, &second));
    let answered = polled(other.as_mut(), POLLS);
    assert!(
        answered.is_ready(),
        "the call on account 2 returns while account 1's drive is parked"
    );
    assert_eq!(gate.handed(), [(2, 0)], "its drive handed account 2");

    gate.open();
    let std::task::Poll::Ready(answer) = polled(parked.as_mut(), POLLS) else {
        panic!("the first call returns once its reader answers");
    };
    answer.expect("handled");
    let mut handed = gate.handed();
    handed.sort_unstable();
    assert_eq!(handed, [(1, 0), (2, 0)], "each event handed once");
}

/// Why: C-1218's guarantee, kept by whatever lets unrelated drives run at
/// once: two drives over one stream never hand its events twice or out
/// of order. A reader is parked mid-step on account 1's first event by
/// the first call's drive; a second call commits account 1's next event
/// and drives. Its drive waits for the parked step on that stream and
/// hands only what is still owed, so once both return each event was
/// handed once, in sequence order.
#[tokio::test]
async fn two_drives_over_one_stream_hand_each_event_once_in_order() {
    let store = MemoryStore::new();
    let mut registry = crate::toys::registry();
    let gate = Gate::at(1, 0);
    registry
        .handler_projector(&["account"], gate.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let driven = Driven::new(Kernel::new(Settings::new(registry.clone())));
    let mut samples = Samples::starting_at(10);
    let (first, second) = (samples.next_sample(), samples.next_sample());
    let book = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
    let mut parked = std::pin::pin!(driven.handle::<Account, _>(&store, book, &first));
    assert!(polled(parked.as_mut(), POLLS).is_pending());
    assert!(
        gate.parked(),
        "the first call's drive is parked on account 1"
    );

    let deposit = AccountCmd::Deposit(5).to_any();
    let book = command(cover("account", 1), deposit).id(2).expecting(1);
    let mut same = std::pin::pin!(driven.handle::<Account, _>(&store, book, &second));
    assert!(
        polled(same.as_mut(), POLLS).is_pending(),
        "the second call's drive waits for the step parked on its stream"
    );
    assert_eq!(gate.handed(), [], "nothing of account 1 handed meanwhile");

    gate.open();
    let std::task::Poll::Ready(answer) = polled(parked.as_mut(), POLLS) else {
        panic!("the first call returns once its reader answers");
    };
    answer.expect("handled");
    let std::task::Poll::Ready(answer) = polled(same.as_mut(), POLLS) else {
        panic!("the second call returns once the stream is free");
    };
    answer.expect("handled");
    assert_eq!(gate.handed(), [(1, 0), (1, 1)], "each once, in order");
}

/// Why: a SIMPLE call hands the projectors it names its own events in the
/// call, from their positions, and another call's drive hands the same
/// projectors every stream the feed names since its cursor: the call's
/// stream included, when the call committed after that cursor. Racing,
/// both read the projector's position before either moves it, and it is
/// handed the call's event twice. Forced: the call's own hand parks in
/// the projector, the other drive runs meanwhile; once the park is opened
/// the projector was handed the event once.
#[tokio::test]
async fn a_simple_calls_own_hand_and_a_concurrent_drive_hand_its_event_once() {
    let store = MemoryStore::new();
    let mut registry = crate::toys::registry();
    let gate = Gate::at(1, 0);
    registry
        .handler_projector(&["account"], gate.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let driven = Driven::new(Kernel::new(Settings::new(registry.clone())));
    let sampled = Samples::starting_at(10).next_sample();
    let before = cursor(&store).await;
    let named = ["gate".to_string()];
    let book = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
    let mut simple = std::pin::pin!(driven.handle_sync(&store, book, &named, &sampled));
    assert!(polled(simple.as_mut(), POLLS).is_pending());
    assert!(gate.parked(), "the call's own hand is parked on account 1");

    let mut drive = std::pin::pin!(driven.drive(&store, before.as_ref(), None));
    let _driving = polled(drive.as_mut(), POLLS);
    gate.open();
    let std::task::Poll::Ready(answer) = polled(simple.as_mut(), POLLS) else {
        panic!("the call returns once its projector answers");
    };
    answer.expect("projected");
    let std::task::Poll::Ready(drove) = polled(drive.as_mut(), POLLS) else {
        panic!("the other drive returns once the stream is free");
    };
    drove.expect("driven");
    assert_eq!(gate.handed(), [(1, 0)], "handed once");
}
