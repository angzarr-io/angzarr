//! Every event receiver fed by the bus (decision 14.171): a registry's
//! policies, process managers and projectors, registered once, run only
//! where the bus hands them their events, served by a task or driven by
//! the caller's call. A kernel fed by the bus runs none of them in a
//! command's call; the driven bus runs every reaction before the drive
//! returns, and a reaction's failure is never the caller's: its work stays
//! owed, handed again at its stream's next event or at the next start.

use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::Settings;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::{Bus as _, Since};
use angzarr_ports::Changes as _;
use angzarr_router::cpb;
use angzarr_router::error::CodedError;

use crate::toys::prelude::*;
use crate::toys::{at, command, cover, no_retries, Account, AccountCmd, Bookkeeping, Edit as _};
use crate::v1::Cover;
use crate::{Bus, Host, Kernel, MemoryDeadLetters, Payload as _, Registry, Time};

/// A projector that keeps the stream and first sequence of each book it is
/// handed, failing every book while `failing` holds.
#[derive(Clone, Default)]
struct Seen {
    failing: Arc<AtomicBool>,
    seen: Arc<Mutex<Vec<(String, u64)>>>,
}

impl Seen {
    fn seen(&self) -> Vec<(String, u64)> {
        self.seen.lock().unwrap().clone()
    }

    fn fail(&self, failing: bool) {
        self.failing.store(failing, Ordering::SeqCst);
    }
}

impl crate::angzarr_router::cpb::ProjectorService for Seen {
    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let book = request.events.clone().unwrap_or_default();
            let aggregate = book.cover.clone().unwrap_or_default().aggregate;
            let first = book.pages.first().map_or(0, |page| page.plain_sequence());
            self.seen.lock().unwrap().push((aggregate, first));
            match self.failing.load(Ordering::SeqCst) {
                true => Err(CodedError::bug("toy-view-down", [])),
                false => Ok(cpb::ProjectResponse::default()),
            }
        })
    }
}

impl crate::toys::Named for Seen {
    fn name(&self) -> &str {
        "seen"
    }
}

/// A timer that never fires: a drive waits on nothing.
struct Never;

impl Time for Never {
    fn sleep(&self, _: Duration) -> angzarr_ports::BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::from_since_epoch(Duration::from_secs(50))
    }
}

/// The toys' aggregates, bookkeeping (account to ledger) and `seen` over
/// the account and the ledger, each registered once.
fn registered(seen: &Seen) -> Registry {
    let mut registry = crate::toys::registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let sources = ["account", "ledger"];
    registry.handler_projector(&sources, seen.clone()).unwrap();
    registry
}

/// A kernel: no retry, letters logged.
fn fed<'k>(registry: &'k Arc<Registry>, letters: &'k Arc<MemoryDeadLetters>) -> Kernel {
    Kernel::new(
        Settings::new(registry.clone())
            .log_with(letters.clone())
            .on_retryable(no_retries()),
    )
}

/// The bus over `store` on `kernel`, every receiver of the registry
/// subscribed, its change feed and restart cursors the store's.
fn bus<'h>(store: &'h MemoryStore, kernel: &'h Kernel) -> Bus<'h, MemoryStore> {
    let following = angzarr_bus::Following::Changes(store);
    let host = Host::new(store, kernel, &Never, Duration::from_secs(3600), following);
    let mut bus = Bus::new(host.restarting(store, store).pushed_by(store));
    bus.registered().unwrap();
    bus
}

/// Command `book` to account `n`, the call's own commit, then the bus
/// driven from before it: the sync inline call, as a host makes it.
async fn call(
    store: &MemoryStore,
    kernel: &Kernel,
    bus: &Bus<'_, MemoryStore>,
    (n, cmd, id): (u128, AccountCmd, u128),
) -> crate::Answer {
    let cursor = store.changes_cursor().await.unwrap();
    let book = command(cover("account", n), cmd.to_any()).id(id);
    let sampled = at(10 + id as i64);
    let answer = kernel.handle::<Account, _>(store, book, &sampled);
    let Ok(answer) = answer.await else {
        panic!("the call's own decision is answered");
    };
    let driven = bus.drive(Since::After(&cursor), |_| {}).await;
    driven.expect("a drive's downstream failure is not the caller's");
    answer
}

fn ledger_cover() -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(crate::toys::ledger_root()),
        edition: None,
    }
}

/// Decision 14.171: a kernel fed by the bus runs no receiver in the call:
/// there is no inline dispatch path beside the bus.
#[tokio::test]
async fn a_kernel_fed_by_the_bus_runs_no_receiver_in_its_call() {
    let (store, seen, letters) = (
        MemoryStore::new(),
        Seen::default(),
        Arc::new(MemoryDeadLetters::new()),
    );
    let registry = Arc::new(registered(&seen));
    let kernel = fed(&registry, &letters);
    let book = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
    let answer = kernel.handle::<Account, _>(&store, book, &at(11)).await;
    assert!(answer.ok().is_some());
    assert!(seen.seen().is_empty(), "no projector ran in the call");
    assert!(pages(&store, &ledger_cover()).is_empty(), "no policy ran");
}

/// Decision 14.171, sync inline (C-1267): every reaction, and every
/// reaction to it, has run when the driven call returns.
#[tokio::test]
async fn a_driven_call_returns_after_every_reaction_ran() {
    let (store, seen, letters) = (
        MemoryStore::new(),
        Seen::default(),
        Arc::new(MemoryDeadLetters::new()),
    );
    let registry = Arc::new(registered(&seen));
    let kernel = fed(&registry, &letters);
    let bus = bus(&store, &kernel);
    call(&store, &kernel, &bus, (1, AccountCmd::Open, 1)).await;
    call(&store, &kernel, &bus, (1, AccountCmd::Deposit(5), 2)).await;
    let records = pages(&store, &ledger_cover());
    assert_eq!(records.len(), 2, "bookkeeping booked each account event");
    let mut handed = seen.seen();
    handed.sort();
    let expected = [("account", 0), ("account", 1), ("ledger", 0), ("ledger", 1)];
    let expected: Vec<(String, u64)> = expected.iter().map(|(a, s)| (a.to_string(), *s)).collect();
    assert_eq!(
        handed, expected,
        "the projector saw the account and the ledger"
    );
    assert_eq!(position(&store, "bookkeeping", &cover("account", 1)), 2);
    assert_eq!(position(&store, "seen", &ledger_cover()), 2);
}

/// Decision 14.171 (C-1269, C-1270): a downstream failure is not the
/// caller's error. The call answers its decision; the projector's bug is
/// dead-lettered and its position stays at the event, the work owed (the
/// owner's ruling on Q1), nothing retried in the call; another stream's
/// call hands nothing of it; its stream's next event hands it again, from
/// the position, before that call returns.
#[tokio::test]
async fn a_downstream_failure_is_owed_and_handed_at_its_streams_next_event() {
    let (store, seen, letters) = (
        MemoryStore::new(),
        Seen::default(),
        Arc::new(MemoryDeadLetters::new()),
    );
    let mut registry = crate::toys::registry();
    registry
        .handler_projector(&["account"], seen.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let kernel = fed(&registry, &letters);
    let bus = bus(&store, &kernel);
    seen.fail(true);
    let answer = call(&store, &kernel, &bus, (1, AccountCmd::Open, 1)).await;
    assert!(
        answer.accepted().is_some(),
        "the caller's answer is its decision"
    );
    assert_eq!(seen.seen(), [("account".to_string(), 0)], "handed once");
    assert_eq!(position(&store, "seen", &cover("account", 1)), 0, "owed");
    assert_eq!(letters.letters().len(), 1, "its bug dead-lettered");
    seen.fail(false);
    call(&store, &kernel, &bus, (2, AccountCmd::Open, 2)).await;
    assert_eq!(
        seen.seen().len(),
        2,
        "another stream's call hands only its own"
    );
    call(&store, &kernel, &bus, (1, AccountCmd::Deposit(3), 3)).await;
    let tail = &seen.seen()[2..];
    let account = |s| ("account".to_string(), s);
    assert_eq!(
        tail,
        [account(0), account(1)],
        "the owed event first, then the new"
    );
    assert_eq!(position(&store, "seen", &cover("account", 1)), 2);
}

/// Decision 14.171 by 14.166 as amended: a driven runtime's start drives
/// the restart read, so work owed when the runtime stopped is handed at
/// the next start, though its stream gets no other event.
#[tokio::test]
async fn owed_work_is_handed_at_the_next_start() {
    let (store, seen, letters) = (
        MemoryStore::new(),
        Seen::default(),
        Arc::new(MemoryDeadLetters::new()),
    );
    let mut registry = crate::toys::registry();
    registry
        .handler_projector(&["account"], seen.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let kernel = fed(&registry, &letters);
    {
        let bus = bus(&store, &kernel);
        bus.drive(Since::Restart, |_| {}).await.unwrap();
        seen.fail(true);
        call(&store, &kernel, &bus, (1, AccountCmd::Open, 1)).await;
    }
    seen.fail(false);
    let bus = bus(&store, &kernel);
    bus.drive(Since::Restart, |_| {}).await.unwrap();
    assert_eq!(
        seen.seen().len(),
        2,
        "failed once, then handed at the start"
    );
    assert_eq!(position(&store, "seen", &cover("account", 1)), 1);
}

/// Decision 14.171 (C-1265): the same registration runs unchanged when the
/// bus is served by a task: bookkeeping and the projector are handed the
/// same events, under the same names and positions.
#[tokio::test]
async fn the_same_registration_runs_served() {
    let (store, seen, letters) = (
        MemoryStore::new(),
        Seen::default(),
        Arc::new(MemoryDeadLetters::new()),
    );
    let registry = Arc::new(registered(&seen));
    let kernel = fed(&registry, &letters);
    let mut bus = bus(&store, &kernel);
    let standing = bus.standing();
    let (handle, stop) = angzarr_bus::stop();
    let watched = seen.clone();
    let serving = bus.serve(stop, move |_| {
        if watched.seen().len() >= 2 {
            handle.fire();
        }
    });
    let committed = async {
        for name in ["bookkeeping", "seen"] {
            standing.wait(name).await;
        }
        let book = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
        let answer = kernel.handle::<Account, _>(&store, book, &at(11)).await;
        assert!(answer.ok().is_some());
    };
    let both = async { tokio::join!(serving, committed).0 };
    let served = tokio::time::timeout(Duration::from_secs(20), both).await;
    served.expect("served").unwrap();
    assert_eq!(
        pages(&store, &ledger_cover()).len(),
        1,
        "bookkeeping served"
    );
    let mut handed = seen.seen();
    handed.sort();
    assert_eq!(
        handed,
        [("account".to_string(), 0), ("ledger".to_string(), 0)]
    );
    assert_eq!(position(&store, "bookkeeping", &cover("account", 1)), 1);
}

/// A projector whose view is away: every book is UNAVAILABLE, its own
/// reason `toy-view-away`.
struct Away;

impl crate::angzarr_router::cpb::ProjectorService for Away {
    fn project<'a>(
        &'a self,
        _: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let unavailable = crate::angzarr_router::error::RetryableStatus::Unavailable;
            Err(CodedError::retryable_bug(unavailable, "toy-view-away", []))
        })
    }
}

impl crate::toys::Named for Away {
    fn name(&self) -> &str {
        "away"
    }
}

/// Why: a reaction's failure is no longer the caller's answer (decision
/// 14.171); a host sees it in the bus's reports, its observer. So the
/// report says what the inline answer said: the failing step's reason
/// and its status, here UNAVAILABLE with the handler's unhandled error,
/// `toy-view-away` its cause.
#[tokio::test]
async fn a_failure_report_carries_the_failing_steps_reason_and_status() {
    use angzarr_proto::google::rpc::Code;
    let (store, letters) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    let mut registry = crate::toys::registry();
    registry.handler_projector(&["account"], Away).unwrap();
    let registry = Arc::new(registry);
    let kernel = fed(&registry, &letters);
    let bus = bus(&store, &kernel);
    let cursor = store.changes_cursor().await.unwrap();
    let book = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
    let answer = kernel.handle::<Account, _>(&store, book, &at(11)).await;
    assert!(answer.ok().is_some());
    let failed = Arc::new(Mutex::new(Vec::<angzarr_bus::Failed>::new()));
    let told = Arc::clone(&failed);
    let report = move |report: &angzarr_bus::Report<'_>| {
        if let angzarr_bus::Report::Failed(failed) = report {
            told.lock()
                .unwrap()
                .push(angzarr_bus::Failed::clone(failed));
        }
    };
    bus.drive(Since::After(&cursor), report)
        .await
        .expect("driven");
    let failed = failed.lock().unwrap().clone();
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert_eq!(failed[0].status, Some(Code::Unavailable));
    let cause = &failed[0].cause;
    let code = coded_diagnostic::Diagnostic::code(cause);
    assert_eq!(code, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    assert!(format!("{cause:?}").contains("toy-view-away"), "{cause:?}");
}
