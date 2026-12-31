//! The kernel tests' way to run event handlers: a call has its answer once
//! they have done what it leads to, and a test counts their attempts.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::{Failed, Outcome, Report};

use crate::angzarr_router::error::{CodedError, RetryableStatus};
use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::{cpb, Deadline};
use crate::handle::retries_tests::Waits;
use crate::testing::{Fault, FaultyStore};
use crate::toys::prelude::*;
use crate::toys::{at, command, cover, every_behind, no_retries, registry, Account, AccountCmd};
use crate::toys::{Edit as _, Reports};
use crate::v1::CommandBook;
use crate::{Kernel, Payload as _, Settings};

use super::{Attended, Holds, Stays, PAUSES};

const VIEW: &str = "attended-view";

/// A projector that keeps the sequences it applied, and counts its attempts;
/// while it is `away`, each fails, and may pass.
#[derive(Clone, Default)]
struct View(Arc<Mutex<Seen>>);

#[derive(Default)]
struct Seen {
    applied: Vec<u64>,
    attempts: usize,
    away: bool,
}

impl cpb::ProjectorService for View {
    fn project<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let mut seen = self.0.lock().unwrap();
            seen.attempts += 1;
            if seen.away {
                let away = RetryableStatus::Unavailable;
                return Err(CodedError::retryable_bug(away, "toy-view-away", []));
            }
            let pages = std::iter::once(&request.event);
            seen.applied.extend(pages.map(|page| page.plain_sequence()));
            Ok(cpb::ProjectResponse::default())
        })
    }
}

impl crate::toys::Named for View {
    fn name(&self) -> &str {
        VIEW
    }
}

fn attending(view: &View) -> Attended {
    let settings = settings_with(view);
    Attended::new(Kernel::new(settings.on_retryable(no_retries())))
}

fn settings_with(view: &View) -> Settings {
    let mut registry = registry();
    let projector = view.clone();
    registry
        .handler_projector(&["account"], projector)
        .expect("registered");
    Settings::new(Arc::new(registry))
}

fn nth(n: u128) -> CommandBook {
    let payload = match n {
        1 => AccountCmd::Open,
        _ => AccountCmd::Deposit(n as i64),
    };
    command(cover("account", 1), payload.into_any()).id(n)
}

/// Why: a test reads what the handlers made of a call as soon as it has its
/// answer.
#[test]
fn a_call_has_its_answer_once_the_handlers_have_handled_it() {
    let (store, view) = (MemoryStore::new(), View::default());
    let kernel = attending(&view);
    for n in 1..=2 {
        let when = at(n as i64);
        let handled = kernel.handle::<Account, _>(&store, nth(n), when);
        handled.ready().expect("handled");
        assert_eq!(view.0.lock().unwrap().applied.len(), n as usize);
    }
}

/// Why (BUS-STUCK-009): a test counts attempts, so a stream stopped at an event has one in
/// the call, none when it is told of again, and goes on with its next event.
#[test]
fn a_stopped_stream_has_one_attempt_and_goes_on_with_its_next_event() {
    let (store, view) = (MemoryStore::new(), View::default());
    view.0.lock().unwrap().away = true;
    let reports = Reports::new();
    let kernel = attending(&view).told(reports.told());
    let when = at(1);
    let handled = kernel.handle::<Account, _>(&store, nth(1), when);
    handled.ready().expect("the call's own answer");
    assert_eq!(view.0.lock().unwrap().attempts, 1);
    assert_eq!(reports.failed().len(), 1);

    view.0.lock().unwrap().away = false;
    let account = [cover("account", 1)];
    let told = kernel.told_of(&store, &account);
    told.ready().expect("its head is read");
    assert_eq!(view.0.lock().unwrap().attempts, 1);

    let handled = kernel.handle::<Account, _>(&store, nth(2), at(2));
    handled.ready().expect("the call's own answer");
    assert_eq!(view.0.lock().unwrap().applied, [0, 1]);
}

/// A store's own failure, which no quick try follows.
fn refused() -> crate::StoreError {
    let cause = angzarr_ports::Cause::new("toy-refused", []);
    crate::StoreError::Damaged { cause }
}

/// Why: in an application a held stream is tried again by itself. A call that ended at the
/// first pause would show a test a failure that heals as one that lasts. The pause passes on
/// the kernel's time, so a test sees how long it was.
#[test]
fn a_held_stream_is_tried_again_in_the_same_call_once_its_pause_has_passed() {
    let (store, view) = (FaultyStore::new(MemoryStore::new()), View::default());
    let waits = Arc::new(Waits::default());
    let settings = settings_with(&view).time_with(waits.clone());
    let reports = Reports::new();
    let kernel = Attended::new(Kernel::new(settings)).told(reports.told());
    // The command's write lands, and the projector's position is refused once.
    store.fail([Fault::Sound, Fault::Error(refused())]);
    let when = at(1);
    let handled = kernel.handle::<Account, _>(&store, nth(1), when);
    handled.ready().expect("the call's own answer");
    let outcomes: Vec<_> = reports.failed().iter().map(|one| one.outcome).collect();
    assert_eq!(outcomes, [Outcome::Held { alert: false }]);
    assert_eq!(waits.waited(), [Duration::from_secs(1)]);
    let account = cover("account", 1);
    assert_eq!(crate::toys::position(store.inner(), VIEW, &account), 1);
}

/// Why: what follows many failures of one event is reached by calling again: a call ends at
/// the alert, and the next goes on with the stream, with as many tries.
#[test]
fn what_fails_longer_than_a_call_waits_goes_on_in_the_next() {
    let (store, view) = (FaultyStore::new(MemoryStore::new()), View::default());
    let settings = settings_with(&view).time_with(Arc::new(Waits::default()));
    let reports = Reports::new();
    let kernel = Attended::new(Kernel::new(settings)).told(reports.told());
    let refusals = std::iter::repeat_n(Fault::Error(refused()), 16);
    store.fail(std::iter::once(Fault::Sound).chain(refusals));
    let handled = kernel.handle::<Account, _>(&store, nth(1), at(1));
    handled.ready().expect("the call's own answer");
    let account = cover("account", 1);
    let is_handled = || crate::toys::position(store.inner(), VIEW, &account) == 1;
    let mut gave_up = 0;
    while !is_handled() {
        gave_up += 1;
        let failed = reports.failed();
        let alerts = |one: &&Failed| one.outcome == Outcome::Held { alert: true };
        assert_eq!(failed.iter().filter(alerts).count(), gave_up, "one a call");
        let again = kernel.told_of(&store, std::slice::from_ref(&account));
        again.ready().expect("its head read");
    }
    assert!(gave_up > 1, "{gave_up} calls ended at the alert");
    assert_eq!(reports.failed().len(), 16, "each failure told once");
}

/// `VIEW` failed on the event at `sequence` of account `account`, and that became `outcome`.
fn failed(account: u128, sequence: u64, outcome: Outcome) -> Failed {
    Failed {
        subscription: VIEW.to_string(),
        stream: cover("account", account),
        sequence: Some(sequence),
        cause: coded_diagnostic::Report::of(&refused()),
        status: None,
        outcome,
    }
}

/// Why: the pauses of one failure grow, and those of the next begin anew, as in an
/// application; and a call ends, though the failure lasts, because what was told with an
/// alert, or given up, is no pause that passes.
#[test]
fn the_pauses_of_one_failure_grow_until_the_alert() {
    let holds = Arc::new(Holds::default());
    let told = Holds::heard(&holds, Arc::new(|_| {}));
    let account = cover("account", 1);
    let paused = |failed: Failed| {
        told(&Report::Failed(&failed));
        let hold = holds.paused().map(|hold| hold.passed);
        holds.again(VIEW, &account);
        hold.map(|passed| PAUSES.delay(passed, 0.5).as_millis())
    };
    let quiet = Outcome::Held { alert: false };
    assert_eq!(paused(failed(1, 4, quiet)), Some(1000));
    assert_eq!(paused(failed(1, 4, quiet)), Some(1600));
    assert_eq!(paused(failed(1, 5, quiet)), Some(1000), "another event");
    assert!(!holds.owes(VIEW), "it is given again");
    assert_eq!(paused(failed(1, 5, Outcome::Held { alert: true })), None);
    assert!(holds.of(VIEW, &account) == Some(Stays::Alerted));
    assert!(holds.owes(VIEW));
    let given_up = Outcome::DeadLettered { behind: false };
    assert_eq!(paused(failed(1, 5, given_up)), None);
    assert!(!holds.owes(VIEW), "a dead letter owes nothing");
    assert_eq!(paused(failed(2, 0, quiet)), Some(1000), "another stream");
}

/// Why (C-1218): a catch-up and a commit of the same stream at once share the
/// one running handler, which is handed each event once, in order.
#[test]
fn a_catch_up_and_a_commit_at_once_hand_each_event_once() {
    let (store, view) = (MemoryStore::new(), View::default());
    let before = Kernel::new(Settings::new(Arc::new(registry())));
    for n in 1..=3 {
        let when = at(n as i64);
        let handled = before.handle::<Account, _>(&store, nth(n), when);
        handled.ready().expect("handled");
    }
    let kernel = attending(&view);
    let four = at(4);
    let both = async {
        let bare = kernel.kernel();
        let caught = bare.catch_up(&store, VIEW, every_behind());
        let handled = bare.handle::<Account, _>(&store, nth(4), four);
        let (caught, handled) = tokio::join!(caught, handled);
        (caught.is_ok(), handled.is_ok())
    };
    assert_eq!(kernel.during(&store, both).ready(), (true, true));
    assert_eq!(view.0.lock().unwrap().applied, [0, 1, 2, 3]);
}
