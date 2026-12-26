//! The kernel tests' way to run event handlers: a call has its answer once
//! they have done what it leads to, and a test counts their attempts.

use std::sync::{Arc, Mutex};

use crate::angzarr_router::error::{CodedError, RetryableStatus};
use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::{cpb, Deadline};
use crate::toys::prelude::*;
use crate::toys::{at, command, cover, every_behind, no_retries, registry, Account, AccountCmd};
use crate::toys::{Edit as _, Reports};
use crate::v1::CommandBook;
use crate::{Kernel, Payload as _, Settings};

use super::Attended;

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
        request: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let mut seen = self.0.lock().unwrap();
            seen.attempts += 1;
            if seen.away {
                let away = RetryableStatus::Unavailable;
                return Err(CodedError::retryable_bug(away, "toy-view-away", []));
            }
            let pages = request.events.iter().flat_map(|events| &events.pages);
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
    let mut registry = registry();
    let projector = view.clone();
    registry
        .handler_projector(&["account"], projector)
        .expect("registered");
    let settings = Settings::new(Arc::new(registry));
    Attended::new(Kernel::new(settings.on_retryable(no_retries())))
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
        let handled = kernel.handle::<Account, _>(&store, nth(n), &when);
        handled.ready().expect("handled");
        assert_eq!(view.0.lock().unwrap().applied.len(), n as usize);
    }
}

/// Why: a test counts attempts, so a stream stopped at an event has one in
/// each call, and goes on when it is told of again.
#[test]
fn a_stopped_stream_has_one_attempt_in_a_call_and_goes_on_when_told_again() {
    let (store, view) = (MemoryStore::new(), View::default());
    view.0.lock().unwrap().away = true;
    let reports = Reports::new();
    let kernel = attending(&view).told(reports.told());
    let when = at(1);
    let handled = kernel.handle::<Account, _>(&store, nth(1), &when);
    handled.ready().expect("the call's own answer");
    assert_eq!(view.0.lock().unwrap().attempts, 1);
    assert_eq!(reports.failed().len(), 1);

    view.0.lock().unwrap().away = false;
    let account = [cover("account", 1)];
    let told = kernel.told_of(&store, &account);
    told.ready().expect("tried again");
    assert_eq!(view.0.lock().unwrap().applied, [0]);
}

/// Why (C-1218): a catch-up and a commit of the same stream at once share the
/// one running handler, which is handed each event once, in order.
#[test]
fn a_catch_up_and_a_commit_at_once_hand_each_event_once() {
    let (store, view) = (MemoryStore::new(), View::default());
    let before = Kernel::new(Settings::new(Arc::new(registry())));
    for n in 1..=3 {
        let when = at(n as i64);
        let handled = before.handle::<Account, _>(&store, nth(n), &when);
        handled.ready().expect("handled");
    }
    let kernel = attending(&view);
    let four = at(4);
    let both = async {
        let bare = kernel.kernel();
        let caught = bare.catch_up(&store, VIEW, every_behind());
        let handled = bare.handle::<Account, _>(&store, nth(4), &four);
        let (caught, handled) = tokio::join!(caught, handled);
        (caught.is_ok(), handled.is_ok())
    };
    assert_eq!(kernel.during(&store, both).ready(), (true, true));
    assert_eq!(view.0.lock().unwrap().applied, [0, 1, 2, 3]);
}
