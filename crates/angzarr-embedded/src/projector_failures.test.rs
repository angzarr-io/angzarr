//! A projector's own failure keeps that stream at the event, whose letter says
//! so, its later events behind it while its other streams flow, and the
//! stream's next event has it tried again.

use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::Settings;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{CodedError, RetryableStatus};
use crate::angzarr_router::projector::ProjectorDispatch;
use crate::payload::type_name;
use crate::toys::prelude::*;

use crate::toys::{
    assert_letter, at, command, cover, letters, no_retries, one_letter, opened, reason, registry,
    Account, AccountCmd, AccountEvent, Edit as _,
};
use crate::v1::{CommandBook, Cover};
use crate::{Kernel, OnRetryable, Payload as _, Registry};

/// How [`Fails`] fails a book of a stream it is told to.
#[derive(Clone, Copy)]
enum How {
    /// Its bug, never tried again by itself.
    Bug,
    /// A failure that may pass, tried again as often as the kernel says.
    Retryable,
    /// It answers a message to publish, which nothing here does.
    Publishes,
}

/// A projector failing every book of the streams it is told to, as
/// `how` says, and keeping the streams and sequences of the others.
#[derive(Clone)]
struct Fails {
    failing: Arc<Mutex<Vec<Cover>>>,
    how: How,
    seen: Arc<Mutex<Vec<(Cover, u64)>>>,
}

impl Fails {
    fn on(streams: &[Cover], how: How) -> Fails {
        Fails {
            failing: Arc::new(Mutex::new(streams.to_vec())),
            how,
            seen: Arc::default(),
        }
    }

    /// Fails nothing from now on.
    fn mended(&self) {
        self.failing.lock().unwrap().clear();
    }

    /// The sequences of `stream` it projected, in order.
    fn seen_on(&self, stream: &Cover) -> Vec<u64> {
        (self.seen.lock().unwrap().iter())
            .filter(|(s, _)| s == stream)
            .map(|(_, at)| *at)
            .collect()
    }
}

impl crate::angzarr_router::cpb::ProjectorService for Fails {
    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let book = request.events.clone().unwrap_or_default();
            let stream = book.cover.clone().unwrap_or_default();
            if self.failing.lock().unwrap().contains(&stream) {
                return match self.how {
                    How::Bug => Err(CodedError::bug("toy-view-down", [])),
                    How::Retryable => Err(CodedError::retryable_bug(
                        RetryableStatus::Unavailable,
                        "toy-view-away",
                        [],
                    )),
                    How::Publishes => Ok(cpb::ProjectResponse {
                        publish: vec![AccountEvent::Deposited(1).into_any()],
                        ..Default::default()
                    }),
                };
            }
            let mut seen = self.seen.lock().unwrap();
            for page in &book.pages {
                seen.push((stream.clone(), page.plain_sequence()));
            }
            Ok(cpb::ProjectResponse::default())
        })
    }
}

impl crate::toys::Named for Fails {
    fn name(&self) -> &str {
        "summary"
    }
}

/// Account `n`'s deposit of `cents`, its command id `id`.
fn deposit(n: u128, cents: i64, id: u128) -> CommandBook {
    command(cover("account", n), AccountCmd::Deposit(cents).into_any()).id(id)
}

/// The registry with `projector` registered for the accounts.
fn with(projector: &Fails) -> Registry {
    let mut registry = registry();
    registry
        .handler_projector(&["account"], projector.clone())
        .unwrap();
    registry
}

/// Accounts 1 and 2 opened (sequences 0 and 1, before the projector is
/// watched) and handed a deposit each (sequence 2), then account 1 a
/// second (sequence 3), through one kernel: the projector
/// fails every book of account 1, each run from its position.
fn after_account_1_fails(how: How) -> (Fails, MemoryStore) {
    let projector = Fails::on(&[cover("account", 1)], how);
    let registry = Arc::new(with(&projector));
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(no_retries()),
    ));
    let store = MemoryStore::new();
    let plain = Arc::new(registry_without());
    opened(&store, &plain, 1, 0);
    opened(&store, &plain, 2, 0);
    let _first = kernel
        .handle::<Account, _>(&store, deposit(1, 5, 3), &at(20))
        .ready();
    let _other = kernel
        .handle::<Account, _>(&store, deposit(2, 5, 3), &at(21))
        .ready();
    let _second = kernel
        .handle::<Account, _>(&store, deposit(1, 6, 4), &at(22))
        .ready();
    (projector, store)
}

/// Why (review finding 6): nothing here publishes for a projector. A message it
/// answers would be dropped without a word, and its event counted as handled.
/// It is the projector's error, naming what it answered.
#[test]
fn a_projector_that_answers_a_message_to_publish_has_failed() {
    let (_, store) = after_account_1_fails(How::Publishes);
    let letter = one_letter(&store);
    assert_eq!(
        (&*letter.handler, &letter.stream),
        ("summary", &cover("account", 1))
    );
    let said = format!("{:?}", letter.latest);
    assert!(said.contains("ANGZARR_REASON_UNDECLARED_OUTPUT"), "{said}");
    assert!(said.contains("Deposited"), "{said}");
}

/// The registry with no projector: what opens the accounts before the
/// projector's run is watched.
fn registry_without() -> Registry {
    registry()
}

/// C-1158 (ruling 422): a projector's bug on one stream keeps it at the event
/// it failed on, one letter counting both times it was looked at, and the
/// stream's later events wait behind it while its other streams flow. Guards
/// a projector that moves past a failure, and a second letter of one event.
#[test]
fn a_projectors_failure_keeps_its_stream_alone() {
    let (projector, store) = after_account_1_fails(How::Bug);
    let account = cover("account", 1);
    let letter = one_letter(&store);
    assert_letter(
        &letter,
        ("summary", &account, 0),
        &reason(
            "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR",
            &[("cause", "toy-view-down")],
        ),
    );
    assert_eq!(letter.failures, 2, "looked at with each of its events");
    assert_eq!(letter.handler_kind, crate::v1::ComponentKind::Projector);
    assert_eq!(position(&store, "summary", &account), 0);
    assert!(projector.seen_on(&account).is_empty());
    assert_eq!(projector.seen_on(&cover("account", 2)), [0, 1, 2], "flows");
}

/// C-1485, C-1487: a projector's failure that may pass is tried three times,
/// then its letter says so; the stream's next event, after a restart, has it
/// handed again, in order, and the letter ends with it. Guards a passing
/// failure given up at once, and a letter that outlives its event's handling.
#[test]
fn a_retryable_failure_is_tried_three_times_and_again_with_the_next_event() {
    let projector = Fails::on(&[cover("account", 1)], How::Retryable);
    let registry = Arc::new(with(&projector));
    let kernel = || crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &Arc::new(registry_without()), 1, 0);
    let handled = kernel()
        .handle::<Account, _>(&store, deposit(1, 5, 3), &at(20))
        .ready();
    assert!(handled.is_ok(), "the call's own answer: {handled:?}");
    let letter = one_letter(&store);
    assert_eq!((letter.event.plain_sequence(), letter.failures), (0, 3));
    assert_eq!(position(&store, "summary", &cover("account", 1)), 0);

    projector.mended();
    let next = kernel()
        .handle::<Account, _>(&store, deposit(1, 7, 4), &at(31))
        .ready();
    assert!(next.is_ok(), "the next event lands");
    assert_eq!(
        projector.seen_on(&cover("account", 1)),
        [0, 1, 2, 3],
        "the owed events, then the new one, in order"
    );
    assert_eq!(letters(&store), []);
}

/// C-1485: a projector that crashes inside angzarr-router is tried again as any
/// handler that crashes is. Guards a crash taken for a fold that fails by its
/// own error, which is never tried again: one letter for what passes by itself.
#[test]
fn a_projector_that_crashes_in_the_router_is_tried_again() {
    let calls = Arc::new(AtomicU32::new(0));
    let called = calls.clone();
    let opened_type = AccountEvent::Opened.into_any().type_url;
    let projector = ProjectorDispatch::new("summary", || ()).on_event(
        type_name(&opened_type),
        move |_, _, _| {
            assert!(called.fetch_add(1, Ordering::Relaxed) >= 2, "crashes twice");
            Ok(())
        },
    );
    let mut registry = registry_without();
    (registry.handler_projector(&["account"], projector)).unwrap();
    let store = MemoryStore::new();

    let open = command(cover("account", 1), AccountCmd::Open.into_any());

    let handled = crate::testing::Attended::new(Kernel::new(Settings::new(registry)))
        .handle::<Account, _>(&store, open.id(1), &at(10))
        .ready();

    assert!(handled.is_ok(), "{handled:?}");
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    assert_eq!(position(&store, "summary", &cover("account", 1)), 1);
    assert_eq!(letters(&store), []);
}

/// C-1485, C-2256, C-1138: a projector inside angzarr-router that answers
/// UNAVAILABLE is tried as often as the settings say, three times where they
/// say nothing, and its letter gives its own reason. Guards that answer taken
/// for a fold with a bug, which is never tried again: one letter for each blink
/// of the projector's database.
#[test]
fn a_projector_that_answers_unavailable_in_the_router_is_tried_as_set() {
    let five = OnRetryable {
        max_retries: 4,
        ..OnRetryable::default()
    };
    for (tries, times) in [(OnRetryable::default(), 3), (five, 5)] {
        let calls = Arc::new(AtomicU32::new(0));
        let called = calls.clone();
        let opened_type = AccountEvent::Opened.into_any().type_url;
        let projector = ProjectorDispatch::new("summary", || ()).on_event(
            type_name(&opened_type),
            move |_, _, _| {
                called.fetch_add(1, Ordering::Relaxed);
                let away = RetryableStatus::Unavailable;
                Err(CodedError::retryable_bug(away, "toy-view-away", []).into())
            },
        );
        let mut registry = registry_without();
        (registry.handler_projector(&["account"], projector)).unwrap();
        let store = MemoryStore::new();
        let settings = Settings::new(registry).on_retryable(tries);
        let open = command(cover("account", 1), AccountCmd::Open.into_any());
        let handled = crate::testing::Attended::new(Kernel::new(settings))
            .handle::<Account, _>(&store, open.id(1), &at(10))
            .ready();
        assert!(handled.is_ok(), "{handled:?}");
        assert_eq!(calls.load(Ordering::Relaxed), times);
        let letter = one_letter(&store);
        assert_eq!(letter.failures, times);
        let why = [("cause", "toy-view-away")];
        assert_letter(
            &letter,
            ("summary", &cover("account", 1), 0),
            &reason("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR", &why),
        );
    }
}

/// Why: a SIMPLE call has its named projector handle all the stream owes it,
/// so a failed event is tried again there as with any next event: handled,
/// its letter ends and the call has its projection. Guards a projector that
/// was mended and is still kept from the call.
#[test]
fn a_simple_call_tries_its_named_projectors_failed_event_again() {
    let (projector, store) = after_account_1_fails(How::Bug);
    projector.mended();
    let registry = Arc::new(with(&projector));
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry)));
    let named = ["summary".to_string()];
    let answered = kernel
        .handle_sync(&store, deposit(1, 7, 5), &named, &at(23))
        .ready();
    assert!(answered.is_ok(), "{answered:?}");
    let account = cover("account", 1);
    assert_eq!(projector.seen_on(&account), [0, 1, 2, 3, 4]);
    assert_eq!(position(&store, "summary", &account), 5);
    assert_eq!(letters(&store), []);
}
