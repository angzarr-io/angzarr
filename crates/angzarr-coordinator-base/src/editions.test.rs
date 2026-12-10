use std::collections::VecDeque;
use std::future::Future;
use std::sync::Mutex;

use angzarr_ports::{Arg, BoxFuture, Cause, MaybeSend, StoreError};
use angzarr_proto::v1::{Cover, EditionSummary, Uuid};

use super::*;
use crate::support::block_on;
use crate::Code;

/// An `Editions` whose `end_edition` answers what the test scripted, in
/// order, and remembers the meta of every call.
struct Scripted {
    answers: Mutex<VecDeque<Result<u64, StoreError>>>,
    calls: Mutex<Vec<(String, EventMeta)>>,
}

impl Scripted {
    fn answering(answers: impl IntoIterator<Item = Result<u64, StoreError>>) -> Scripted {
        Scripted {
            answers: Mutex::new(answers.into_iter().collect()),
            calls: Mutex::new(Vec::new()),
        }
    }

    fn calls(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
}

impl Editions for Scripted {
    fn list_editions(
        &self,
    ) -> impl Future<Output = Result<Vec<EditionSummary>, StoreError>> + MaybeSend {
        std::future::ready(Ok(Vec::new()))
    }

    fn end_edition(
        &self,
        name: &str,
        meta: &EventMeta,
    ) -> impl Future<Output = Result<u64, StoreError>> + MaybeSend {
        self.calls
            .lock()
            .unwrap()
            .push((name.to_string(), meta.clone()));
        let answer = self
            .answers
            .lock()
            .unwrap()
            .pop_front()
            .expect("a call scripted");
        std::future::ready(answer)
    }
}

/// A timer that never waits, drawing no jitter: every wait recorded.
#[derive(Default)]
struct Timer {
    waited: Mutex<Vec<Duration>>,
}

impl Wait for Timer {
    fn wait(&self, backoff: Duration) -> BoxFuture<'_, ()> {
        self.waited.lock().unwrap().push(backoff);
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.0
    }
}

fn backoff() -> Backoff {
    Backoff {
        attempts: 3,
        first: Duration::from_millis(10),
        jitter: 0.0,
    }
}

fn meta() -> EventMeta {
    EventMeta {
        rules_version: "r1".to_string(),
        ..EventMeta::default()
    }
}

fn down() -> StoreError {
    StoreError::Unavailable(Cause::new(
        "angzarr-store-sqlite-io",
        [("errno", Arg::Uint(5))],
    ))
}

fn conflict() -> StoreError {
    StoreError::conflict(
        Cover {
            aggregate: "player".to_string(),
            root: Some(Uuid::from_bytes([1; 16])),
            edition: Some("what-if".to_string()),
        },
        1,
        2,
    )
}

/// The owner's ruling Q5: EndEdition is all-or-retry. A store that fails
/// for now is called again inside the call, waiting out a doubling backoff,
/// with the same meta, and the call is OK once every stream has ended.
#[test]
fn a_store_that_fails_for_now_is_retried_inside_the_call_until_it_ends_the_edition() {
    let store = Scripted::answering([Err(down()), Err(conflict()), Ok(2)]);
    let timer = Timer::default();
    let ended = block_on(end_edition(&store, "what-if", &meta(), &timer, backoff()));
    assert_eq!(ended, Ok(2));
    let calls = store.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert!(calls
        .iter()
        .all(|call| *call == ("what-if".to_string(), meta())));
    assert_eq!(
        *timer.waited.lock().unwrap(),
        [Duration::from_millis(10), Duration::from_millis(20)]
    );
}

/// Idempotent per stream: a call when every stream has ended already is OK,
/// ending none.
#[test]
fn an_edition_already_ended_is_ok_and_ends_nothing() {
    let store = Scripted::answering([Ok(0)]);
    let ended = block_on(end_edition(
        &store,
        "what-if",
        &meta(),
        &Timer::default(),
        backoff(),
    ));
    assert_eq!(ended, Ok(0));
}

/// At the cap the call is UNAVAILABLE `ANGZARR_REASON_STORE_UNAVAILABLE`,
/// its cause the store's last failure: the caller calls again, and the
/// streams already ended are left as they are. A lost race at the cap is
/// the store failing for now too, never ABORTED: the caller has nothing to
/// re-read. The cause is the adapter's own failure for a store down (as
/// every `STORE_UNAVAILABLE` carries it), the race's code for a race.
#[test]
fn a_store_still_failing_at_the_cap_is_unavailable_and_the_caller_calls_again() {
    for (last, cause) in [
        (down(), "angzarr-store-sqlite-io"),
        (conflict(), "angzarr-ports-store-conflict"),
    ] {
        let store = Scripted::answering([Err(down()), Err(down()), Err(last.clone())]);
        let error = block_on(end_edition(
            &store,
            "what-if",
            &meta(),
            &Timer::default(),
            backoff(),
        ))
        .unwrap_err();
        assert_eq!(store.calls(), 3, "the cap counts every call");
        assert_eq!(error.code, Code::Unavailable);
        assert_eq!(error.key, "ANGZARR_REASON_STORE_UNAVAILABLE");
        assert_eq!(error.args.get("cause").map(String::as_str), Some(cause),);
    }
}

/// A refusal that a retry cannot change is answered at once, under its own
/// status: no edition name INVALID_ARGUMENT, an edition with no fork
/// NOT_FOUND.
#[test]
fn a_refusal_no_retry_changes_is_answered_at_once() {
    for (refused, code) in [
        (StoreError::EditionNameRequired, Code::InvalidArgument),
        (
            StoreError::EditionNotFound {
                name: "what-if".to_string(),
            },
            Code::NotFound,
        ),
    ] {
        let store = Scripted::answering([Err(refused.clone())]);
        let error = block_on(end_edition(
            &store,
            "what-if",
            &meta(),
            &Timer::default(),
            backoff(),
        ))
        .unwrap_err();
        assert_eq!(store.calls(), 1);
        assert_eq!(error, Coded::from(&refused));
        assert_eq!(error.code, code);
    }
}

/// At least one call, whatever the configuration says.
#[test]
fn a_cap_of_zero_still_calls_once() {
    let store = Scripted::answering([Ok(1)]);
    let none = Backoff {
        attempts: 0,
        ..backoff()
    };
    assert_eq!(
        block_on(end_edition(&store, "e", &meta(), &Timer::default(), none)),
        Ok(1)
    );
}
