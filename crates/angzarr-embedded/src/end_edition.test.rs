//! `EndEdition` through the kernel (angzarr-project
//! `docs/design/edition-meta-events.md` §4 and §5; the owner's ruling Q5,
//! 2026-12-09): every stream forked in the edition gets one
//! `EditionEnded`, idempotently per stream, all or retry; main is never
//! touched and nothing is removed.

use crate::Settings;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use crate::v1::EditionSummary;
use angzarr_ports::{is_ended, Cause, Editions, StoreError};

use crate::angzarr_router::error::Code;
use crate::toys::prelude::*;
use crate::toys::{at, cover, cover_in, fork};
use crate::v1::{EventMeta, Sequence};
use crate::{Kernel, KernelError, OnRetryable, Time};

/// An edition store that fails its first `failing` `end_edition` calls
/// with `error`, then ends as `inner` does: a store down for now, or a
/// race lost to another write.
struct Flaky {
    inner: MemoryStore,
    failing: u32,
    error: StoreError,
    calls: AtomicU32,
}

impl Editions for Flaky {
    async fn list_editions(&self) -> Result<Vec<EditionSummary>, StoreError> {
        self.inner.list_editions().await
    }

    async fn end_edition(&self, name: &str, meta: &EventMeta) -> Result<u64, StoreError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call <= self.failing {
            return Err(self.error.clone());
        }
        self.inner.end_edition(name, meta).await
    }
}

/// Waits that complete at once, kept.
#[derive(Default)]
struct Waits(Mutex<Vec<Duration>>);

impl Time for Waits {
    fn sleep(
        &self,
        backoff: Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        self.0.lock().unwrap().push(backoff);
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::EPOCH
    }
}

/// A store holding account streams 1 and 2 forked in "what-if", and
/// stream 3 forked in "other", each with a main event before its fork.
fn forked() -> MemoryStore {
    let store = MemoryStore::new();
    for (n, edition) in [(1, "what-if"), (2, "what-if"), (3, "other")] {
        let main = cover("account", n);
        let page = crate::toys::fork_page(0);
        let event = crate::v1::EventPage {
            body: Some(crate::v1::event_page::Body::Event(crate::Any::default())),
            ..page
        };
        let write = Write::append(
            &main.aggregate,
            sref(&main),
            0,
            std::slice::from_ref(&event),
        );
        store.write(write).ready().unwrap();
        fork(&store, &cover_in("account", n, edition));
    }
    store
}

/// Whether `stream`'s last page is its `EditionEnded`.
fn ended(store: &MemoryStore, stream: &crate::v1::Cover) -> bool {
    pages(store, stream).last().is_some_and(is_ended)
}

/// EndEdition ends every stream forked in the edition, and only those,
/// with the instant of the call: an edition is append-only, never
/// deleted (decision 14.129), and main is never written.
#[test]
fn ending_an_edition_ends_each_of_its_streams_and_touches_nothing_else() {
    let store = forked();
    let registry = Arc::new(crate::toys::registry());
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let sampled = at(7);
    let ended_now = kernel.end_edition(&store, "what-if", &sampled).ready();
    assert_eq!(ended_now.unwrap(), 2);
    for n in [1, 2] {
        let stream = cover_in("account", n, "what-if");
        assert!(ended(&store, &stream), "stream {n} ended");
        let last = pages(&store, &stream).pop().unwrap();
        let meta = last.meta.unwrap_or_default();
        assert_eq!(meta.recorded_at, Some(sampled.now), "stamped at the call");
        assert_eq!(last.sequence, Some(Sequence::at(2)), "after its fork");
    }
    assert!(!ended(&store, &cover_in("account", 3, "other")));
    for n in [1, 2, 3] {
        assert_eq!(pages(&store, &cover("account", n)).len(), 1, "main {n}");
    }
}

/// Ending an edition again ends nothing more and answers OK: per stream it
/// is idempotent, so the caller of an all-or-retry call may always call
/// again.
#[test]
fn ending_an_ended_edition_again_is_answered_ok_writing_nothing() {
    let store = forked();
    let registry = Arc::new(crate::toys::registry());
    let kernel = Kernel::new(Settings::new(registry.clone()));
    kernel
        .end_edition(&store, "what-if", &at(7))
        .ready()
        .unwrap();
    let before = pages(&store, &cover_in("account", 1, "what-if"));
    let again = kernel.end_edition(&store, "what-if", &at(8)).ready();
    assert_eq!(again.unwrap(), 0);
    assert_eq!(pages(&store, &cover_in("account", 1, "what-if")), before);
}

/// A name is required (main is unnamed and never ends), and an edition no
/// stream is forked in is unknown: each answered at once, nothing written,
/// since no retry changes it.
#[test]
fn an_empty_or_unknown_edition_is_refused_at_once() {
    let store = forked();
    let registry = Arc::new(crate::toys::registry());
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let empty = kernel.end_edition(&store, "", &at(7)).ready();
    assert!(
        matches!(
            empty,
            Err(KernelError::Store(StoreError::EditionNameRequired))
        ),
        "{empty:?}"
    );
    let unknown = kernel.end_edition(&store, "never", &at(7)).ready();
    assert!(
        matches!(&unknown, Err(KernelError::Store(StoreError::EditionNotFound { name })) if name == "never"),
        "{unknown:?}"
    );
    assert!(!ended(&store, &cover_in("account", 1, "what-if")));
}

/// A store failure a retry could change is retried within the call, after
/// the kernel's backoff: EndEdition answers OK only once every stream is
/// ended (all or retry).
#[test]
fn a_retryable_failure_is_retried_within_the_call() {
    let inner = forked();
    let store = Flaky {
        inner: inner.clone(),
        failing: 2,
        error: StoreError::transient(Cause::new("toy-down", [])),
        calls: AtomicU32::new(0),
    };
    let registry = Arc::new(crate::toys::registry());
    let waits = Arc::new(Waits::default());
    let kernel = Kernel::new(Settings::new(registry.clone()).time_with(waits.clone()));
    let ended_now = kernel.end_edition(&store, "what-if", &at(7)).ready();
    assert_eq!(ended_now.unwrap(), 2);
    assert_eq!(store.calls.load(Ordering::SeqCst), 3);
    let retry = OnRetryable::default();
    assert_eq!(
        *waits.0.lock().unwrap(),
        vec![retry.backoff.delay(0, 0.0), retry.backoff.delay(1, 0.0)]
    );
    assert!(ended(&inner, &cover_in("account", 1, "what-if")));
}

/// At the retry cap the call answers the store's last failure, and the
/// caller calls again: nothing it ended is undone.
#[test]
fn at_the_retry_cap_the_store_failure_is_answered() {
    let inner = forked();
    let down = StoreError::transient(Cause::new("toy-down", []));
    let store = Flaky {
        inner,
        failing: u32::MAX,
        error: down.clone(),
        calls: AtomicU32::new(0),
    };
    let registry = Arc::new(crate::toys::registry());
    let waits = Arc::new(Waits::default());
    let retry = OnRetryable {
        max_retries: 2,
        ..OnRetryable::default()
    };
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .time_with(waits.clone())
            .on_retryable(retry),
    );
    let failed = kernel.end_edition(&store, "what-if", &at(7)).ready();
    assert!(
        matches!(failed, Err(KernelError::Store(ref e)) if *e == down),
        "{failed:?}"
    );
    assert_eq!(
        store.calls.load(Ordering::SeqCst),
        3,
        "the first call and 2 retries"
    );
}

/// A retryable failure other than the store's unavailability (a race lost
/// to another write: the store's conflict, or a position another instance
/// moved) at every call to the retry cap is answered as any stream left
/// unended is (edition-meta-events.md §4 and §5; C-1064): UNAVAILABLE
/// `ANGZARR_REASON_STORE_UNAVAILABLE`, the store's last failure its
/// `cause`, the caller calling again. Guards the failure mode of the race
/// passed through as the store's own error, answered ABORTED, a status
/// EndEdition never answers.
#[test]
fn a_race_lost_at_the_retry_cap_is_answered_unavailable() {
    let stream = Box::new(cover_in("account", 1, "what-if"));
    let lost = [
        StoreError::Conflict {
            stream: stream.clone(),
            expected: 2,
            actual: 3,
        },
        StoreError::PositionMoved {
            handler: "toy".to_string(),
            stream,
            expected: 2,
            actual: 3,
        },
    ];
    for race in lost {
        let store = Flaky {
            inner: forked(),
            failing: u32::MAX,
            error: race.clone(),
            calls: AtomicU32::new(0),
        };
        let registry = Arc::new(crate::toys::registry());
        let retry = OnRetryable {
            max_retries: 2,
            ..OnRetryable::default()
        };
        let waits = Arc::new(Waits::default());
        let kernel = Kernel::new(
            Settings::new(registry.clone())
                .time_with(waits.clone())
                .on_retryable(retry),
        );
        let failed = kernel.end_edition(&store, "what-if", &at(7)).ready();
        assert_eq!(store.calls.load(Ordering::SeqCst), 3, "retried: {race:?}");
        let error = failed.expect_err("a stream left unended");
        let answered =
            (error.as_coded()).unwrap_or_else(|| panic!("answered under a spec key: {error:?}"));
        assert_eq!(answered.code, Code::Unavailable, "{error:?}");
        assert_eq!(
            answered.key, "ANGZARR_REASON_STORE_UNAVAILABLE",
            "{error:?}"
        );
        assert_eq!(
            answered.args.get("cause").map(String::as_str),
            Some(race.code()),
            "the race its cause: {answered:?}"
        );
    }
}
