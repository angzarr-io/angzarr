//! The fixture's own proof: a call through it returns with every
//! reaction run, as an App given no bus runs them (decision 14.171).

use super::*;
use crate::testing::{MemoryStore, Samples};
use crate::toys::prelude::*;
use crate::toys::{command, cover, Account, AccountCmd, Bookkeeping, Edit as _};
use crate::{Payload as _, Registry};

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
    let (store, registry) = (MemoryStore::new(), bookkeeping());
    let driven = Driven::new(Kernel::new(&registry));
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

impl crate::angzarr_router::router::ProjectorHandler for Flaky {
    fn name(&self) -> &str {
        "flaky"
    }

    async fn dispatch(
        &self,
        _: &crate::angzarr_router::cpb::ProjectRequest,
    ) -> Result<crate::angzarr_router::cpb::ProjectResponse, crate::angzarr_router::error::CodedError>
    {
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
    let waits = Waits::default();
    let retry = crate::OnRetryable {
        max_retries: 3,
        ..crate::OnRetryable::default()
    };
    let kernel = Kernel::new(&registry).on_retryable(retry).time_with(&waits);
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
    let (waits, log) = (Waits::default(), crate::MemoryDeadLetters::new());
    let kernel = Kernel::new(&registry)
        .log_with(&log)
        .on_retryable(crate::toys::no_retries())
        .time_with(&waits);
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
