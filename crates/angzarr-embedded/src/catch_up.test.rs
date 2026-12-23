//! The behind diagnostic and the triggered catch-up on the kernel
//! (decision 14.166): what each answers, and what each refuses, before the
//! conformance scenarios (catch_up.feature) run them through a host.

use crate::Settings;
use angzarr_ports::memory::MemoryStore;
use coded_diagnostic::Diagnostic as _;
use std::sync::Arc;

use crate::toys::prelude::*;
use crate::toys::{at, cover, opened, registry, Bookkeeping};
use crate::toys::{every_behind, seq, CatchUpOutcome, Scope};
use crate::toys::{position, Declares as _, Unlucky};
use crate::{CatchUpError, Kernel, MemoryDeadLetters, OnHandlerFailure, Registry};

/// `bookkeeping` registered over accounts 1 and 2 (an opening and a
/// deposit each) that it has never been handed, and account 3 it is level
/// with.
fn behind_on_two() -> (Arc<Registry>, MemoryStore) {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let store = MemoryStore::new();
    for n in 1..=3 {
        opened(&store, &plain, n, 5);
    }
    let registry = Arc::new(registry);
    crate::toys::caught_up(&store, &registry, &cover("account", 3));
    (registry, store)
}

/// The diagnostic answers each stream behind, with no position where the
/// handler holds none, its head and how far behind, and leaves out a
/// stream it is level with. Guards a diagnostic that answers every
/// stream, or reads a position as 0 where none is kept.
#[test]
fn the_diagnostic_answers_the_streams_behind_and_omits_the_level_ones() {
    let (registry, store) = behind_on_two();
    crate::testing::mark(
        &store,
        "bookkeeping",
        crate::toys::sref(&cover("account", 2)),
        1,
    )
    .ready()
    .unwrap();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let behind = (kernel.behind_streams(&store, "bookkeeping", None)).ready();
    let answered: Vec<_> = (behind.unwrap().iter())
        .map(|b| (b.cover.clone(), b.position, b.next_sequence, b.behind))
        .collect();
    assert_eq!(
        answered,
        [
            (Some(cover("account", 1)), None, seq(2), 2),
            (Some(cover("account", 2)), seq(1), seq(2), 1)
        ]
    );
}

/// A catch-up of one named stream hands that stream alone, up to its
/// head, and answers it caught up, 1 of 1; asked again it answers level.
/// Guards a named catch-up that runs every stream, or answers a stream
/// with nothing owed as caught up.
#[test]
fn a_named_stream_is_caught_up_alone_then_level() {
    let (registry, store) = behind_on_two();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let one = Scope::Stream(cover("account", 1));
    let caught = (kernel.catch_up(&store, "bookkeeping", one.clone(), &at(30))).ready();
    let answered: Vec<_> = (caught.unwrap().into_iter())
        .map(|c| (c.from_position, c.position, c.outcome(), c.done, c.total))
        .collect();
    assert_eq!(answered, [(None, seq(2), CatchUpOutcome::CaughtUp, 1, 1)]);
    assert_eq!(position(&store, "bookkeeping", &cover("account", 2)), 0);
    let again = (kernel.catch_up(&store, "bookkeeping", one, &at(31))).ready();
    let outcomes: Vec<_> = again.unwrap().iter().map(|c| c.outcome()).collect();
    assert_eq!(outcomes, [CatchUpOutcome::Level]);
}

/// Under HALT a failure partway halts the handler: its stream answers
/// halted, at the failure, one letter written, and the call ends there,
/// the next stream left behind. Guards a halted handler handed the rest
/// of a catch-up.
#[test]
fn a_halt_partway_ends_the_call() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 13);
    opened(&store, &plain, 2, 5);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Halt),
    );
    let behind = every_behind();
    let caught = (kernel.catch_up(&store, "unlucky", behind, &at(30))).ready();
    let answered: Vec<_> = (caught.unwrap().into_iter())
        .map(|c| (c.cover.clone(), c.position, c.outcome(), c.done, c.total))
        .collect();
    assert_eq!(
        answered,
        [(
            Some(cover("account", 1)),
            seq(1),
            CatchUpOutcome::Halted,
            1,
            2
        )]
    );
    assert_eq!(log.letters().len(), 1);
    assert_eq!(position(&store, "unlucky", &cover("account", 2)), 0);
}

/// What neither can answer is refused under its key, nothing handed: a
/// component the runtime does not run, an aggregate, an aggregate the
/// handler does not read, and a stream whose root is not 16 bytes.
/// Guards a refusal answered as an empty catch-up.
#[test]
fn what_cannot_be_answered_is_refused_under_its_key() {
    let (registry, store) = behind_on_two();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let short = crate::v1::Cover {
        root: Some(crate::v1::Uuid {
            value: vec![1, 2].into(),
        }),
        ..cover("account", 1)
    };
    let refused = [
        kernel
            .behind_streams(&store, "shipping", None)
            .ready()
            .err(),
        kernel.behind_streams(&store, "account", None).ready().err(),
        (kernel.behind_streams(&store, "bookkeeping", Some("ledger")))
            .ready()
            .err(),
        (kernel.catch_up(&store, "bookkeeping", Scope::Stream(short), &at(30)))
            .ready()
            .err(),
    ];
    let codes: Vec<_> = (refused.iter())
        .map(|e| e.as_ref().map(|e| e.code().to_string()))
        .collect();
    assert_eq!(
        codes,
        [
            Some("ANGZARR_REASON_COMPONENT_NOT_FOUND".to_string()),
            Some("ANGZARR_REASON_COMPONENT_NOT_EVENT_HANDLER".to_string()),
            Some("ANGZARR_REASON_CATCH_UP_SCOPE_UNREAD".to_string()),
            Some("ANGZARR_REASON_CATCH_UP_REQUEST_INVALID".to_string()),
        ]
    );
    assert_eq!(
        refused[3],
        Some(CatchUpError::RequestInvalid {
            field: "stream.root"
        })
    );
    // Each key is answered under the status the spec pairs it with.
    let statuses: Vec<_> = refused.iter().flatten().map(CatchUpError::status).collect();
    use angzarr_router::error::Code::{FailedPrecondition, InvalidArgument, NotFound};
    assert_eq!(
        statuses,
        [
            NotFound,
            FailedPrecondition,
            FailedPrecondition,
            InvalidArgument
        ]
    );
    let unavailable = CatchUpError::StoreUnavailable {
        cause: crate::StoreError::PurgeNotEnabled,
    };
    assert_eq!(
        unavailable.status(),
        angzarr_router::error::Code::Unavailable
    );
    assert_eq!(position(&store, "bookkeeping", &cover("account", 1)), 0);
}

/// A policy's catch-up of a stream purged since it last ran moves its
/// position past the tombstone, alone, with no event after it, and never
/// calls the policy for it. Guards a tombstone left owed for ever on a
/// destroyed stream (no event follows one to carry the mark), and a
/// policy called for a tombstone.
#[cfg(feature = "purge")]
#[test]
fn a_purged_streams_tombstone_is_passed_alone() {
    use angzarr_ports::{ListStreams as _, Purge as _};
    let (registry, store) = behind_on_two();
    let ledgers = || store.list_streams(Some("ledger")).ready().unwrap();
    let before = ledgers();
    let account = cover("account", 1);
    crate::testing::mark(&store, "bookkeeping", crate::toys::sref(&account), 2)
        .ready()
        .unwrap();
    store.purge(crate::toys::sref(&account), 2).ready().unwrap();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let scope = Scope::Stream(account.clone());
    let caught = (kernel.catch_up(&store, "bookkeeping", scope, &at(31))).ready();
    let caught = caught.unwrap();
    assert_eq!(
        (caught[0].outcome(), caught[0].position),
        (CatchUpOutcome::CaughtUp, seq(3))
    );
    assert_eq!(position(&store, "bookkeeping", &account), 3);
    assert_eq!(ledgers(), before, "not called for it");
}

/// A store whose listing and positions are lost for good, or damaged.
struct Broken(fn() -> crate::StoreError);

impl angzarr_ports::ListStreams for Broken {
    async fn list_streams(
        &self,
        _aggregate: Option<&str>,
    ) -> Result<Vec<(crate::v1::Cover, u64)>, crate::StoreError> {
        Err((self.0)())
    }
}

// The diagnostic reads the store's identity only for a projector keeping
// its own position (decision 14.172); this store fails every call.
impl angzarr_ports::EventStore for Broken {
    async fn write(
        &self,
        _write: angzarr_ports::Write<'_>,
    ) -> Result<angzarr_ports::Written, crate::StoreError> {
        Err((self.0)())
    }

    async fn read(
        &self,
        _stream: angzarr_ports::StreamRef<'_>,
        _from: u64,
        _to: Option<u64>,
    ) -> Result<angzarr_ports::Slice, crate::StoreError> {
        Err((self.0)())
    }

    async fn find_command(
        &self,
        _stream: angzarr_ports::StreamRef<'_>,
        _command_id: angzarr_ports::Uuid,
    ) -> Result<Vec<crate::v1::EventPage>, crate::StoreError> {
        Err((self.0)())
    }

    async fn probe(&self) -> Result<(), crate::StoreError> {
        Err((self.0)())
    }

    async fn covers(&self, _aggregate: &str) -> Result<Vec<crate::v1::Cover>, crate::StoreError> {
        Err((self.0)())
    }
}

impl angzarr_ports::Processed for Broken {
    async fn processed(
        &self,
        _handler: &str,
    ) -> Result<Vec<(crate::v1::Cover, u64)>, crate::StoreError> {
        Err((self.0)())
    }
}

fn disk() -> angzarr_ports::Cause {
    angzarr_ports::Cause::new(
        "angzarr-store-sqlite-unavailable",
        [(
            "ext_err_txt",
            angzarr_ports::Arg::Str("disk I/O error".into()),
        )],
    )
}

/// A store lost for good is answered under STORE_LOST, and a damaged one
/// under STORE_DAMAGED, each under the status the spec pairs it with, as
/// every other call answers them; only a store that did not answer is
/// STORE_UNAVAILABLE. Guards an operator told to send again what only a
/// restart, or a repair, mends.
#[test]
fn a_lost_or_damaged_store_is_answered_under_its_own_key() {
    use angzarr_router::error::Code::{DataLoss, Unavailable};
    let (registry, _store) = behind_on_two();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let answered = |broken: Broken| {
        let refused = kernel.behind_streams(&broken, "bookkeeping", None);
        let refused = refused.ready().unwrap_err();
        (refused.code().to_string(), refused.status())
    };
    let lost = answered(Broken(|| crate::StoreError::Lost { cause: disk() }));
    let damaged = answered(Broken(|| crate::StoreError::Damaged { cause: disk() }));
    let unanswered = answered(Broken(|| crate::StoreError::transient(disk())));
    assert_eq!(
        [lost, damaged, unanswered],
        [
            ("ANGZARR_REASON_STORE_LOST".to_string(), Unavailable),
            ("ANGZARR_REASON_STORE_DAMAGED".to_string(), DataLoss),
            ("ANGZARR_REASON_STORE_UNAVAILABLE".to_string(), Unavailable),
        ]
    );
}

/// Why (silent-error audit F2): a catch-up drives the handler under the
/// store's identity, and a failed read of it was taken as "no identity",
/// so a self-positioned projector was asked under none. It is the store's
/// failure, answered as `handler_at` answers the same read:
/// `StoreUnavailable`, nothing handed.
#[test]
fn a_failed_read_of_the_stores_identity_fails_the_catch_up() {
    let (registry, store) = behind_on_two();
    let faulty = angzarr_ports::faulty::FaultyStore::new(store.clone());
    faulty.fail_identity(1);
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let one = Scope::Stream(cover("account", 1));
    let caught = (kernel.catch_up(&faulty, "bookkeeping", one, &at(30))).ready();

    let failed = caught.expect_err("the identity could not be read");
    assert!(
        matches!(failed, CatchUpError::StoreUnavailable { .. }),
        "{failed:?}"
    );
    assert_eq!(position(&store, "bookkeeping", &cover("account", 1)), 0);
}
