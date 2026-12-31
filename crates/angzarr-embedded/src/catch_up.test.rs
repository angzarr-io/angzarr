//! The triggered catch-up on the kernel
//! (decision 14.166): what it answers, and what it refuses, before the
//! conformance scenarios (catch_up.feature) run them through a host.

use crate::testing::Attended;
use crate::Settings;
use angzarr_ports::memory::MemoryStore;
use angzarr_proto_transport_distributed::v1::CatchUpBehind;
use coded_diagnostic::Diagnostic as _;
use std::sync::Arc;

use crate::toys::prelude::*;
use crate::toys::{cover, opened, registry, Bookkeeping};
use crate::toys::{every_behind, seq, CatchUpOutcome, Scope};
use crate::toys::{position, Declares as _, Unlucky};
use crate::{CatchUpError, Kernel, Registry};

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

/// A catch-up of everything behind hands each stream behind, one from its
/// start where the handler has no position on it and one from where the
/// handler is, and leaves out a stream it is level with. Guards one that
/// hands every stream, or reads a missing position as level.
#[test]
fn everything_behind_is_caught_up_and_the_level_ones_are_left_out() {
    let (registry, store) = behind_on_two();
    crate::testing::mark(
        &store,
        "bookkeeping",
        crate::toys::sref(&cover("account", 2)),
        1,
    )
    .ready()
    .unwrap();
    let kernel = Attended::new(Kernel::new(Settings::new(registry.clone())));
    let caught = (kernel.catch_up(&store, "bookkeeping", every_behind())).ready();
    let answered: Vec<_> = (caught.unwrap().into_iter())
        .map(|c| (c.cover.clone(), c.from_position, c.position, c.outcome()))
        .collect();
    let caught_up = CatchUpOutcome::CaughtUp;
    assert_eq!(
        answered,
        [
            (Some(cover("account", 1)), None, seq(2), caught_up),
            (Some(cover("account", 2)), seq(1), seq(2), caught_up)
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
    let kernel = Attended::new(Kernel::new(Settings::new(registry.clone())));
    let one = Scope::Stream(cover("account", 1));
    let caught = (kernel.catch_up(&store, "bookkeeping", one.clone())).ready();
    let answered: Vec<_> = (caught.unwrap().into_iter())
        .map(|c| (c.from_position, c.position, c.outcome(), c.done, c.total))
        .collect();
    assert_eq!(answered, [(None, seq(2), CatchUpOutcome::CaughtUp, 1, 1)]);
    assert_eq!(position(&store, "bookkeeping", &cover("account", 2)), 0);
    let again = (kernel.catch_up(&store, "bookkeeping", one)).ready();
    let outcomes: Vec<_> = again.unwrap().iter().map(|c| c.outcome()).collect();
    assert_eq!(outcomes, [CatchUpOutcome::Level]);
}

/// A failure partway keeps its stream alone: it answers held, at the
/// failure, its letter kept, and the next stream is caught up. Guards a
/// catch-up that ends at the first stream that fails.
#[test]
fn a_stream_held_partway_leaves_the_next_to_be_caught_up() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 13);
    opened(&store, &plain, 2, 5);
    let kernel = Attended::new(Kernel::new(Settings::new(registry.clone())));
    let behind = every_behind();
    let caught = (kernel.catch_up(&store, "unlucky", behind)).ready();
    let answered: Vec<_> = (caught.unwrap().into_iter())
        .map(|c| (c.cover.clone(), c.position, c.outcome(), c.done, c.total))
        .collect();
    assert_eq!(
        answered,
        [
            (
                Some(cover("account", 1)),
                seq(1),
                CatchUpOutcome::Failed,
                1,
                2
            ),
            (
                Some(cover("account", 2)),
                seq(2),
                CatchUpOutcome::CaughtUp,
                2,
                2
            )
        ]
    );
    crate::toys::one_letter(&store);
}

/// What it cannot answer is refused under its key, nothing handed: a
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
    // No edition is known: its real history must not be handed for a trial's.
    let trial = crate::v1::Cover {
        edition: Some("what-if".to_string()),
        ..cover("account", 1)
    };
    let asked = |component, scope| (kernel.catch_up(&store, component, scope).ready()).err();
    let ledgers = Scope::Behind(CatchUpBehind {
        aggregate: Some("ledger".to_string()),
    });
    let refused = [
        asked("shipping", every_behind()),
        asked("account", every_behind()),
        asked("bookkeeping", ledgers),
        asked("bookkeeping", Scope::Stream(short)),
        asked("bookkeeping", Scope::Stream(trial)),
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
            Some("ANGZARR_REASON_CATCH_UP_REQUEST_INVALID".to_string()),
        ]
    );
    assert_eq!(
        refused[3],
        Some(CatchUpError::RequestInvalid {
            field: "stream.root"
        })
    );
    assert_eq!(
        refused[4],
        Some(CatchUpError::RequestInvalid {
            field: "stream.edition"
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
            InvalidArgument,
            InvalidArgument
        ]
    );
    let unavailable = CatchUpError::StoreUnavailable {
        cause: crate::StoreError::DeleteNotEnabled,
    };
    assert_eq!(
        unavailable.status(),
        angzarr_router::error::Code::Unavailable
    );
    assert_eq!(position(&store, "bookkeeping", &cover("account", 1)), 0);
}

/// Why (ruling 421): a handler owes the mark that a delete left as it owes any
/// event, one that never read the stream too, and no later event brings it:
/// "every stream it is behind on" names a deleted one, though a listing of
/// streams leaves it out (C-1220).
#[cfg(feature = "delete")]
#[test]
fn a_deleted_stream_is_among_those_a_handler_is_behind_on() {
    use angzarr_ports::Delete as _;
    let (registry, store) = behind_on_two();
    let deleted = cover("account", 1);
    store
        .delete(crate::toys::sref(&deleted), 2, &Default::default(), &[])
        .ready()
        .unwrap();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let behind = kernel.behind(&store, "bookkeeping", None).ready().unwrap();
    assert_eq!(behind, [deleted, cover("account", 2)]);
}

/// Why (ruling 421): a delete is an event of its stream, and a policy whose
/// author wrote nothing for one fails on it, on a catch-up as on a commit.
/// Passed over in silence, what the deleted stream led to would stay, and
/// nobody would be told.
#[cfg(feature = "delete")]
#[test]
fn a_delete_nothing_is_written_for_fails_its_policys_catch_up() {
    use angzarr_ports::{Delete as _, ListStreams as _};
    let (registry, store) = behind_on_two();
    let ledgers = || store.list_streams(Some("ledger")).ready().unwrap();
    let before = ledgers();
    let account = cover("account", 1);
    crate::testing::mark(&store, "bookkeeping", crate::toys::sref(&account), 2)
        .ready()
        .unwrap();
    store
        .delete(crate::toys::sref(&account), 2, &Default::default(), &[])
        .ready()
        .unwrap();
    let kernel = Attended::new(Kernel::new(Settings::new(registry.clone())));
    let scope = Scope::Stream(account.clone());
    let caught = (kernel.catch_up(&store, "bookkeeping", scope)).ready();
    let caught = caught.unwrap();
    assert_eq!(
        (caught[0].outcome(), caught[0].position),
        (CatchUpOutcome::Failed, seq(2))
    );
    assert_eq!(position(&store, "bookkeeping", &account), 2);
    assert_eq!(ledgers(), before, "it sent nothing");
    let letter = crate::toys::one_letter(&store);
    assert_eq!(letter.event.plain_sequence(), 2);
    let code = crate::toys::last_code(&letter);
    assert_eq!(code, "angzarr-router-answer-unwritten");
}

/// A store whose streams and positions are lost for good, or damaged.
struct Broken(fn() -> crate::StoreError);

impl angzarr_ports::EventRead for Broken {
    async fn read(
        &self,
        _stream: crate::StreamRef<'_>,
        _from: u64,
        _to: Option<u64>,
    ) -> Result<angzarr_ports::Slice, crate::StoreError> {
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

impl angzarr_ports::DeadLetterStore for Broken {
    async fn letters(
        &self,
        _handler: Option<&str>,
        _stream: Option<crate::StreamRef<'_>>,
        _after: Option<crate::LetterId>,
        _limit: usize,
    ) -> Result<Vec<crate::Letter>, crate::StoreError> {
        Err((self.0)())
    }

    async fn letters_given_again(
        &self,
        _handler: Option<&str>,
        _stream: Option<crate::StreamRef<'_>>,
        _after: Option<crate::LetterId>,
        _limit: usize,
    ) -> Result<Vec<crate::Letter>, crate::StoreError> {
        Err((self.0)())
    }

    async fn give_again(
        &self,
        _id: crate::LetterId,
        _at: crate::Timestamp,
    ) -> Result<bool, crate::StoreError> {
        Err((self.0)())
    }

    async fn discard(
        &self,
        _id: crate::LetterId,
        _forgets: bool,
    ) -> Result<bool, crate::StoreError> {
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
        let refused = kernel.behind(&broken, "bookkeeping", None);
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
