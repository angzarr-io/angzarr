#[allow(unused_imports)]
use crate::toys::prelude::*;
mod dedup {
    //! Step 3: deduplication by `command_id` on the events, with its accepted
    //! costs. No claims, no fingerprints, no commands table.
    use crate::toys::prelude::*;
    use crate::v1::DeliveryOutcome;
    use crate::Settings;
    use crate::{Handled, Payload};
    use std::sync::Arc;

    use crate::toys::{
        accepted, at, command, cover, fact, handle, opened, payloads, record, registry, AccountCmd,
        AccountEvent, AccountFact, Edit,
    };

    fn deposit(n: u128, cents: i64) -> crate::v1::CommandBook {
        command(cover("account", 1), AccountCmd::Deposit(cents).into_any()).id(n)
    }

    #[test]
    fn a_retried_command_is_a_duplicate_answered_with_its_events() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 100);

        let first = accepted(
            handle::<crate::toys::Account>(&store, &registry, deposit(3, 25), at(20)).unwrap(),
        );
        assert_eq!(first.delivery(), DeliveryOutcome::Applied);
        let retry = accepted(
            handle::<crate::toys::Account>(&store, &registry, deposit(3, 25), at(21)).unwrap(),
        );
        assert_eq!(retry.delivery(), DeliveryOutcome::Duplicate);
        assert!(matches!(retry, Handled::Duplicate(..)));
        assert_eq!(
            retry.books(),
            first.books(),
            "the first delivery's events, re-read"
        );
        assert_eq!(
            payloads::<AccountEvent>(&retry.books()),
            [AccountEvent::Deposited(25)]
        );
        let page = &retry.books()[0].pages[0];
        assert_eq!(
            page.meta.as_ref().unwrap().recorded_at.unwrap().seconds,
            20,
            "nothing re-stamped"
        );
    }

    #[test]
    fn a_zero_event_decision_is_decided_again() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 0);

        // A sweep of an empty account withdraws nothing: applied, no events.
        let sweep = || command(cover("account", 1), AccountCmd::Sweep.into_any()).id(7);
        let first =
            accepted(handle::<crate::toys::Account>(&store, &registry, sweep(), at(20)).unwrap());
        assert_eq!(first.delivery(), DeliveryOutcome::Applied);
        assert!(payloads::<AccountEvent>(&first.books()).is_empty());

        // Money arrives; the same sweep is redelivered.
        let payment = fact(
            cover("account", 1),
            AccountFact::PaymentReceived(50).into_any(),
            "pi_1",
        );
        record::<crate::toys::Account>(&store, &registry, payment, at(21)).unwrap();
        let again =
            accepted(handle::<crate::toys::Account>(&store, &registry, sweep(), at(22)).unwrap());
        assert_eq!(
            again.delivery(),
            DeliveryOutcome::Applied,
            "the accepted cost: re-decided against the stream as it is now"
        );
        assert_eq!(
            payloads::<AccountEvent>(&again.books()),
            [AccountEvent::Withdrew(49)],
            "50 less the v2 fee"
        );
    }

    /// Why (C-1316, AGG-OVER-001): what is over must not begin again by
    /// accident, and its sender must learn that it is over, not that it lost a
    /// race. A deleted root takes nothing more: the command it had already, one
    /// that states the sequence or none, one as to a new root, and a fact.
    #[cfg(feature = "delete")]
    #[test]
    fn a_deleted_root_refuses_every_message_before_business_logic() {
        use crate::angzarr_router::error::{AngzarrReason, Code};
        use crate::{CommandBookExt as _, Failure, KernelError};
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 100);
        accepted(
            handle::<crate::toys::Account>(&store, &registry, deposit(3, 25), at(20)).unwrap(),
        );
        let stream = cover("account", 1);
        let head = crate::toys::head(&store, &stream);
        store
            .delete(sref(&stream), head, &Default::default(), &[])
            .ready()
            .unwrap();
        let left = slice(&store, &stream);

        let sent = |book| {
            handle::<crate::toys::Account>(&store, &registry, book, at(30)).map(|_| "accepted")
        };
        let payment = AccountFact::PaymentReceived(50).into_any();
        let answers = [
            sent(deposit(3, 25)),
            sent(deposit(4, 25).at(head + 1)),
            sent(deposit(5, 25)),
            sent(deposit(6, 25).at(0)),
            record::<crate::toys::Account>(
                &store,
                &registry,
                fact(stream.clone(), payment, "pi_1"),
                at(30),
            )
            .map(|_| "recorded"),
        ];
        for answer in answers {
            let Err(Failure::Kernel(KernelError::Router(coded))) = answer else {
                panic!("refused, not {answer:?}");
            };
            assert_eq!(coded.key, AngzarrReason::StreamDeleted.as_str_name());
            assert_eq!(coded.code, Code::FailedPrecondition);
            assert_eq!(
                coded.args.get("stream"),
                Some(&crate::error::cover_text(&stream))
            );
        }
        assert_eq!(slice(&store, &stream), left, "only the mark");
    }

    #[test]
    fn a_reused_command_id_with_another_payload_is_answered_with_the_first() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 100);

        accepted(
            handle::<crate::toys::Account>(&store, &registry, deposit(3, 25), at(20)).unwrap(),
        );
        let reused = accepted(
            handle::<crate::toys::Account>(&store, &registry, deposit(3, 999), at(21)).unwrap(),
        );
        assert_eq!(
            reused.delivery(),
            DeliveryOutcome::Duplicate,
            "the accepted cost: payloads are not fingerprinted"
        );
        assert_eq!(
            payloads::<AccountEvent>(&reused.books()),
            [AccountEvent::Deposited(25)]
        );
    }

    #[test]
    fn the_same_command_id_to_another_stream_is_another_command() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 100);
        opened(&store, &registry, 2, 100);

        accepted(
            handle::<crate::toys::Account>(&store, &registry, deposit(3, 25), at(20)).unwrap(),
        );
        let other = command(cover("account", 2), AccountCmd::Deposit(25).into_any()).id(3);
        let applied =
            accepted(handle::<crate::toys::Account>(&store, &registry, other, at(21)).unwrap());
        assert_eq!(applied.delivery(), DeliveryOutcome::Applied);
    }

    #[test]
    fn a_redelivered_fact_is_a_duplicate() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 0);
        let payment = || {
            fact(
                cover("account", 1),
                AccountFact::PaymentReceived(50).into_any(),
                "pi_1234",
            )
        };

        record::<crate::toys::Account>(&store, &registry, payment(), at(20)).unwrap();
        let again = record::<crate::toys::Account>(&store, &registry, payment(), at(21)).unwrap();
        assert_eq!(again.delivery(), DeliveryOutcome::Duplicate);
        let meta = again.books()[0].pages[0].meta.clone().unwrap();
        let Some(crate::v1::event_meta::Causation::Fact(cause)) = meta.causation else {
            panic!("a fact's cause: {meta:?}");
        };
        assert_eq!(
            cause.fact_id,
            Some(crate::ids::external_fact_id("pi_1234")),
            "the id is on the event, where the lookup finds it"
        );
    }

    #[test]
    fn a_rejection_leaves_nothing_and_a_retry_runs_again() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        let early = || command(cover("account", 1), AccountCmd::Deposit(5).into_any()).id(4);

        let refused = handle::<crate::toys::Account>(&store, &registry, early(), at(5));
        assert!(matches!(
            refused,
            Ok(crate::Answer::Refused(r))
                if r.rejection::<crate::toys::Refused>() == Some(&crate::toys::Refused::NotOpen)
        ));
        assert!(streams(&store).is_empty());

        opened(&store, &registry, 1, 0);
        let retried =
            accepted(handle::<crate::toys::Account>(&store, &registry, early(), at(20)).unwrap());
        assert_eq!(retried.delivery(), DeliveryOutcome::Applied);
    }

    /// A store that plays READ COMMITTED with a concurrent commit: it
    /// already holds the original delivery's events, but the first read
    /// made of it (whichever it is) sees the stream as it was before them;
    /// every later read, and every write, sees the store as it is.
    struct CommitLandsAfterFirstRead {
        store: MemoryStore,
        /// The stream's length before the original commit.
        before: u64,
        seen: std::sync::atomic::AtomicBool,
    }

    impl CommitLandsAfterFirstRead {
        fn first_read(&self) -> bool {
            !self.seen.swap(true, std::sync::atomic::Ordering::SeqCst)
        }
    }

    impl angzarr_ports::Store for CommitLandsAfterFirstRead {
        fn runtime_store(&self) -> &impl angzarr_ports::RuntimeStore {
            self.store.runtime_store()
        }
    }

    impl crate::EventStore for CommitLandsAfterFirstRead {
        async fn write(
            &self,
            write: crate::Write<'_>,
        ) -> Result<crate::Written, crate::StoreError> {
            self.store.write(write).await
        }

        async fn read(
            &self,
            stream: crate::StreamRef<'_>,
            from: u64,
            to: Option<u64>,
        ) -> Result<crate::Slice, crate::StoreError> {
            let early = self.first_read();
            let mut slice = self.store.read(stream, from, to).await?;
            if early {
                slice.pages.retain(|p| p.plain_sequence() < self.before);
            }
            Ok(slice)
        }

        async fn find_command(
            &self,
            stream: crate::StreamRef<'_>,
            command_id: angzarr_ports::Uuid,
        ) -> Result<Vec<crate::v1::EventPage>, crate::StoreError> {
            let early = self.first_read();
            let mut pages = self.store.find_command(stream, command_id).await?;
            if early {
                pages.retain(|p| p.plain_sequence() < self.before);
            }
            Ok(pages)
        }

        async fn probe(&self) -> Result<(), crate::StoreError> {
            self.store.probe().await
        }

        async fn covers(
            &self,
            aggregate: &str,
        ) -> Result<Vec<crate::v1::Cover>, crate::StoreError> {
            self.store.covers(aggregate).await
        }

        async fn open_streams(
            &self,
            hearer: &str,
            after: Option<crate::StreamRef<'_>>,
            limit: usize,
        ) -> Result<Vec<(crate::v1::Cover, u64)>, crate::StoreError> {
            self.store.open_streams(hearer, after, limit).await
        }

        async fn waiting(
            &self,
            stream: angzarr_ports::StreamRef<'_>,
            hearer: &str,
            from: u64,
            limit: usize,
        ) -> Result<Vec<u64>, crate::StoreError> {
            self.store.waiting(stream, hearer, from, limit).await
        }

        async fn backlog(
            &self,
            hearers: &[&str],
        ) -> Result<Vec<angzarr_ports::Backlog>, crate::StoreError> {
            self.store.backlog(hearers).await
        }
    }

    impl crate::SnapshotStore for CommitLandsAfterFirstRead {
        async fn read_snapshot(
            &self,
            stream: crate::StreamRef<'_>,
        ) -> Result<Option<crate::v1::Snapshot>, crate::StoreError> {
            self.store.read_snapshot(stream).await
        }
    }

    impl crate::PositionStore for CommitLandsAfterFirstRead {
        async fn position(&self, key: crate::PositionKey<'_>) -> Result<u64, crate::StoreError> {
            self.store.position(key).await
        }

        async fn start(
            &self,
            start: angzarr_ports::Start<'_>,
        ) -> Result<angzarr_ports::Begun, crate::StoreError> {
            self.store.start(start).await
        }

        async fn note_compensation(
            &self,
            key: crate::PositionKey<'_>,
            position: u64,
        ) -> Result<(), crate::StoreError> {
            self.store.note_compensation(key, position).await
        }

        async fn standing(
            &self,
            key: crate::PositionKey<'_>,
        ) -> Result<angzarr_ports::Standing, crate::StoreError> {
            self.store.standing(key).await
        }
    }

    #[test]
    fn a_retry_racing_its_original_commit_is_never_applied_twice() {
        // The stream is loaded before the command is looked up, so an original
        // that commits between the retry's two reads is seen by the lookup.
        // (Looked up first, the retry would find nothing, then load the head
        // after the original's events and append again.)
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 100);
        let before = pages(&store, &cover("account", 1)).len() as u64;
        accepted(
            handle::<crate::toys::Account>(&store, &registry, deposit(3, 25), at(20)).unwrap(),
        );

        let kernel = crate::Kernel::new(Settings::new(registry.clone()));
        let racing = CommitLandsAfterFirstRead {
            store: store.clone(),
            before,
            seen: std::sync::atomic::AtomicBool::new(false),
        };
        let retry = kernel
            .handle::<crate::toys::Account, _>(&racing, deposit(3, 25), at(21))
            .ready()
            .unwrap();
        assert!(
            matches!(retry, crate::Answer::Accepted(Handled::Duplicate(..))),
            "found, not re-applied"
        );
        let deposits = pages(&store, &cover("account", 1)).len() as u64;
        assert_eq!(deposits, before + 1, "the deposit is on the stream once");
    }
}

mod pipeline {
    //! The normative order: validate → identify → load, then deduplicate →
    //! resolve → decode (and upcast) → decide or ingest. Each test pins one
    //! boundary by sending something that two adjacent steps would answer
    //! differently.
    use crate::toys::prelude::*;
    use std::sync::Arc;

    use super::super::{steps::Coordinator, Deduplicated};
    use crate::v1::DeliveryOutcome;
    use crate::{check, pack, Failure, KernelError, Malformed, Payload, Recovery};

    use crate::toys::{
        accepted, account, at, command, cover, handle, mismatch_of, opened, registry, Account,
        AccountCmd, Edit,
    };

    /// The staleness check's expected sequence and head, if `failure` is
    /// its ABORTED `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`.
    fn mismatch<R>(failure: &Failure<R>) -> Option<(u64, u64)> {
        mismatch_of(failure)
    }

    fn deposit(n: u128) -> crate::v1::CommandBook {
        command(cover("account", 1), AccountCmd::Deposit(5).into_any()).id(n)
    }

    #[test]
    fn an_applied_retry_is_a_duplicate_whatever_its_expected_sequence() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 100);

        let at_head = || deposit(3).expecting(2);
        accepted(handle::<Account>(&store, &registry, at_head(), at(20)).unwrap());
        accepted(handle::<Account>(&store, &registry, deposit(4), at(21)).unwrap());

        // The stream is at 4 now; the retry still expects 2.
        let retry = accepted(handle::<Account>(&store, &registry, at_head(), at(22)).unwrap());
        assert_eq!(
            retry.delivery(),
            DeliveryOutcome::Duplicate,
            "the retry's events are found before its sequence is checked"
        );

        // A new command expecting 2 is ABORTED: the head is 4, and its
        // caller re-reads and decides again (conflict-modes.md, STRICT).
        let stale = handle::<Account>(&store, &registry, deposit(5).expecting(2), at(23))
            .err()
            .unwrap();
        assert_eq!(mismatch(&stale), Some((2, 4)));
        assert_eq!(stale.recovery(), Recovery::Retry);
    }

    #[test]
    fn a_malformed_retry_of_an_applied_command_is_still_malformed() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 100);
        accepted(handle::<Account>(&store, &registry, deposit(3), at(20)).unwrap());

        let mut forged = deposit(3);
        forged.page_mut().correlation_id = Some(crate::v1::Uuid {
            value: vec![1; 3].into(),
        });
        let refused = handle::<Account>(&store, &registry, forged, at(21))
            .err()
            .unwrap();
        assert_eq!(
            refused,
            Failure::Kernel(KernelError::Malformed(Malformed::BadCorrelationId {
                len: 3
            })),
            "refused before anything is looked up"
        );
        assert_eq!(refused.recovery(), Recovery::Invalid);
    }

    #[test]
    fn an_unknown_command_type_is_refused_at_decode() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 100);
        let unknown = || command(cover("account", 1), pack(&account::v9::Bonus { cents: 1 }));

        let refused = handle::<Account>(&store, &registry, unknown().id(8), at(20))
            .err()
            .unwrap();
        assert!(
            matches!(
                &refused,
                Failure::Kernel(KernelError::Router(e))
                    if e.key == "ANGZARR_REASON_UNKNOWN_COMMAND_TYPE"
                        && e.args.get("type_url").map(String::as_str)
                            == Some("/toy.account.v9.Bonus")
            ),
            "ANGZARR_REASON_UNKNOWN_COMMAND_TYPE, named by its type URL: {refused:?}"
        );
        // The router's own error on malformed input is a bug, INTERNAL (the
        // owner's ruling), never the sender's to fix.
        assert_eq!(refused.recovery(), Recovery::Bug);

        // Stale and undecodable: the staleness check comes first.
        let stale = handle::<Account>(&store, &registry, unknown().id(9).expecting(1), at(21))
            .err()
            .unwrap();
        assert_eq!(mismatch(&stale), Some((1, 2)));

        // Applied under that id already: the duplicate is found first, the
        // payload never decoded (and never compared: a reused id goes
        // undetected).
        let dup = accepted(
            handle::<Account>(
                &store,
                &registry,
                command(cover("account", 1), pack(&account::v9::Bonus { cents: 1 })).id(2),
                at(22),
            )
            .unwrap(),
        );
        assert_eq!(dup.delivery(), DeliveryOutcome::Duplicate);
    }

    #[test]
    fn the_coordinator_runs_dedup_then_load_then_decode() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        crate::toys::opened_by(&crate::toys::snapshotting(&registry), &store, 1, 100);
        let mut coordinator = Coordinator::new(&store, &registry);

        // An applied command: step 3 answers it.
        let applied = check(deposit(2), registry.catalog()).unwrap().identify();
        assert!(matches!(
            coordinator.deduplicate(applied).unwrap(),
            Deduplicated::Duplicate { .. }
        ));

        // A new one goes on, decided at the head step 3 loaded: no
        // expected sequence is stamped onto it (decision 14.94).
        let novel = check(deposit(3), registry.catalog()).unwrap().identify();
        let Deduplicated::Novel(novel) = coordinator.deduplicate(novel).unwrap() else {
            panic!("never applied");
        };
        assert_eq!(novel.head(), 2, "the head as step 3 loaded it");
        assert_eq!(novel.command().expected_sequence(), None);
        let contextual = coordinator.load(novel).unwrap();
        assert_eq!(contextual.head(), 2);
        assert_eq!(
            contextual.snapshot().map(|s| s.plain_sequence()),
            Some(1),
            "the deposit's snapshot"
        );
        assert!(contextual.pages().is_empty(), "nothing after it");

        let prepared = contextual.decode::<Account>(&registry).unwrap();
        assert_eq!(prepared.stream().state().cents, 100);
    }

    #[test]
    fn the_coordinator_refuses_an_expected_sequence_not_the_head_at_load() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 100);
        let mut coordinator = Coordinator::new(&store, &registry);
        for (expected, refused) in [(2u64, None), (1, Some((1, 2))), (3, Some((3, 2)))] {
            let identified = check(
                deposit(10 + u128::from(expected)).expecting(expected),
                registry.catalog(),
            )
            .unwrap()
            .identify();
            let Deduplicated::Novel(novel) = coordinator.deduplicate(identified).unwrap() else {
                panic!("never applied");
            };
            assert_eq!(novel.command().expected_sequence(), Some(expected));
            let loaded = coordinator.load(novel);
            assert_eq!(
                loaded.as_ref().err().and_then(mismatch),
                refused,
                "expecting {expected}"
            );
            assert_eq!(loaded.is_ok(), refused.is_none(), "expecting {expected}");
        }
    }

    #[test]
    fn the_coordinators_decision_commits_to_its_stream() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 100);
        let mut coordinator = Coordinator::new(&store, &registry);
        let identified = check(deposit(3), registry.catalog()).unwrap().identify();
        let Deduplicated::Novel(novel) = coordinator.deduplicate(identified).unwrap() else {
            panic!("never applied");
        };
        let prepared = coordinator
            .load(novel)
            .unwrap()
            .decode::<Account>(&registry)
            .unwrap();
        assert_eq!(prepared.command().command_id(), &crate::toys::command_id(3));
        let pages = prepared.decide(at(30), &registry).unwrap();
        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].plain_sequence(), 2, "at the head");
        let mut stream = prepared.into_stream();
        assert_eq!(stream.commit(&pages, &registry), Ok(3));
        assert_eq!(stream.state().cents, 105);

        opened(&store, &registry, 2, 0);
        let sweep = check(
            command(cover("account", 2), AccountCmd::Sweep.into_any()).id(5),
            registry.catalog(),
        )
        .unwrap()
        .identify();
        let mut empty = Coordinator::new(&store, &registry);
        let Deduplicated::Novel(novel) = empty.deduplicate(sweep).unwrap() else {
            panic!("never applied");
        };
        let prepared = empty
            .load(novel)
            .unwrap()
            .decode::<Account>(&registry)
            .unwrap();
        let pages = prepared.decide(at(32), &registry).unwrap();
        assert!(pages.is_empty(), "a sweep of nothing withdraws nothing");

        // A cover of another aggregate than the one decoded for.
        let mut wrong = Coordinator::new(&store, &registry);
        let identified = check(deposit(6), registry.catalog()).unwrap().identify();
        let Deduplicated::Novel(novel) = wrong.deduplicate(identified).unwrap() else {
            panic!("never applied");
        };
        assert_eq!(
            wrong
                .load(novel)
                .unwrap()
                .decode::<crate::toys::Ledger>(&registry)
                .err(),
            Some(KernelError::Replay(crate::ReplayError::WrongAggregate {
                found: "account".to_string(),
                expected: "ledger"
            }))
        );
    }
}

mod snapshot {
    //! Snapshots: a framework optimisation, never business data. Used only
    //! under the current program version and state type.
    use crate::toys::prelude::*;
    use crate::Settings;
    use std::sync::Arc;

    use super::super::{steps::Coordinator, Deduplicated};
    use crate::v1::Snapshot;
    use crate::{check, pack, Payload, Stream};
    use coded_diagnostic::code;

    use crate::toys::{
        accepted, account, at, command, cover, opened, registry, root, set, shelf, Account,
        AccountCmd, Edit, Shelf,
    };

    /// A snapshot of an account at sequence 1 claiming `cents`: a poisoned one
    /// shows when it is used.
    fn poisoned(program_version: &str, cents: i64) -> Snapshot {
        Snapshot {
            sequence: Some(crate::v1::Sequence::at(1)),
            state: Some(pack(&account::AccountState {
                open: true,
                cents,
                ..Default::default()
            })),
            program_version: program_version.to_string(),
            serialization: None,
        }
    }

    /// Load (steps 2 to 5) a deposit for account 1, expecting `expected` if
    /// given.
    fn load(store: &MemoryStore, expected: Option<u64>) -> (Option<u64>, i64) {
        let registry = registry();
        let mut book = command(cover("account", 1), AccountCmd::Deposit(1).into_any()).id(9);
        if let Some(sequence) = expected {
            book = book.expecting(sequence);
        }
        let mut coordinator = Coordinator::new(store, &registry);
        let identified = check(book, registry.catalog()).unwrap().identify();
        let Deduplicated::Novel(novel) = coordinator.deduplicate(identified).unwrap() else {
            panic!("never applied");
        };
        let contextual = coordinator.load(novel).unwrap();
        let used = contextual.snapshot().map(|s| s.plain_sequence());
        let prepared = contextual.decode::<Account>(&registry).unwrap();
        (used, prepared.stream().state().cents)
    }

    /// Account 1's cents as a kernel keeping states in `cache` loads it.
    fn cents_cached(store: &MemoryStore, cache: &crate::StateCache) -> i64 {
        let registry = Arc::new(registry());
        let kernel = crate::Kernel::new(Settings::new(registry.clone()).state_cache(cache.clone()));
        let loaded = kernel
            .load::<Account, _>(store, &cover("account", 1))
            .ready();
        loaded.unwrap().0.state().cents
    }

    /// The state cache is read before the store's snapshot, under the
    /// same checks (decision 14.166): a cached state those checks take is
    /// used (its poison shows), one under another program version is not. Guards a
    /// cache that skips the snapshot checks, or is never read.
    #[test]
    fn a_cached_state_is_used_before_the_stores_snapshot_under_its_checks() {
        let store = MemoryStore::new();
        opened(&store, &Arc::new(registry()), 1, 100);
        let stream = cover("account", 1);
        angzarr_ports::contract::put_snapshot(&store, sref(&stream), &poisoned("v2", 999))
            .ready()
            .unwrap();
        let cache = crate::StateCache::new(64 * 1024);
        cache.put(&stream, &poisoned("v2", 555), None, cache.began());
        assert_eq!(cents_cached(&store, &cache), 555, "the cached state");
        let stale = crate::StateCache::new(64 * 1024);
        stale.put(&stream, &poisoned("v1", 555), None, stale.began());
        assert_eq!(
            cents_cached(&store, &stale),
            999,
            "the store's, the cached refused"
        );
    }

    /// A cached state at or past the stream's head (a delete left it, or it
    /// was kept ahead of the events) is forgotten, and the stream read
    /// from its start. Guards a cache that offers events the stream does
    /// not hold.
    #[test]
    fn a_cached_state_past_the_head_is_forgotten() {
        let store = MemoryStore::new();
        opened(&store, &Arc::new(registry()), 1, 100);
        let stream = cover("account", 1);
        let cache = crate::StateCache::new(64 * 1024);
        let ahead = Snapshot {
            sequence: Some(crate::v1::Sequence::at(5)),
            ..poisoned("v2", 555)
        };
        cache.put(&stream, &ahead, None, cache.began());
        assert_eq!(cents_cached(&store, &cache), 100, "folded from 0");
        assert_eq!(cache.held(), 0, "{cache:?}");
    }

    /// A step that commits keeps its state in the cache whether or not the
    /// snapshot policy stores it; the next step's load starts from it.
    /// Guards a cache the policy gates.
    #[test]
    fn a_committed_state_is_cached_whatever_the_policy() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        let cache = crate::StateCache::new(64 * 1024);
        let rarely = crate::SnapshotPolicy::every(std::num::NonZeroU64::new(100).unwrap());
        let kernel = crate::Kernel::new(
            Settings::new(registry.clone())
                .on_retryable(crate::toys::no_retries())
                .snapshot_policy(rarely.clone())
                .state_cache(cache.clone()),
        );
        let stream = cover("account", 1);
        for (id, cmd) in [(1, AccountCmd::Open), (2, AccountCmd::Deposit(7))] {
            let book = command(stream.clone(), cmd.into_any()).id(id);
            let sampled = at(10 + id as i64);
            let answered = kernel.handle::<Account, _>(&store, book, sampled);
            answered.ready().unwrap();
        }
        let stored = store.read_snapshot(sref(&stream)).ready().unwrap();
        assert_eq!(stored, None, "the policy stored none");
        let cached = cache.get(&stream).map(|(s, _)| s.plain_sequence());
        assert_eq!(cached, Some(1), "the state at the last event");
        assert_eq!(cents_cached(&store, &cache), 7);
    }

    #[test]
    fn a_snapshot_under_another_program_version_is_discarded() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 100);

        angzarr_ports::contract::put_snapshot(
            &store,
            sref(&cover("account", 1)),
            &poisoned("v1", 999),
        )
        .ready()
        .unwrap();
        assert_eq!(
            load(&store, None),
            (None, 100),
            "folded under v1, the current program version is v2: replayed from 0"
        );

        angzarr_ports::contract::put_snapshot(
            &store,
            sref(&cover("account", 1)),
            &poisoned("v2", 999),
        )
        .ready()
        .unwrap();
        assert_eq!(
            load(&store, None),
            (Some(1), 999),
            "a current one is used (and here shows its poison)"
        );
    }

    #[test]
    fn a_snapshot_of_another_state_type_is_discarded() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 100);
        let foreign = Snapshot {
            sequence: Some(crate::v1::Sequence::at(1)),
            state: Some(pack(&shelf::ShelfState::default())),
            program_version: "v2".to_string(),
            serialization: None,
        };
        angzarr_ports::contract::put_snapshot(&store, sref(&cover("account", 1)), &foreign)
            .ready()
            .unwrap();
        assert_eq!(load(&store, None), (None, 100));
    }

    /// A snapshot at or past the head claims events the stream does not
    /// hold (one a delete left, or one written ahead of its events): not
    /// used, and the stream is read from its events. Used, the stream
    /// would resume past its head, its next events would not run on from
    /// it, and every later command on it would fail.
    #[test]
    fn a_snapshot_at_or_past_the_head_is_not_used() {
        use crate::toys::handle;
        let registry = Arc::new(registry());
        for sequence in [2, 5] {
            let store = MemoryStore::new();
            opened(&store, &registry, 1, 100);
            let ahead = Snapshot {
                sequence: Some(crate::v1::Sequence::at(sequence)),
                ..poisoned("v2", 999)
            };
            angzarr_ports::contract::put_snapshot(&store, sref(&cover("account", 1)), &ahead)
                .ready()
                .unwrap();
            assert_eq!(
                load(&store, None),
                (None, 100),
                "a snapshot at {sequence}, the head at 2: read from the events"
            );
            for (n, head) in [(3, 3), (4, 4)] {
                let deposit = command(cover("account", 1), AccountCmd::Deposit(1).into_any()).id(n);
                let handled = handle::<Account>(&store, &registry, deposit, at(20))
                    .unwrap_or_else(|e| panic!("a snapshot at {sequence}, command {n}: {e}"));
                assert_eq!(accepted(handled).books()[0].head(), head);
            }
        }
    }

    /// The kernel writes the snapshot from the state the router returns
    /// with a command's events (decision 14.40), stamped with the last
    /// event's sequence and the aggregate's program version, under a policy of
    /// each write: the newest only, each replacing the last. A decision with no
    /// events writes none.
    #[test]
    fn the_state_a_command_returns_is_written_as_the_snapshot() {
        let registry = Arc::new(registry());
        let kernel = crate::toys::snapshotting(&registry);
        let store = MemoryStore::new();
        let stream = cover("account", 1);
        let stored = || store.read_snapshot(sref(&stream)).ready().unwrap();
        let state = |snapshot: &Snapshot| {
            let any = snapshot.state.as_ref().expect("a snapshot holds a state");
            assert_eq!(any.type_url, "/toy.account.v1.AccountState");
            <account::AccountState as prost::Message>::decode(&any.value[..]).unwrap()
        };
        crate::toys::opened_by(&kernel, &store, 1, 100);

        let snapshot = stored().expect("written with the deposit");
        assert_eq!(snapshot.plain_sequence(), 1, "the last event's");
        assert_eq!(
            snapshot.program_version, "v2",
            "the aggregate's current program version"
        );
        assert_eq!(state(&snapshot).cents, 100);
        assert!(registry.catalog().snapshot_usable("account", &snapshot));

        let deposit = command(stream.clone(), AccountCmd::Deposit(5).into_any()).id(3);
        let sampled = at(12);
        let handled = kernel.handle::<Account, _>(&store, deposit, sampled);
        accepted(handled.ready().unwrap());
        let snapshot = stored().unwrap();
        assert_eq!(snapshot.plain_sequence(), 2, "the newest replaces the last");
        assert_eq!(state(&snapshot).cents, 105);

        let sweep_nothing = command(cover("account", 2), AccountCmd::Sweep.into_any()).id(4);
        crate::toys::opened_by(&kernel, &store, 2, 0);
        let before = store
            .read_snapshot(sref(&cover("account", 2)))
            .ready()
            .unwrap();
        let sampled = at(13);
        let handled = kernel.handle::<Account, _>(&store, sweep_nothing, sampled);
        accepted(handled.ready().unwrap());
        assert_eq!(
            store
                .read_snapshot(sref(&cover("account", 2)))
                .ready()
                .unwrap(),
            before,
            "no events, no snapshot"
        );
    }

    /// The account as a build of it that takes no snapshots: the same
    /// events, folded the same way, into a state that keeps `State`'s
    /// defaults over the same anchor.
    #[derive(Clone, Debug, Default, PartialEq)]
    struct Unsnapshotted(account::AccountState);

    impl crate::State for Unsnapshotted {
        type Anchor = account::AccountState;
    }

    struct UnsnapshottedAccount;

    impl crate::Aggregate for UnsnapshottedAccount {
        type State = Unsnapshotted;
        type Command = AccountCmd;
        type Fact = crate::toys::AccountFact;
        type Event = crate::toys::AccountEvent;
        type Rejection = crate::toys::Refused;
        const NAME: &'static str = "account";

        fn apply(
            state: &mut Unsnapshotted,
            event: &crate::toys::AccountEvent,
            page: &crate::PageContext<'_>,
        ) {
            <Account as crate::Aggregate>::apply(&mut state.0, event, page);
        }
    }

    impl crate::toys::Declared for UnsnapshottedAccount {
        const PROGRAM_VERSION: &'static str = "v2";
        fn commands() -> Vec<crate::v1::CommandDescriptor> {
            crate::toys::toy_commands::<Self>()
        }
        fn facts() -> Vec<crate::v1::FactDescriptor> {
            crate::toys::toy_facts::<Self>()
        }
    }

    /// A stream holding a snapshot an opted-in build of its aggregate wrote
    /// (the account's own, and one claiming 999 cents, which shows when it
    /// is used), loaded by a build that takes no snapshots: the snapshot is
    /// not offered, and the whole history is folded from sequence 0, on
    /// the typed load and on a command's alike. The opted-in build still
    /// starts from it.
    #[test]
    fn a_build_taking_no_snapshots_folds_the_whole_history_past_a_stored_one() {
        let store = MemoryStore::new();
        crate::toys::opened_by(
            &crate::toys::snapshotting(&Arc::new(registry())),
            &store,
            1,
            100,
        );
        let stream = cover("account", 1);
        assert!(
            store
                .read_snapshot(sref(&stream))
                .ready()
                .unwrap()
                .is_some(),
            "the opted-in build stored one"
        );
        angzarr_ports::contract::put_snapshot(&store, sref(&stream), &poisoned("v2", 999))
            .ready()
            .unwrap();
        assert_eq!(
            load(&store, None),
            (Some(1), 999),
            "the opted-in build uses it"
        );

        let mut plain = crate::Registry::new();
        plain
            .register::<UnsnapshottedAccount>(
                crate::toys::generated::<UnsnapshottedAccount>(),
                crate::Upcaster::new("account-upcaster", "account"),
                |table| table,
            )
            .unwrap();
        let plain = Arc::new(plain);
        let (loaded, head) = crate::Kernel::new(Settings::new(plain.clone()))
            .load::<UnsnapshottedAccount, _>(&store, &stream)
            .ready()
            .unwrap();
        assert_eq!(head, 2);
        assert_eq!(loaded.first(), 0, "replayed from its first event");
        assert_eq!(
            loaded.state().0.cents,
            100,
            "the history's, not the snapshot's"
        );
        assert!(loaded.state().0.open);

        let book = command(stream.clone(), AccountCmd::Deposit(1).into_any()).id(9);
        let mut coordinator = Coordinator::new(&store, &plain);
        let identified = check(book, plain.catalog()).unwrap().identify();
        let Deduplicated::Novel(novel) = coordinator.deduplicate(identified).unwrap() else {
            panic!("never applied");
        };
        let contextual = coordinator.load(novel).unwrap();
        assert_eq!(contextual.snapshot(), None, "not offered");
        assert_eq!(contextual.pages().len(), 2, "every page from 0");
    }

    /// The sequences of the snapshots `book`s write to account 1, one
    /// after each, handled by a kernel under `policy`, from an empty store
    /// or from what `store` holds already.
    fn written_under(
        policy: &crate::SnapshotPolicy,
        store: &MemoryStore,
        books: impl IntoIterator<Item = (u128, AccountCmd)>,
    ) -> Vec<Option<u64>> {
        let registry = Arc::new(registry());
        let kernel = crate::Kernel::new(
            Settings::new(registry.clone())
                .on_retryable(crate::toys::no_retries())
                .snapshot_policy(policy.clone()),
        );
        let stream = cover("account", 1);
        books
            .into_iter()
            .map(|(id, cmd)| {
                let book = command(stream.clone(), cmd.into_any()).id(id);
                kernel
                    .handle::<Account, _>(store, book, at(10 + id as i64))
                    .ready()
                    .unwrap_or_else(|e| panic!("command {id}: {e}"));
                let snapshot = store.read_snapshot(sref(&stream)).ready().unwrap();
                snapshot.map(|s| s.plain_sequence())
            })
            .collect()
    }

    /// An account opened, then deposited into five times: six events, 0 to
    /// 5, one a write.
    fn six_writes() -> Vec<(u128, AccountCmd)> {
        std::iter::once((1, AccountCmd::Open))
            .chain((2..=6).map(|id| (id, AccountCmd::Deposit(1))))
            .collect()
    }

    fn every(events: u64) -> std::num::NonZeroU64 {
        std::num::NonZeroU64::new(events).unwrap()
    }

    /// Under a policy of every three events, the snapshot a write's state
    /// offers is written once the stream has gained three events since its
    /// stored snapshot, or since its start; the others are not, and the one
    /// stored stays.
    #[test]
    fn a_snapshot_is_written_once_its_stream_gains_the_policys_events() {
        let written = written_under(
            &crate::SnapshotPolicy::every(every(3)),
            &MemoryStore::new(),
            six_writes(),
        );
        assert_eq!(
            written,
            [None, None, Some(2), Some(2), Some(2), Some(5)],
            "three events from the start (0 to 2), then three after 2"
        );
    }

    /// Why (owner ruling): a snapshot written by a call after
    /// its events' can be lost between the two. One that is due is in the
    /// one write that appends its events; one that is not due is in none.
    #[test]
    fn a_due_snapshot_is_in_the_write_of_its_events() {
        let registry = Arc::new(registry());
        let store = angzarr_ports::faulty::FaultyStore::new(MemoryStore::new());
        let policy = crate::SnapshotPolicy::every(every(2));
        let kernel = crate::Kernel::new(
            Settings::new(registry.clone())
                .on_retryable(crate::toys::no_retries())
                .snapshot_policy(policy.clone()),
        );
        for (id, cmd) in six_writes().into_iter().take(3) {
            let book = command(cover("account", 1), cmd.into_any()).id(id);
            let sampled = at(10 + id as i64);
            let answered = kernel.handle::<Account, _>(&store, book, sampled);
            answered.ready().unwrap();
        }
        let writes: Vec<_> = (store.writes().into_iter())
            .map(|w| {
                let (stream, events) = w.wrote.expect("an account's write");
                assert_eq!(stream, cover("account", 1));
                (events, w.snapshot.map(|s| s.plain_sequence()))
            })
            .collect();
        assert_eq!(
            writes,
            [(1, None), (1, Some(1)), (1, None)],
            "one write a command, the due snapshot in the second's"
        );
    }

    /// What a store refuses for its size.
    fn too_large() -> angzarr_ports::StoreError {
        angzarr_ports::StoreError::TooLarge {
            cause: angzarr_ports::Cause::new("test-too-large", []),
        }
    }

    /// Why (C-1435, ruling 271): a snapshot only saves reading. One larger than
    /// the store takes would have its stream refuse every command from then on,
    /// so the events land without it, still at the length the step loaded: what
    /// another process recorded meanwhile is not written over. The operator is
    /// told once, and the next command saves one again.
    #[test]
    fn a_snapshot_too_large_for_the_store_is_left_out_of_its_commands_write() {
        for raced in [false, true] {
            let store = angzarr_ports::faulty::FaultyStore::new(MemoryStore::new());
            let kernel = crate::Kernel::new(
                Settings::new(Arc::new(registry())).snapshot_policy(crate::toys::each_write()),
            );
            let stream = cover("account", 1);
            let logged = crate::testing::Logged::new();
            let handled = |id: u128, cmd: AccountCmd| {
                let book = command(stream.clone(), cmd.into_any()).id(id);
                let sampled = at(10 + id as i64);
                let answered = kernel.handle::<Account, _>(&store, book, sampled);
                logged.during(answered).ready().expect("accepted");
            };
            let snapshot = || {
                let kept = store.inner().read_snapshot(sref(&stream)).ready();
                kept.unwrap().map(|s| s.plain_sequence())
            };
            handled(1, AccountCmd::Open);
            store.fail_snapshot_write_with(1, too_large());
            if raced {
                store.fail_snapshot_write_with(2, too_large());
                let elsewhere = crate::toys::snapshotting(&Arc::new(registry()));
                store.before_nth(angzarr_ports::faulty::At::Write, 2, move |store| {
                    let book = command(cover("account", 1), AccountCmd::Deposit(5).into_any());
                    let sampled = at(11);
                    let other = elsewhere.handle::<Account, _>(store, book.id(9), sampled);
                    other.ready().expect("another process's");
                });
            }
            handled(2, AccountCmd::Deposit(7));
            let held = 2 + usize::from(raced);
            assert_eq!(crate::toys::pages(store.inner(), &stream).len(), held);
            assert_eq!(snapshot(), Some(u64::from(raced)), "the one before");
            let lines = logged.of(crate::log::STORE);
            assert_eq!(lines.len(), 1, "{lines:?}");
            assert_eq!(lines[0].level, tracing::Level::WARN);
            let field = |name| lines[0].field(name).unwrap_or_default();
            let named = crate::error::cover_text(&stream);
            assert_eq!(field(crate::log::STREAM), named);
            assert_eq!(field(crate::log::REASON), "angzarr-ports-store-too-large");
            assert!(field(crate::log::ERROR).contains("test-too-large"));

            handled(3, AccountCmd::Deposit(1));
            assert_eq!(snapshot(), Some(held as u64), "saved again");
        }
    }

    /// Why (C-1435): events that are too large themselves are the
    /// aggregate's failure, whatever goes with them: nothing lands, and no line
    /// says that a snapshot was left out of what was recorded. A write that has
    /// no snapshot has nothing to leave out, and is not made twice.
    #[test]
    fn events_too_large_for_the_store_fail_their_command_with_a_snapshot_or_without() {
        for (due_every, writes) in [(1, 2), (100, 1)] {
            let store = angzarr_ports::faulty::FaultyStore::new(MemoryStore::new());
            let policy = crate::SnapshotPolicy::every(every(due_every));
            let settings = Settings::new(Arc::new(registry())).snapshot_policy(policy);
            store.fail(std::iter::repeat_n(
                angzarr_ports::faulty::Fault::Error(too_large()),
                writes,
            ));
            let logged = crate::testing::Logged::new();
            let kernel = crate::Kernel::new(settings);
            let sampled = at(10);
            let book = command(cover("account", 1), AccountCmd::Open.into_any()).id(1);
            let answered = kernel.handle::<Account, _>(&store, book, sampled);
            let refused = logged.during(answered).ready().expect_err("refused");
            let crate::Failure::Kernel(crate::KernelError::Router(coded)) = &refused else {
                panic!("the aggregate's: {refused:?}");
            };
            assert_eq!(coded.key, "ANGZARR_REASON_WRITE_TOO_LARGE");
            assert_eq!(coded.args["aggregate"], "account");
            assert_eq!(store.attempts() as usize, writes, "every {due_every}");
            let recorded = crate::toys::pages(store.inner(), &cover("account", 1));
            assert_eq!(recorded, []);
            assert_eq!(logged.of(crate::log::STORE), []);
        }
    }

    /// Why (ruling 271): only its size is a snapshot's own fault. A store that
    /// cannot be written fails the command that a snapshot is due with: it is
    /// answered the store's failure, none of its events land, the earlier
    /// snapshot stays, and the state cache, filled only once a step commits,
    /// holds no state of events the stream never got.
    #[test]
    fn a_store_that_cannot_be_written_fails_the_command_a_snapshot_is_due_with() {
        let registry = Arc::new(registry());
        let store = angzarr_ports::faulty::FaultyStore::new(MemoryStore::new());
        let cache = crate::StateCache::new(64 * 1024);
        let kernel = crate::Kernel::new(
            Settings::new(registry.clone())
                .on_retryable(crate::toys::no_retries())
                .snapshot_policy(crate::toys::each_write())
                .state_cache(cache.clone()),
        );
        let stream = cover("account", 1);
        let handled = |id: u128, cmd: AccountCmd| {
            let book = command(stream.clone(), cmd.into_any()).id(id);
            let sampled = at(10 + id as i64);
            let answered = kernel.handle::<Account, _>(&store, book, sampled).ready();
            answered.map(drop)
        };
        handled(1, AccountCmd::Open).unwrap();
        let full = angzarr_ports::StoreError::unwritable(angzarr_ports::Cause::new(
            angzarr_ports::faulty::INJECTED,
            [],
        ));
        store.fail_snapshot_write_with(1, full.clone());
        let refused = handled(2, AccountCmd::Deposit(7));
        assert!(
            matches!(
                &refused,
                Err(crate::Failure::Kernel(crate::KernelError::Store(e))) if *e == full
            ),
            "the command fails as its snapshot's write did: {refused:?}"
        );
        assert_eq!(
            crate::toys::pages(store.inner(), &stream).len(),
            1,
            "none of its events landed"
        );
        let kept = store.inner().read_snapshot(sref(&stream)).ready().unwrap();
        assert_eq!(kept.map(|s| s.plain_sequence()), Some(0));
        let cached = cache.get(&stream).map(|(s, _)| s.plain_sequence());
        assert_eq!(cached, Some(0), "the cache holds what is committed");
    }

    /// Why (C-2258): the policy counts from the last snapshot stored, wherever
    /// the state comes from. Counted from the cached state, which moves with
    /// every command, no snapshot of a stream in use would ever be due again.
    /// One left out for its size is still owed, so the next command makes it.
    #[test]
    fn the_state_cache_changes_nothing_of_which_snapshots_are_stored() {
        let stored = |cached: bool, refused: bool| -> Vec<Option<u64>> {
            let store = angzarr_ports::faulty::FaultyStore::new(MemoryStore::new());
            if refused {
                store.fail_snapshot_write_with(2, too_large());
            }
            let mut settings = Settings::new(Arc::new(registry()))
                .snapshot_policy(crate::SnapshotPolicy::every(every(3)));
            if cached {
                settings = settings.state_cache(crate::StateCache::new(64 * 1024));
            }
            let kernel = crate::Kernel::new(settings);
            let stream = cover("account", 1);
            let more = (7..=10).map(|id| (id, AccountCmd::Deposit(1)));
            (six_writes().into_iter().chain(more))
                .map(|(id, cmd)| {
                    let book = command(stream.clone(), cmd.into_any()).id(id);
                    let sampled = at(10 + id as i64);
                    let answered = kernel.handle::<Account, _>(&store, book, sampled);
                    answered.ready().expect("accepted");
                    let kept = store.inner().read_snapshot(sref(&stream)).ready();
                    kept.unwrap().map(|s| s.plain_sequence())
                })
                .collect()
        };
        let first = [None, None, Some(2), Some(2), Some(2)];
        for cached in [false, true] {
            let all = [&first[..], &[Some(5), Some(5), Some(5), Some(8), Some(8)]].concat();
            assert_eq!(stored(cached, false), all, "cached: {cached}");
            let owed = [&first[..], &[Some(2), Some(6), Some(6), Some(6), Some(9)]].concat();
            assert_eq!(stored(cached, true), owed, "one left out, cached: {cached}");
        }
    }

    /// Why (C-2258): a refused command loads the stream, and fills the state
    /// cache, but writes nothing. What it keeps must say where the stored
    /// snapshot is, or the next write counts from the stream's start, and each
    /// refusal after a start brings a snapshot that is not due.
    #[test]
    fn a_refused_command_brings_the_next_snapshot_no_sooner() {
        let store = MemoryStore::new();
        let policy = crate::SnapshotPolicy::every(every(3));
        let kept = written_under(&policy, &store, six_writes().into_iter().take(4));
        assert_eq!(kept, [None, None, Some(2), Some(2)]);
        // Started again: nothing of the stream is in its cache.
        let settings = Settings::new(Arc::new(registry())).snapshot_policy(policy);
        let kernel = crate::Kernel::new(settings.state_cache(crate::StateCache::new(64 * 1024)));
        let stream = cover("account", 1);
        let handled = |id: u128, cmd: AccountCmd| {
            let book = command(stream.clone(), cmd.into_any()).id(id);
            let sampled = at(20 + id as i64);
            let answered = kernel.handle::<Account, _>(&store, book, sampled);
            answered.ready().expect("answered")
        };
        crate::toys::refused(handled(7, AccountCmd::Withdraw(1_000_000)));
        for (id, snapshot) in [(8, 2), (9, 5)] {
            crate::toys::accepted(handled(id, AccountCmd::Deposit(1)));
            let kept = store.read_snapshot(sref(&stream)).ready().unwrap();
            assert_eq!(kept.map(|s| s.plain_sequence()), Some(snapshot));
        }
    }

    /// An aggregate the policy names has its own frequency; the rest keep the
    /// policy's.
    #[test]
    fn an_aggregate_the_policy_names_is_snapshotted_at_its_own_frequency() {
        let account = crate::SnapshotPolicy::every(every(100)).aggregate("account", every(2));
        let written = written_under(&account, &MemoryStore::new(), six_writes());
        assert_eq!(written, [None, Some(1), Some(1), Some(3), Some(3), Some(5)]);

        let other = crate::SnapshotPolicy::every(every(2)).aggregate("shelf", every(100));
        let written = written_under(&other, &MemoryStore::new(), six_writes());
        assert_eq!(written, [None, Some(1), Some(1), Some(3), Some(3), Some(5)]);
    }

    /// A stored snapshot the load cannot use (under another program version) counts as
    /// none: the policy counts from the stream's start, so the first write
    /// past the policy's events replaces it.
    #[test]
    fn an_unusable_snapshot_counts_as_none() {
        let store = MemoryStore::new();
        let policy = crate::SnapshotPolicy::every(every(3));
        let opened = written_under(&policy, &store, six_writes().into_iter().take(2));
        assert_eq!(opened, [None, None]);
        angzarr_ports::contract::put_snapshot(
            &store,
            sref(&cover("account", 1)),
            &poisoned("v1", 999),
        )
        .ready()
        .unwrap();
        let written = written_under(&policy, &store, [(3, AccountCmd::Deposit(1))]);
        assert_eq!(written, [Some(2)], "the poisoned one at 1 replaced");
    }

    #[test]
    fn a_stream_snapshots_under_the_current_program_version() {
        let registry = registry();
        let mut stream = Stream::<Shelf>::new(root(3), None).unwrap();
        stream
            .execute(command(cover("shelf", 3), set("a", 1)), &registry, at(1))
            .ready()
            .unwrap();
        let snapshot = stream.snapshot(&registry).unwrap();
        assert_eq!(snapshot.plain_sequence(), 0);
        assert_eq!(snapshot.program_version, "v1");
        assert_eq!(
            snapshot.state.as_ref().unwrap().type_url,
            "/toy.shelf.v1.ShelfState"
        );
        assert!(registry.catalog().snapshot_usable("shelf", &snapshot));
        assert!(Stream::<Shelf>::new(root(4), None)
            .unwrap()
            .snapshot(&registry)
            .is_none());
    }

    /// Ledger 1 after recording `cents`, executed in memory.
    fn recorded(cents: i64) -> Stream<crate::toys::Ledger> {
        let registry = registry();
        let mut stream = Stream::<crate::toys::Ledger>::new(root(1), None).unwrap();
        let book = command(
            cover("ledger", 1),
            crate::toys::ledger::Record {
                source_sequence: 0,
                cents,
            }
            .into_any(),
        );
        stream.execute(book, &registry, at(10)).ready().unwrap();
        stream
    }

    #[test]
    fn an_aggregate_typed_state_snapshots_as_its_wire_form_and_resumes_from_it() {
        let registry = registry();
        let stream = recorded(40);

        let snapshot = stream.snapshot(&registry).unwrap();
        assert_eq!(
            snapshot.state.as_ref().unwrap().type_url,
            "/toy.ledger.v1.LedgerSnapshot"
        );
        let resumed = Stream::<crate::toys::Ledger>::resume(
            cover("ledger", 1),
            &snapshot,
            None,
            &[],
            &registry,
        )
        .ready()
        .unwrap();
        assert_eq!(resumed.state(), stream.state());
        assert_eq!(resumed.state().total, 40);
    }

    #[test]
    fn a_snapshot_whose_wire_form_is_not_a_valid_state_is_unreadable() {
        use crate::KernelError;
        use coded_diagnostic::Diagnostic;
        let snapshot = Snapshot {
            sequence: Some(crate::v1::Sequence::at(0)),
            state: Some(pack(&crate::toys::ledger::LedgerSnapshot {
                next_source: 1,
                total: -5,
            })),
            program_version: "v1".to_string(),
            serialization: None,
        };
        let error = Stream::<crate::toys::Ledger>::resume(
            cover("ledger", 1),
            &snapshot,
            None,
            &[],
            &registry(),
        )
        .ready()
        .err()
        .expect("a negative total is not a ledger");
        let KernelError::Unreadable { reason, .. } = error else {
            panic!("expected an unreadable snapshot, got {error:?}");
        };
        assert_eq!(reason.code(), code!("payload-invalid"));
    }
}

mod upcasting {
    //! The kernel upcasts every incoming payload before dispatch, through
    //! the aggregate's upcaster port (decision 14.39): the router is handed the
    //! current type only.
    use crate::Settings;
    use std::sync::{Arc, Mutex};

    use crate::angzarr_router::cpb::CommandHandlerService;
    use crate::angzarr_router::error::CodedError;
    use crate::angzarr_router::send::BoxFuture;
    use crate::angzarr_router::Deadline;
    use crate::toys::prelude::*;
    use crate::toys::{
        account, account_upcaster, at, command, cover, handlers, payloads, Account, AccountCmd,
        AccountEvent, Edit,
    };
    use crate::{pack, Failure, KernelError, Payload, Registry, Upcaster};

    /// The account's router table with no upcaster of its own, recording
    /// the type of every command it is handed.
    pub(crate) struct Seen {
        inner: Box<dyn crate::angzarr_router::cpb::CommandHandlerService>,
        seen: Arc<Mutex<Vec<String>>>,
    }

    impl CommandHandlerService for Seen {
        fn handle<'a>(
            &'a self,
            req: &'a crate::angzarr_router::cpb::HandleCall,
            _deadline: Deadline,
        ) -> BoxFuture<'a, Result<crate::angzarr_router::cpb::HandleResponse, CodedError>> {
            Box::pin(async move {
                let sent = (req.command.page.as_ref())
                    .and_then(|page| page.payload.as_ref())
                    .map(|payload| payload.type_url.clone())
                    .unwrap_or_default();
                self.seen.lock().unwrap().push(sent);
                self.inner.handle(req, Deadline::NONE).await
            })
        }

        fn record<'a>(
            &'a self,
            req: &'a crate::angzarr_router::cpb::RecordCall,
            _deadline: Deadline,
        ) -> BoxFuture<'a, Result<crate::angzarr_router::cpb::RecordResponse, CodedError>> {
            Box::pin(async move {
                let sent = (req.fact.page.as_ref())
                    .and_then(|page| page.payload.as_ref())
                    .map(|payload| payload.type_url.clone())
                    .unwrap_or_default();
                self.seen.lock().unwrap().push(sent);
                self.inner.record(req, Deadline::NONE).await
            })
        }
    }

    /// The account's descriptor at "v2", its events listed as a generated
    /// descriptor lists them, and `more` (full names) beside them: the
    /// current types its upcaster's chain is checked against when it is
    /// registered (decision 14.155).
    fn account_descriptor(more: &[&str]) -> crate::v1::ComponentDescriptor {
        let mut descriptor = crate::toys::descriptor_of::<Account>("v2");
        let Some(crate::v1::component_descriptor::Kind::Aggregate(aggregate)) =
            &mut descriptor.kind
        else {
            panic!("an aggregate's descriptor: {descriptor:?}");
        };
        let names = (<AccountEvent as Payload>::type_urls().into_iter())
            .map(|url| crate::type_name(&url).to_string())
            .chain(more.iter().map(|name| name.to_string()));
        aggregate.events = names
            .map(|type_name| crate::v1::EventDescriptor {
                type_name,
                commutes_with: Vec::new(),
            })
            .collect();
        descriptor
    }

    /// A registry whose account is [`Seen`], upcast through `upcaster`.
    fn seen_account(upcaster: Upcaster) -> (Registry, Arc<Mutex<Vec<String>>>) {
        seen_described(upcaster, account_descriptor(&[]))
    }

    /// A registry whose account, described by `descriptor`, is [`Seen`],
    /// upcast through `upcaster`.
    fn seen_described(
        upcaster: Upcaster,
        descriptor: crate::v1::ComponentDescriptor,
    ) -> (Registry, Arc<Mutex<Vec<String>>>) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let table = crate::route::table::<Account>(Arc::new(account::AccountState::default), "v2");
        let inner = handlers::<Account>()(table);
        let mut registry = Registry::new();
        registry
            .command_handler(
                "account",
                Seen {
                    inner: Box::new(inner),
                    seen: Arc::clone(&seen),
                },
                descriptor,
            )
            .unwrap();
        registry.upcast_with("account", upcaster).unwrap();
        (registry, seen)
    }

    /// `book` handled at `seconds`, with no retries: what an accepted
    /// command came to. No command these tests send is refused by its
    /// aggregate, so a refusal panics.
    fn any(
        store: &MemoryStore,
        registry: &Arc<Registry>,
        book: crate::v1::CommandBook,
        seconds: i64,
    ) -> Result<crate::Handled, Failure<std::convert::Infallible>> {
        let answer = crate::Kernel::new(
            Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
        )
        .handle_any(store, book, at(seconds))
        .ready()?;
        Ok(crate::toys::accepted(answer))
    }

    #[test]
    fn an_old_command_reaches_the_router_as_the_current_type() {
        let (registry, seen) = seen_account(account_upcaster());
        let registry = Arc::new(registry);
        let store = MemoryStore::new();
        let open = command(cover("account", 1), AccountCmd::Open.into_any()).id(1);
        any(&store, &registry, open, 10).unwrap();

        let old = command(
            cover("account", 1),
            pack(&account::cmd::v0::Credit { euros: 2 }),
        )
        .id(2);
        let handled = any(&store, &registry, old, 11).unwrap();
        assert_eq!(
            payloads::<AccountEvent>(&handled.books()),
            [AccountEvent::Deposited(200)],
            "decided as the current type"
        );
        assert_eq!(
            *seen.lock().unwrap(),
            [
                "/toy.account.cmd.v1.Open".to_string(),
                "/toy.account.cmd.v1.Deposit".to_string()
            ],
            "the router is handed the current type only"
        );
    }

    /// An upcaster sidecar that is down (decision 14.39, C-0681).
    struct Down;

    impl crate::angzarr_router::cpb::UpcasterService for Down {
        fn upcast<'a>(
            &'a self,
            _: &'a crate::angzarr_router::cpb::UpcastCall,
            _deadline: crate::angzarr_router::Deadline,
        ) -> crate::angzarr_router::send::BoxFuture<
            'a,
            Result<
                Vec<crate::angzarr_router::cpb::UpcastResponse>,
                crate::angzarr_router::error::CodedError,
            >,
        > {
            Box::pin(std::future::ready(Err(
                crate::angzarr_router::error::CodedError::spec(
                    crate::v1::AngzarrReason::HandlerUnavailable,
                    [],
                ),
            )))
        }
    }

    /// A sidecar that cannot be reached delivers nothing that needs it, and
    /// its caller is answered to retry (C-0681); so does one not described
    /// yet, which counts as unreachable (decision 14.155), while a command of a
    /// current type is taken.
    #[test]
    fn a_sidecar_that_is_down_is_retried_and_writes_nothing() {
        let (mut registry, seen) = seen_account(Upcaster::new("account-upcaster", "account"));
        let description = registry.upcast_sidecar("account", "down", Down).unwrap();
        let registry = Arc::new(registry);
        let store = MemoryStore::new();
        let old = || {
            let credit = pack(&account::cmd::v0::Credit { euros: 2 });
            command(cover("account", 1), credit).id(2)
        };
        let undescribed = any(&store, &registry, old(), 10).err().unwrap();
        assert!(
            matches!(
                &undescribed,
                Failure::Kernel(KernelError::Upcast {
                    error: crate::UpcastError::Unavailable { .. },
                    ..
                })
            ),
            "{undescribed:?}"
        );
        let rule = crate::v1::UpcastRule {
            from_type: "toy.account.cmd.v0.Credit".to_string(),
            to_type: "toy.account.cmd.v1.Deposit".to_string(),
        };
        let descriptor = crate::v1::ComponentDescriptor {
            name: "account".to_string(),
            program_version: "v2".to_string(),
            kind: Some(crate::v1::component_descriptor::Kind::Upcaster(
                crate::v1::UpcasterDescriptor {
                    component: "account".to_string(),
                    rules: vec![rule],
                },
            )),
        };
        description.replace(descriptor).unwrap();
        let failure = any(&store, &registry, old(), 11).err().unwrap();
        assert!(
            matches!(
                &failure,
                Failure::Kernel(KernelError::Upcast {
                    error: crate::UpcastError::Unavailable { .. },
                    ..
                })
            ),
            "{failure:?}"
        );
        assert_eq!(failure.recovery(), crate::Recovery::Retry);
        assert!(seen.lock().unwrap().is_empty(), "nothing delivered");
        assert!(pages(&store, &cover("account", 1)).is_empty());
        description.withdraw();
        let open = command(cover("account", 1), AccountCmd::Open.into_any()).id(1);
        any(&store, &registry, open, 12).expect("of a current type");
    }

    /// A descriptor listing a type its handler does not route (here
    /// `v9.Bonus`, so a chain may end in it, decision 14.155): a command
    /// upcast to it is refused by the router, naming the type sent and the
    /// type the upcaster's chain ended in.
    #[test]
    fn an_unknown_type_after_upcasting_names_the_type_sent_and_the_type_upcast() {
        let upcaster = Upcaster::new("account-upcaster", "account")
            .rule::<account::cmd::v0::Credit, account::v9::Bonus>(|c| {
                Ok(account::v9::Bonus { cents: c.euros })
            });
        let (registry, seen) =
            seen_described(upcaster, account_descriptor(&["toy.account.v9.Bonus"]));
        let registry = Arc::new(registry);
        let store = MemoryStore::new();
        let old = command(
            cover("account", 1),
            pack(&account::cmd::v0::Credit { euros: 2 }),
        )
        .id(2);
        let refused = any(&store, &registry, old, 11).err().unwrap();
        let Failure::Kernel(KernelError::Router(error)) = &refused else {
            panic!("the router's refusal: {refused:?}");
        };
        assert_eq!(error.key, "ANGZARR_REASON_UNKNOWN_COMMAND_TYPE");
        let extra = |key: &str| error.args.get(key).map(String::as_str);
        assert_eq!(
            extra("type_url"),
            Some("/toy.account.cmd.v0.Credit"),
            "as sent"
        );
        assert_eq!(
            extra("upcast_type_url"),
            Some("/toy.account.v9.Bonus"),
            "where the upcaster's chain ended"
        );
        assert_eq!(*seen.lock().unwrap(), ["/toy.account.v9.Bonus".to_string()]);

        // No rule applied: the two are the same.
        let (registry, _) = seen_account(Upcaster::new("account-upcaster", "account"));
        let registry = Arc::new(registry);
        let bonus = command(cover("account", 1), pack(&account::v9::Bonus { cents: 1 })).id(3);
        let refused = any(&store, &registry, bonus, 12).err().unwrap();
        let Failure::Kernel(KernelError::Router(error)) = &refused else {
            panic!("the router's refusal: {refused:?}");
        };
        let extra = |key: &str| error.args.get(key).map(String::as_str);
        assert_eq!(extra("type_url"), Some("/toy.account.v9.Bonus"));
        assert_eq!(extra("upcast_type_url"), Some("/toy.account.v9.Bonus"));
    }

    /// The account's router table with no upcaster of its own, recording
    /// the type of every stored event it is handed.
    struct History {
        inner: Box<dyn crate::angzarr_router::cpb::CommandHandlerService>,
        seen: Arc<Mutex<Vec<String>>>,
    }

    impl CommandHandlerService for History {
        fn handle<'a>(
            &'a self,
            req: &'a crate::angzarr_router::cpb::HandleCall,
            _deadline: Deadline,
        ) -> BoxFuture<'a, Result<crate::angzarr_router::cpb::HandleResponse, CodedError>> {
            Box::pin(async move {
                self.saw(&req.history);
                self.inner.handle(req, Deadline::NONE).await
            })
        }

        fn record<'a>(
            &'a self,
            req: &'a crate::angzarr_router::cpb::RecordCall,
            _deadline: Deadline,
        ) -> BoxFuture<'a, Result<crate::angzarr_router::cpb::RecordResponse, CodedError>> {
            Box::pin(async move {
                self.saw(&req.history);
                self.inner.record(req, Deadline::NONE).await
            })
        }
    }

    impl History {
        /// Note the type of every stored event in `history`.
        fn saw(&self, history: &crate::angzarr_router::cpb::History) {
            let types = (history.pages.iter())
                .filter_map(crate::angzarr_router::page_event)
                .map(|payload| payload.type_url.clone());
            self.seen.lock().unwrap().extend(types);
        }
    }

    /// A registry whose account is [`History`], a handler the kernel did
    /// not build (as one in another process is), upcast through
    /// `upcaster` as its sidecar; beside it the ledger.
    fn handled_account(upcaster: Upcaster) -> (Registry, Arc<Mutex<Vec<String>>>) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let table = crate::route::table::<Account>(Arc::new(account::AccountState::default), "v2");
        let inner = handlers::<Account>()(table);
        let mut registry = Registry::new();
        registry
            .command_handler(
                "account",
                History {
                    inner: Box::new(inner),
                    seen: Arc::clone(&seen),
                },
                account_descriptor(&[]),
            )
            .unwrap();
        registry.upcast_with("account", upcaster).unwrap();
        crate::toys::register::<crate::toys::Ledger>(
            &mut registry,
            crate::Upcaster::new("ledger-upcaster", "ledger"),
        )
        .unwrap();
        (registry, seen)
    }

    /// Account 1 as an older build wrote it: opened, then 2 euros credited
    /// under the old event type.
    fn old_history(store: &MemoryStore) {
        use crate::v1::{event_meta::Causation, EventMeta, EventPage};
        let page = |sequence: u64, payload| EventPage {
            body: Some(crate::v1::event_page::Body::Event(payload)),
            meta: Some(EventMeta {
                causation: Some(Causation::Command(crate::v1::CommandCause {
                    command_id: Some(crate::toys::command_id(u128::from(sequence) + 1)),
                    provenance: Some(crate::v1::command_cause::Provenance::Client(
                        crate::v1::ClientCause {},
                    )),
                })),
                correlation_id: Some(crate::toys::command_id(u128::from(sequence) + 1)),
                recorded_at: Some(crate::WireTime::of(crate::toys::instant(sequence as i64))),
                program_version: "v2".to_string(),
            }),
            sequence: Some(crate::v1::Sequence::at(sequence)),
            serialization: None,
        };
        let log = [
            page(0, pack(&account::Opened {})),
            page(1, pack(&account::v0::Credited { euros: 2 })),
        ];
        store
            .write(Write::append(
                sref(&cover("account", 1)).aggregate,
                sref(&cover("account", 1)),
                0,
                &log,
            ))
            .ready()
            .unwrap();
    }

    /// A stream loaded for a command reaches its handler in current shapes,
    /// through the aggregate's sidecar, whoever built the handler (C-0584).
    #[test]
    fn a_handlers_stored_events_reach_it_as_the_current_types() {
        let (registry, seen) = handled_account(account_upcaster());
        let registry = Arc::new(registry);
        let store = MemoryStore::new();
        old_history(&store);
        let deposit = command(cover("account", 1), AccountCmd::Deposit(1).into_any()).id(3);
        let handled = any(&store, &registry, deposit, 20);
        assert_eq!(
            *seen.lock().unwrap(),
            [
                "/toy.account.v1.Opened".to_string(),
                "/toy.account.v1.Deposited".to_string()
            ],
            "the handler is handed current types only"
        );
        assert_eq!(
            payloads::<AccountEvent>(&handled.unwrap().books()),
            [AccountEvent::Deposited(1)]
        );
    }

    /// A policy reading a stream's stored events is handed them in current
    /// shapes, through the source's sidecar, whoever built the source's
    /// handler (C-0586).
    #[test]
    fn a_policy_reads_a_handlers_stored_events_as_the_current_types() {
        use crate::toys::{ledger, ledger_root, no_retries, Bookkeeping};
        let (mut registry, _) = handled_account(account_upcaster());
        registry.declared_policy(Bookkeeping).unwrap();
        let registry = Arc::new(registry);
        let registry = registry;
        let store = MemoryStore::new();
        old_history(&store);
        let kernel = crate::Kernel::new(Settings::new(registry.clone()).on_retryable(no_retries()));
        crate::toys::triggered(&kernel, &store, "bookkeeping");
        let ledger = crate::v1::Cover {
            aggregate: "ledger".to_string(),
            root: Some(ledger_root()),
            edition: None,
        };
        let recorded: Vec<(u64, i64)> = pages(&store, &ledger)
            .iter()
            .map(|page| {
                let payload = crate::angzarr_router::page_event(page).unwrap();
                let recorded =
                    <ledger::Recorded as prost::Message>::decode(&payload.value[..]).unwrap();
                (recorded.source_sequence, recorded.cents)
            })
            .collect();
        assert_eq!(recorded, [(0, 0), (1, 200)], "the credit booked in cents");
    }
}

mod program_version {
    //! The program version an answer reports (command_handler.proto,
    //! `CommandHandlerResponse.program_version`): stamped in full, and refused
    //! as a handler bug when it is not the registered one (C-0558).
    use crate::angzarr_router::error::CodedError;
    use crate::toys::prelude::*;
    use crate::toys::{at, command, cover, Edit};
    use crate::Settings;
    use crate::{Failure, Recovery, Registry};
    use angzarr_proto::v1 as pb;
    use std::sync::Arc;

    /// A hand-written handler answering every command with one event,
    /// reporting `reported`, and a state of type `state` if any.
    struct Reporting {
        reported: &'static str,
        state: Option<&'static str>,
    }

    impl crate::angzarr_router::cpb::CommandHandlerService for Reporting {
        fn handle<'a>(
            &'a self,
            _: &'a crate::angzarr_router::cpb::HandleCall,
            _deadline: crate::angzarr_router::Deadline,
        ) -> crate::angzarr_router::send::BoxFuture<
            'a,
            Result<crate::angzarr_router::cpb::HandleResponse, CodedError>,
        > {
            Box::pin(async move {
                use crate::angzarr_router::cpb;
                Ok(cpb::HandleResponse {
                    answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                        events: vec![crate::Any {
                            type_url: "/orders.v1.ItemAdded".to_string(),
                            value: Default::default(),
                        }],
                        state: self.state.map(|type_url| crate::Any {
                            type_url: type_url.to_string(),
                            value: Default::default(),
                        }),
                    })),
                    program_version: self.reported.to_string(),
                    serialization: None,
                })
            })
        }

        fn record<'a>(
            &'a self,
            _: &'a crate::angzarr_router::cpb::RecordCall,
            _deadline: crate::angzarr_router::Deadline,
        ) -> crate::angzarr_router::send::BoxFuture<
            'a,
            Result<crate::angzarr_router::cpb::RecordResponse, CodedError>,
        > {
            Box::pin(async move { Err(CodedError::bug("toy-order-records-no-fact", [])) })
        }
    }

    /// `order`, registered at "1.4.2+build.7" with its state
    /// `orders.v1.OrderState`, answering `reported`.
    fn order(reported: &'static str) -> Registry {
        stating(reported, None)
    }

    /// [`order`], its answer carrying a state of type `state`.
    fn stating(reported: &'static str, state: Option<&'static str>) -> Registry {
        declaring(reported, state, Some("orders.v1.OrderState"))
    }

    /// [`stating`], `order` declaring the state `declared`, or none.
    fn declaring(
        reported: &'static str,
        state: Option<&'static str>,
        declared: Option<&'static str>,
    ) -> Registry {
        let mut registry = Registry::new();
        registry
            .command_handler(
                "order",
                Reporting { reported, state },
                pb::ComponentDescriptor {
                    name: "order".to_string(),
                    program_version: "1.4.2+build.7".to_string(),
                    kind: Some(pb::component_descriptor::Kind::Aggregate(
                        pb::AggregateDescriptor {
                            aggregate: "order".to_string(),
                            state: declared.map(|declared| pb::StateDescriptor {
                                type_name: declared.to_string(),
                            }),
                            commands: vec![crate::toys::emitting(
                                "orders.v1.AddItem",
                                &["orders.v1.ItemAdded"],
                            )],
                            ..pb::AggregateDescriptor::default()
                        },
                    )),
                },
            )
            .unwrap();
        registry
    }

    fn add_item() -> crate::v1::CommandBook {
        command(
            cover("order", 1),
            crate::Any {
                type_url: "/orders.v1.AddItem".to_string(),
                value: Default::default(),
            },
        )
        .id(1)
    }

    /// C-0518: the version reported is stamped on every event, in full.
    #[test]
    fn every_event_records_the_reported_version_in_full() {
        let registry = Arc::new(order("1.4.2+build.7"));
        let store = MemoryStore::new();
        crate::Kernel::new(Settings::new(registry.clone()))
            .handle_any(&store, add_item(), at(10))
            .ready()
            .expect("applied");
        let written = pages(&store, &cover("order", 1));
        assert_eq!(
            written[0].meta.as_ref().map(|m| m.program_version.as_str()),
            Some("1.4.2+build.7")
        );
    }

    /// C-0558: an answer reporting another version than the registered one
    /// (an empty one included) is a handler bug, refused INTERNAL, and
    /// nothing is persisted, nothing kept: its caller has the answer.
    #[test]
    fn an_answer_reporting_another_version_is_refused_and_persists_nothing() {
        for reported in ["1.5.0+build.9", "1.4.2+build.8", ""] {
            let registry = Arc::new(order(reported));
            let store = MemoryStore::new();
            let failure = crate::Kernel::new(Settings::new(registry.clone()))
                .handle_any(&store, add_item(), at(10))
                .ready()
                .err()
                .unwrap_or_else(|| panic!("{reported:?} is refused"));
            assert_eq!(failure.recovery(), Recovery::Bug, "{reported:?}");
            let Failure::Kernel(error) = &failure else {
                panic!("a kernel error: {failure:?}");
            };
            let coded = error.as_coded().expect("a spec key");
            assert_eq!(coded.key, "ANGZARR_REASON_PROGRAM_VERSION_MISMATCH");
            assert_eq!(coded.code, crate::angzarr_router::error::Code::Internal);
            assert_eq!(
                coded.args.get("registered").map(String::as_str),
                Some("1.4.2+build.7")
            );
            assert_eq!(
                coded.args.get("reported").map(String::as_str),
                Some(reported)
            );
            assert_eq!(
                coded.args.get("aggregate").map(String::as_str),
                Some("order")
            );
            assert!(
                pages(&store, &cover("order", 1)).is_empty(),
                "nothing persisted"
            );
            assert_eq!(crate::toys::letters(&store), []);
        }
    }

    /// C-1260, decision 14.170: an aggregate declaring no state is never
    /// snapshotted. A state its answer carries anyway, of any type, is not
    /// held against it: its events are written, and no snapshot is
    /// stored or kept in the state cache. Guards a state check, a
    /// snapshot write or a cache fill that ignores the declaration.
    #[test]
    fn an_aggregate_declaring_no_state_is_never_snapshotted_or_cached() {
        for answered in [
            Some("/orders.v1.OrderState"),
            Some("/orders.v1.Other"),
            None,
        ] {
            let registry = Arc::new(declaring("1.4.2+build.7", answered, None));
            let store = MemoryStore::new();
            let cache = crate::StateCache::new(64 * 1024);
            let settings = Settings::new(registry.clone()).state_cache(cache.clone());
            crate::Kernel::new(settings.snapshot_policy(crate::toys::each_write()))
                .handle_any(&store, add_item(), at(10))
                .ready()
                .unwrap_or_else(|failure| panic!("{answered:?} is accepted: {failure:?}"));
            assert_eq!(pages(&store, &cover("order", 1)).len(), 1, "{answered:?}");
            assert_eq!(
                store
                    .read_snapshot(sref(&cover("order", 1)))
                    .ready()
                    .unwrap(),
                None,
                "{answered:?}"
            );
            assert_eq!(cache.held(), 0, "{answered:?}: {cache:?}");
        }
    }

    /// Decision 14.170: an aggregate declaring no state has no snapshot to
    /// start from, so its command's load reads none: the store is never
    /// asked for one, on its first command or a later one. Guards a load
    /// that reads the stored snapshot and then discards it.
    #[test]
    fn an_aggregate_declaring_no_state_reads_no_snapshot() {
        let registry = Arc::new(declaring("1.4.2+build.7", None, None));
        let store = CountsSnapshotReads::default();
        let kernel = crate::Kernel::new(Settings::new(registry.clone()));
        let item = |id| {
            command(
                cover("order", 1),
                crate::Any {
                    type_url: "/orders.v1.AddItem".to_string(),
                    value: Default::default(),
                },
            )
            .id(id)
        };
        for (id, seconds) in [(1, 11), (2, 12)] {
            kernel
                .handle_any(&store, item(id), at(seconds))
                .ready()
                .unwrap_or_else(|failure| panic!("command {id} is accepted: {failure:?}"));
        }
        assert_eq!(pages(&store.store, &cover("order", 1)).len(), 2);
        assert_eq!(store.reads(), 0, "no snapshot read");
        let declared = Arc::new(declaring(
            "1.4.2+build.7",
            Some("/orders.v1.OrderState"),
            Some("orders.v1.OrderState"),
        ));
        let store = CountsSnapshotReads::default();
        crate::Kernel::new(Settings::new(declared.clone()))
            .handle_any(&store, add_item(), at(10))
            .ready()
            .expect("accepted");
        assert_eq!(
            store.reads(),
            1,
            "one declaring its state reads its snapshot"
        );
    }

    /// Account 1, opened with 100 cents, handles a deposit of 25 over
    /// `store`; answers its balance, and what the log says of a store.
    fn deposited(store: &CountsSnapshotReads) -> (i64, Vec<crate::testing::LoggedEvent>) {
        let registry = Arc::new(crate::toys::registry());
        let kernel = crate::Kernel::new(Settings::new(registry.clone()));
        let logged = crate::testing::Logged::new();
        let deposit = command(
            cover("account", 1),
            crate::Payload::into_any(crate::toys::AccountCmd::Deposit(25)),
        )
        .id(9);
        let sampled = at(20);
        let handled = kernel.handle::<crate::toys::Account, _>(store, deposit, sampled);
        let handled = logged.during(handled).ready().expect("accepted");
        let crate::Answer::Accepted(handled) = handled else {
            panic!("accepted: {handled:?}");
        };
        let state = handled.state::<crate::toys::Account>(&cover("account", 1), &registry);
        let state = state.unwrap().expect("a state");
        (state.cents, logged.of(crate::log::STORE))
    }

    /// One line, naming account 1's stream and `reason`.
    #[track_caller]
    fn tells_unread(logged: &[crate::testing::LoggedEvent], reason: &str) {
        assert_eq!(logged.len(), 1, "{logged:?}");
        let field = |name| logged[0].field(name).unwrap_or_default();
        assert!(field(crate::log::STREAM).starts_with("account"));
        assert_eq!(field(crate::log::REASON), reason);
    }

    /// Why (C-1603): a snapshot can always be made again from the events, so
    /// one that cannot be read costs only the reading, whichever finds it
    /// damaged, the state it would restore or the store that holds it. Nobody
    /// is answered for it, so the log is where it is told. One made under
    /// another version of the program is no damage: each release leaves them,
    /// and nothing is said.
    #[test]
    fn a_snapshot_that_cannot_be_read_is_logged_and_its_events_decide() {
        let stored = |program_version: &str, value: &'static [u8]| {
            let store = CountsSnapshotReads::default();
            crate::toys::opened(&store.store, &Arc::new(crate::toys::registry()), 1, 100);
            let snapshot = crate::v1::Snapshot {
                sequence: Some(crate::v1::Sequence::at(1)),
                state: Some(crate::Any {
                    type_url: "/toy.account.v1.AccountState".to_string(),
                    value: value.into(),
                }),
                program_version: program_version.to_string(),
                serialization: None,
            };
            let at = crate::toys::sref(&cover("account", 1)).to_cover();
            angzarr_ports::contract::put_snapshot(&store.store, crate::toys::sref(&at), &snapshot)
                .ready()
                .unwrap();
            store
        };
        let (cents, logged) = deposited(&stored("v2", b"\xff"));
        assert_eq!(cents, 125, "the events alone");
        tells_unread(&logged, "angzarr-embedded-payload-decode");

        let mut store = stored("v2", b"");
        let cause = angzarr_ports::Cause::new("test-damaged", []);
        store.unreadable = Some(crate::StoreError::unreadable(cover("account", 1), 0, cause));
        let (cents, logged) = deposited(&store);
        assert_eq!(cents, 125, "the events alone");
        tells_unread(&logged, "angzarr-ports-store-unreadable");

        let (cents, logged) = deposited(&stored("v1", b"\xff"));
        assert_eq!((cents, logged.len()), (125, 0), "{logged:?}");
    }

    /// Why: only a snapshot that cannot be read is passed over. A store that is
    /// away, or damaged beyond the snapshot, fails the command: its events are
    /// no surer than its snapshot, and nobody would hear of the damage.
    #[test]
    fn a_store_that_fails_the_snapshots_read_fails_the_command() {
        let cause = || angzarr_ports::Cause::new("test-failed", []);
        let unwritable = crate::StoreError::unwritable(cause());
        let away = crate::StoreError::transient(cause());
        let damaged = crate::StoreError::Damaged { cause: cause() };
        for fails in [away, unwritable, damaged] {
            let mut store = CountsSnapshotReads::default();
            let registry = Arc::new(crate::toys::registry());
            crate::toys::opened(&store.store, &registry, 1, 100);
            store.unreadable = Some(fails.clone());
            let settings = Settings::new(registry).on_retryable(crate::toys::no_retries());
            let kernel = crate::Kernel::new(settings);
            let deposit = crate::Payload::into_any(crate::toys::AccountCmd::Deposit(25));
            let deposit = command(cover("account", 1), deposit).id(9);
            let sampled = at(20);
            let logged = crate::testing::Logged::new();
            let answered = kernel.handle::<crate::toys::Account, _>(&store, deposit, sampled);
            let failed = logged.during(answered).ready().expect_err("fails");
            let Failure::Kernel(crate::KernelError::Store(failed)) = failed else {
                panic!("the store's: {failed:?}");
            };
            assert_eq!(failed, fails);
            let held = pages(&store.store, &cover("account", 1)).len();
            assert_eq!(held, 2, "nothing recorded: {fails:?}");
            assert_eq!(logged.of(crate::log::STORE), [], "{fails:?}");
        }
    }

    /// A store that counts the snapshot reads made of it, and fails each with
    /// `unreadable`, if it says so.
    #[derive(Default)]
    struct CountsSnapshotReads {
        unreadable: Option<crate::StoreError>,
        store: MemoryStore,
        reads: std::sync::atomic::AtomicU64,
    }

    impl CountsSnapshotReads {
        fn reads(&self) -> u64 {
            self.reads.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    impl angzarr_ports::Store for CountsSnapshotReads {
        fn runtime_store(&self) -> &impl angzarr_ports::RuntimeStore {
            self.store.runtime_store()
        }
    }

    impl crate::EventStore for CountsSnapshotReads {
        async fn write(
            &self,
            write: crate::Write<'_>,
        ) -> Result<crate::Written, crate::StoreError> {
            self.store.write(write).await
        }

        async fn read(
            &self,
            stream: crate::StreamRef<'_>,
            from: u64,
            to: Option<u64>,
        ) -> Result<crate::Slice, crate::StoreError> {
            self.store.read(stream, from, to).await
        }

        async fn find_command(
            &self,
            stream: crate::StreamRef<'_>,
            command_id: angzarr_ports::Uuid,
        ) -> Result<Vec<crate::v1::EventPage>, crate::StoreError> {
            self.store.find_command(stream, command_id).await
        }

        async fn probe(&self) -> Result<(), crate::StoreError> {
            self.store.probe().await
        }

        async fn covers(
            &self,
            aggregate: &str,
        ) -> Result<Vec<crate::v1::Cover>, crate::StoreError> {
            self.store.covers(aggregate).await
        }

        async fn open_streams(
            &self,
            hearer: &str,
            after: Option<crate::StreamRef<'_>>,
            limit: usize,
        ) -> Result<Vec<(crate::v1::Cover, u64)>, crate::StoreError> {
            self.store.open_streams(hearer, after, limit).await
        }

        async fn waiting(
            &self,
            stream: angzarr_ports::StreamRef<'_>,
            hearer: &str,
            from: u64,
            limit: usize,
        ) -> Result<Vec<u64>, crate::StoreError> {
            self.store.waiting(stream, hearer, from, limit).await
        }

        async fn backlog(
            &self,
            hearers: &[&str],
        ) -> Result<Vec<angzarr_ports::Backlog>, crate::StoreError> {
            self.store.backlog(hearers).await
        }
    }

    impl crate::SnapshotStore for CountsSnapshotReads {
        async fn read_snapshot(
            &self,
            stream: crate::StreamRef<'_>,
        ) -> Result<Option<crate::v1::Snapshot>, crate::StoreError> {
            self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(unreadable) = self.unreadable.clone() {
                return Err(unreadable);
            }
            self.store.read_snapshot(stream).await
        }
    }

    impl crate::PositionStore for CountsSnapshotReads {
        async fn position(&self, key: crate::PositionKey<'_>) -> Result<u64, crate::StoreError> {
            self.store.position(key).await
        }

        async fn start(
            &self,
            start: angzarr_ports::Start<'_>,
        ) -> Result<angzarr_ports::Begun, crate::StoreError> {
            self.store.start(start).await
        }

        async fn note_compensation(
            &self,
            key: crate::PositionKey<'_>,
            position: u64,
        ) -> Result<(), crate::StoreError> {
            self.store.note_compensation(key, position).await
        }

        async fn standing(
            &self,
            key: crate::PositionKey<'_>,
        ) -> Result<angzarr_ports::Standing, crate::StoreError> {
            self.store.standing(key).await
        }
    }

    /// C-0818: an answer whose state is of another type than the registered
    /// one is a handler bug, refused INTERNAL, nothing persisted and no
    /// snapshot stored, no letter kept. The registered type, under any
    /// type URL prefix, is kept.
    #[test]
    fn an_answer_stating_another_state_type_is_refused_and_persists_nothing() {
        let registry = Arc::new(stating(
            "1.4.2+build.7",
            Some("/orders.v1.LegacyOrderState"),
        ));
        let store = MemoryStore::new();
        let failure = crate::Kernel::new(Settings::new(registry.clone()))
            .handle_any(&store, add_item(), at(10))
            .ready()
            .expect_err("refused");
        let Failure::Kernel(error) = &failure else {
            panic!("a kernel error: {failure:?}");
        };
        let coded = error.as_coded().expect("a spec key");
        assert_eq!(coded.key, "ANGZARR_REASON_STATE_TYPE_MISMATCH");
        assert_eq!(coded.code, crate::angzarr_router::error::Code::Internal);
        assert_eq!(
            coded.args.get("registered").map(String::as_str),
            Some("orders.v1.OrderState")
        );
        assert_eq!(
            coded.args.get("state_type").map(String::as_str),
            Some("orders.v1.LegacyOrderState")
        );
        assert_eq!(failure.recovery(), Recovery::Bug);
        assert!(pages(&store, &cover("order", 1)).is_empty());
        assert_eq!(
            store
                .read_snapshot(sref(&cover("order", 1)))
                .ready()
                .unwrap(),
            None
        );
        assert_eq!(crate::toys::letters(&store), []);

        let registry = Arc::new(stating(
            "1.4.2+build.7",
            Some("type.googleapis.com/orders.v1.OrderState"),
        ));
        let store = MemoryStore::new();
        crate::Kernel::new(Settings::new(registry.clone()))
            .handle_any(&store, add_item(), at(10))
            .ready()
            .expect("its own state type");
        assert_eq!(pages(&store, &cover("order", 1)).len(), 1);
    }
}

mod undecoded_by_the_logic {
    //! A snapshot that the business logic decodes itself, and cannot: a
    //! hand-written aggregate's here, as one of another process or another
    //! language is (C-1603; aggregates-design.md, "A snapshot").
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex, PoisonError};

    use crate::angzarr_router::cpb;
    use crate::angzarr_router::error::{CodedError, PayloadKind};
    use crate::angzarr_router::send::BoxFuture;
    use crate::angzarr_router::Deadline;
    use crate::toys::prelude::*;
    use crate::toys::{at, command, cover, fact, Edit};
    use crate::{Description, Failure, Kernel, KernelError, Registry, Settings};
    use angzarr_ports::faulty::{At, FaultyStore};
    use angzarr_proto::v1 as pb;

    const VERSION: &str = "1.4.2";
    const NEXT: &str = "1.4.3";
    const STATE: &str = "io.angzarr.v1.Sequence";
    const REFUSAL: &str = "orders.v1.Full";

    /// What a delivery was made of: the snapshot's sequence, and the events'.
    type Handed = (Option<u64>, Vec<u64>);

    /// A hand-written aggregate, whose state is how many events it was built
    /// from: it decodes a snapshot itself, and answers one that it cannot as
    /// the router does. Bent, it answers so whatever it is handed. Full, it
    /// refuses a command that it is handed a snapshot with.
    #[derive(Clone, Default)]
    struct Counts {
        handed: Arc<Mutex<Vec<Handed>>>,
        bent: bool,
        full: bool,
        released: Arc<AtomicBool>,
    }

    impl Counts {
        fn handed(&self) -> Vec<Handed> {
            let handed = self.handed.lock();
            handed.unwrap_or_else(PoisonError::into_inner).clone()
        }

        /// The version it answers under: the next one, once that is released.
        fn version(&self) -> String {
            match self.released.load(Ordering::SeqCst) {
                true => NEXT.to_string(),
                false => VERSION.to_string(),
            }
        }

        fn decide(&self, history: Option<&cpb::History>) -> Result<cpb::Accepted, CodedError> {
            let history = history.cloned().unwrap_or_default();
            let snapshot = history.snapshot.as_ref();
            let events = history.pages.iter().map(|p| p.plain_sequence()).collect();
            let handed = (snapshot.map(|s| s.plain_sequence()), events);
            let mut all = self.handed.lock().unwrap_or_else(PoisonError::into_inner);
            all.push(handed);
            let undecodable = crate::Any {
                type_url: format!("/{STATE}"),
                value: b"\xff".to_vec().into(),
            };
            let state = snapshot.and_then(|s| s.state.as_ref());
            let decoded = state.or(self.bent.then_some(&undecodable));
            let decoded = decoded.map(|any| {
                crate::angzarr_router::decode_message::<pb::Sequence>(PayloadKind::Snapshot, any)
            });
            let from = decoded.transpose()?.unwrap_or_default().sequence;
            let counted = pb::Sequence::at(from + history.pages.len() as u64 + 1);
            Ok(cpb::Accepted {
                events: vec![crate::Any {
                    type_url: "/orders.v1.ItemAdded".to_string(),
                    value: Default::default(),
                }],
                state: Some(crate::Any {
                    type_url: format!("/{STATE}"),
                    value: prost::Message::encode_to_vec(&counted).into(),
                }),
            })
        }
    }

    impl cpb::CommandHandlerService for Counts {
        fn handle<'a>(
            &'a self,
            request: &'a cpb::HandleCall,
            _: Deadline,
        ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
            let accepted = self.decide(Some(&request.history));
            let refused = self.full && request.history.snapshot.is_some();
            Box::pin(std::future::ready(accepted.map(|accepted| {
                let answer = match refused {
                    true => cpb::handle_response::Answer::Refused(crate::Any {
                        type_url: format!("/{REFUSAL}"),
                        value: Default::default(),
                    }),
                    false => cpb::handle_response::Answer::Accepted(accepted),
                };
                cpb::HandleResponse {
                    answer: Some(answer),
                    program_version: self.version(),
                    serialization: None,
                }
            })))
        }

        fn record<'a>(
            &'a self,
            request: &'a cpb::RecordCall,
            _: Deadline,
        ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
            let accepted = self.decide(Some(&request.history));
            Box::pin(std::future::ready(accepted.map(|accepted| {
                cpb::RecordResponse {
                    accepted: Some(accepted),
                    program_version: self.version(),
                    serialization: None,
                }
            })))
        }
    }

    /// The order's descriptor, of a build of `version`.
    fn descriptor(version: &str) -> pb::ComponentDescriptor {
        let added = &["orders.v1.ItemAdded"];
        let kind = pb::component_descriptor::Kind::Aggregate(pb::AggregateDescriptor {
            aggregate: "order".to_string(),
            state: Some(pb::StateDescriptor {
                type_name: STATE.to_string(),
            }),
            commands: vec![pb::CommandDescriptor {
                refuses: vec![REFUSAL.to_string()],
                ..crate::toys::emitting("orders.v1.AddItem", added)
            }],
            facts: vec![crate::toys::recording("orders.v1.ItemReturned", added)],
            ..Default::default()
        });
        pb::ComponentDescriptor {
            name: "order".to_string(),
            program_version: version.to_string(),
            kind: Some(kind),
        }
    }

    fn registry(counts: &Counts) -> Arc<Registry> {
        described(counts).0
    }

    /// `counts` registered, and what describes it again.
    fn described(counts: &Counts) -> (Arc<Registry>, Description) {
        let mut registry = Registry::new();
        let registered = registry.described_handler("order", counts.clone(), descriptor(VERSION));
        let description = registered.expect("registers");
        (Arc::new(registry), description)
    }

    /// A kernel of `counts` alone, with a snapshot due after three events and
    /// a state cache.
    fn kernel(counts: &Counts) -> Kernel {
        kernel_over(registry(counts))
    }

    fn kernel_over(registry: Arc<Registry>) -> Kernel {
        let three = std::num::NonZeroU64::new(3).unwrap();
        let settings = Settings::new(registry)
            .on_retryable(crate::toys::no_retries())
            .snapshot_policy(crate::SnapshotPolicy::every(three))
            .state_cache(crate::StateCache::new(64 * 1024));
        Kernel::new(settings)
    }

    fn sends(
        kernel: &Kernel,
        store: &FaultyStore<MemoryStore>,
        id: u128,
    ) -> Result<(), Failure<std::convert::Infallible>> {
        let payload = crate::Any {
            type_url: "/orders.v1.AddItem".to_string(),
            value: Default::default(),
        };
        let book = command(cover("order", 1), payload).id(id);
        let sampled = at(10 + id as i64);
        let answered = kernel.handle_any(store, book, sampled).ready();
        answered.map(|answer| drop(crate::toys::accepted(answer)))
    }

    /// Order 1 of three events, and a snapshot of it at 1 that is no message.
    fn undecodable() -> FaultyStore<MemoryStore> {
        three_events(b"\xff".to_vec())
    }

    /// Order 1 of three events, and a snapshot of it at 1, by the version before,
    /// whose state's bytes are `state`.
    fn three_events(state: Vec<u8>) -> FaultyStore<MemoryStore> {
        let store = FaultyStore::new(MemoryStore::new());
        let before = Kernel::new(Settings::new(registry(&Counts::default())));
        for id in 1..=3 {
            sends(&before, &store, id).expect("accepted");
        }
        let snapshot = pb::Snapshot {
            sequence: Some(pb::Sequence::at(1)),
            state: Some(crate::Any {
                type_url: format!("/{STATE}"),
                value: state.into(),
            }),
            program_version: VERSION.to_string(),
            serialization: None,
        };
        let order = cover("order", 1);
        let put = angzarr_ports::contract::put_snapshot(store.inner(), sref(&order), &snapshot);
        put.ready().unwrap();
        store
    }

    /// One line, naming order 1 and why its snapshot could not be read.
    #[track_caller]
    fn tells_unread(logged: &crate::testing::Logged) {
        let lines = logged.of(crate::log::STORE);
        assert_eq!(lines.len(), 1, "{lines:?}");
        let field = |name| lines[0].field(name).unwrap_or_default();
        let named = crate::error::cover_text(&cover("order", 1));
        assert_eq!(field(crate::log::STREAM), named);
        let undecodable = "ANGZARR_REASON_PAYLOAD_UNDECODABLE";
        assert_eq!(field(crate::log::REASON), undecodable);
    }

    /// The sequence of order 1's stored snapshot.
    fn snapshot(store: &FaultyStore<MemoryStore>) -> Option<u64> {
        let order = cover("order", 1);
        let kept = store.inner().read_snapshot(sref(&order)).ready();
        kept.unwrap().map(|s| s.plain_sequence())
    }

    /// Why (C-1603): answered as the logic's failure, a snapshot that it cannot
    /// decode would refuse every message to its stream for ever, though the
    /// events that made it are all there. The new snapshot that comes due ends
    /// it: the next command is handed that one, and nothing is logged.
    #[test]
    fn it_is_logged_and_the_events_decide_a_command_and_a_fact() {
        for recorded in [false, true] {
            let store = undecodable();
            let counts = Counts::default();
            let kernel = kernel(&counts);
            let logged = crate::testing::Logged::new();
            let answered = async {
                if !recorded {
                    return sends(&kernel, &store, 4).expect("accepted");
                }
                let returned = crate::Any {
                    type_url: "/orders.v1.ItemReturned".to_string(),
                    value: Default::default(),
                };
                let book = fact(cover("order", 1), returned, "return-1");
                let answered = kernel.record_any(&store, book, at(20)).await;
                drop(answered.expect("recorded"));
            };
            logged.during(answered).ready();
            let first = [(Some(1), vec![2]), (None, vec![0, 1, 2])];
            assert_eq!(counts.handed(), first, "a fact: {recorded}");
            tells_unread(&logged);
            assert_eq!(pages(&store, &cover("order", 1)).len(), 4);
            assert_eq!(snapshot(&store), Some(3), "a new one was due");

            let after = async { sends(&kernel, &store, 5).expect("accepted") };
            logged.during(after).ready();
            assert_eq!(counts.handed()[2..], [(Some(3), vec![])]);
            assert_eq!(logged.of(crate::log::STORE).len(), 1, "no more is said");
        }
    }

    /// Why: without a snapshot the answer has another cause, the logic's own,
    /// and nothing is left to read in its place: asked again it would go on for
    /// ever.
    #[test]
    fn the_same_answer_without_a_snapshot_fails_the_command() {
        let bent = Counts {
            bent: true,
            ..Counts::default()
        };
        for (store, asked) in [
            (
                undecodable(),
                vec![(Some(1), vec![2]), (None, vec![0, 1, 2])],
            ),
            (FaultyStore::new(MemoryStore::new()), vec![(None, vec![])]),
        ] {
            let before = pages(&store, &cover("order", 1)).len();
            bent.handed.lock().unwrap().clear();
            let failed = sends(&kernel(&bent), &store, 4).expect_err("fails");
            let Failure::Kernel(KernelError::Router(coded)) = failed else {
                panic!("the logic's: {failed:?}");
            };
            assert_eq!(coded.key, "ANGZARR_REASON_PAYLOAD_UNDECODABLE");
            assert_eq!(bent.handed(), asked);
            assert_eq!(pages(&store, &cover("order", 1)).len(), before);
        }
    }

    /// Order 1 of three events and a snapshot at 1, whose component is replaced
    /// by its next version once a step has read the snapshot and is reading the
    /// events after it: as a process is that ends and is back.
    fn released_meanwhile(counts: &Counts) -> (Kernel, FaultyStore<MemoryStore>) {
        // A state that no count of the events would give.
        let old = prost::Message::encode_to_vec(&pb::Sequence::at(100));
        let store = three_events(old);
        let (registry, description) = described(counts);
        let released = Arc::clone(&counts.released);
        store.before_nth(At::Read, 1, move |_| {
            released.store(true, Ordering::SeqCst);
            description.replace(descriptor(NEXT)).expect("taken");
        });
        (kernel_over(registry), store)
    }

    /// The stored snapshot of order 1: its version, and the count it holds.
    fn counted(store: &FaultyStore<MemoryStore>) -> Option<(String, u64)> {
        let order = cover("order", 1);
        let kept = store.inner().read_snapshot(sref(&order)).ready().unwrap()?;
        let state: pb::Sequence = prost::Message::decode(kept.state?.value).unwrap();
        Some((kept.program_version, state.sequence))
    }

    /// Why (ruling 249): any other build may work the state out differently, so
    /// one that decides on the state of the one before may take what it would
    /// refuse, and its answer would be kept under its own version, for every
    /// command after it. The process may be replaced at any moment, so also
    /// between the reading of the snapshot and the call.
    #[test]
    fn a_new_version_never_decides_on_the_state_of_the_one_before() {
        for recorded in [false, true] {
            let counts = Counts::default();
            let (kernel, store) = released_meanwhile(&counts);
            if recorded {
                let returned = crate::Any {
                    type_url: "/orders.v1.ItemReturned".to_string(),
                    value: Default::default(),
                };
                let book = fact(cover("order", 1), returned, "return-1");
                let answered = kernel.record_any(&store, book, at(20)).ready();
                drop(answered.expect("recorded"));
            } else {
                sends(&kernel, &store, 4).expect("accepted");
            }
            let handed = counts.handed();
            let last = handed.last();
            assert_eq!(last, Some(&(None, vec![0, 1, 2])), "a fact: {recorded}");
            assert_eq!(counted(&store), Some((NEXT.to_string(), 4)));
            assert_eq!(pages(&store, &cover("order", 1)).len(), 4);
        }
    }

    /// Why: a refusal is final, so one that the state of the version before led to
    /// would turn away what the new version takes.
    #[test]
    fn a_new_version_never_refuses_on_the_state_of_the_one_before() {
        let counts = Counts {
            full: true,
            ..Counts::default()
        };
        let (kernel, store) = released_meanwhile(&counts);
        sends(&kernel, &store, 4).expect("accepted");
        let asked = [(Some(1), vec![2]), (None, vec![0, 1, 2])];
        assert_eq!(counts.handed(), asked);
    }

    /// Why: the same command may land from another process between the two
    /// readings. Decided on what the second one finds, it would be recorded
    /// twice; held to the head that it was looked up at, its write loses the
    /// race, and the run after it finds the command.
    #[test]
    fn a_command_that_lands_elsewhere_meanwhile_is_recorded_once() {
        let store = undecodable();
        let counts = Counts::default();
        let elsewhere = kernel(&Counts::default());
        store.before_nth(At::Read, 2, move |store| {
            let store = FaultyStore::new(store.clone());
            sends(&elsewhere, &store, 4).expect("another process's");
        });
        sends(&kernel(&counts), &store, 4).expect("accepted");
        let handed = counts.handed();
        assert_eq!(handed[1], (None, vec![0, 1, 2]), "{handed:?}");
        assert_eq!(pages(&store, &cover("order", 1)).len(), 4);
    }
}

/// Why: the events and the snapshot of one answer are read again years later, by
/// code that must know how their bytes were made; a snapshot that did not say it
/// would be read as Protobuf's.
#[test]
fn an_answers_events_and_state_are_kept_as_they_were_written() {
    let any = |name: &str| crate::Any {
        type_url: format!("type.googleapis.com/toy.v1.{name}"),
        ..Default::default()
    };
    let serialization = Some(crate::v1::Serialization {
        format: "a-format".to_string(),
    });
    let answer = super::Kept {
        answer: angzarr_router::cpb::Accepted {
            events: vec![any("Done"), any("Done")],
            state: Some(any("State")),
        },
        serialization: serialization.clone(),
    };
    let decided = super::stamped(answer, "1".to_string(), 0, &Default::default());
    let events = decided.pages.into_iter().map(|page| page.serialization);
    let kept: Vec<_> = events
        .chain(decided.snapshot.map(|snapshot| snapshot.serialization))
        .collect();
    assert_eq!(kept, vec![serialization; 3]);
}
