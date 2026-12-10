//! The two trackers, run through the positions checks, and what only one of
//! them has to say.

use angzarr_ports::memory::MemoryStore;
use angzarr_proto::v1::{
    event_page, meta_event, Cover, EditionCreated, EventPage, MetaEvent, Sequence, Uuid,
};

use super::*;
use crate::contract::positions::PositionsHarness;

struct InMemory;

impl PositionsHarness for InMemory {
    type Tracker<'h> = MemoryPositions;

    fn tracker(&self) -> MemoryPositions {
        MemoryPositions::new()
    }

    fn outlives_the_serve(&self) -> bool {
        false
    }
}

#[derive(Default)]
struct InStore {
    store: MemoryStore,
}

impl PositionsHarness for InStore {
    type Tracker<'h> = DurablePositions<'h, MemoryStore>;

    fn tracker(&self) -> DurablePositions<'_, MemoryStore> {
        DurablePositions::new(&self.store)
    }

    fn outlives_the_serve(&self) -> bool {
        true
    }

    async fn fork(&self, stream: &Cover) {
        let sref = StreamRef::try_from(stream).unwrap();
        let head = self.store.head(sref).await.unwrap().next_sequence;
        let created = EventPage {
            sequence: Some(Sequence::at(head)),
            body: Some(event_page::Body::MetaEvent(MetaEvent {
                kind: Some(meta_event::Kind::Created(EditionCreated { parent: None })),
            })),
            ..EventPage::default()
        };
        let pages = [created];
        let forked = self
            .store
            .write(Write::append(sref.aggregate, sref, head, &pages));
        forked.await.unwrap();
    }
}

mod memory {
    use super::InMemory;
    crate::positions_contract!(#[tokio::test], InMemory);
}

mod durable {
    use super::InStore;
    crate::positions_contract!(#[tokio::test], InStore::default());
}

fn stream(edition: Option<&str>) -> Cover {
    Cover {
        aggregate: "tracked".to_string(),
        root: Some(Uuid::from_bytes([1; 16])),
        edition: edition.map(str::to_string),
    }
}

#[test]
fn a_memory_tracker_is_not_atomic_with_outputs_and_a_durable_one_is() {
    assert!(!MemoryPositions::new().atomic_with_outputs());
    let store = MemoryStore::default();
    let durable = DurablePositions::new(&store);
    assert!(durable.atomic_with_outputs());
}

#[tokio::test]
async fn a_memory_tracker_tells_a_stream_from_the_same_stream_in_an_edition() {
    let tracker = MemoryPositions::new();
    tracker.record("feed", &stream(None), (0, 4)).await.unwrap();
    assert_eq!(tracker.marks("feed").await, Ok(vec![(stream(None), 4)]));
}

/// WHY: a tracker behind an `Arc<dyn Positions>` must be `'static`, so it
/// owns its store; the marks it records are the store's own.
#[tokio::test]
async fn an_owning_durable_tracker_records_in_the_store_it_owns() {
    let store = Arc::new(MemoryStore::default());
    let owning: Arc<dyn Positions> = Arc::new(DurablePositions::owning(Arc::clone(&store)));
    owning.record("feed", &stream(None), (0, 4)).await.unwrap();
    assert_eq!(
        DurablePositions::new(&*store).marks("feed").await,
        Ok(vec![(stream(None), 4)])
    );
}

#[tokio::test]
async fn a_serve_beginning_leaves_a_durable_tracker_alone() {
    let store = MemoryStore::default();
    let durable = DurablePositions::new(&store);
    durable.record("feed", &stream(None), (0, 4)).await.unwrap();
    durable.begin();
    assert_eq!(durable.marks("feed").await, Ok(vec![(stream(None), 4)]));
}

// ---------------------------------------------------------------- broken trackers

mod broken {
    use std::future::Future;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::task::Poll;

    use angzarr_ports::BoxFuture;

    use super::*;
    use crate::contract::positions as kit;

    /// What a tracker gets wrong.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Flaw {
        Honest,
        /// It records nothing.
        Forgets,
        /// It keys a mark by stream alone.
        IgnoresName,
        /// It keys a mark by subscription alone.
        IgnoresStream,
        /// A mark recorded as 0 is kept as it was.
        IgnoresZero,
        /// A serve beginning leaves it as it was, though it does not outlive it.
        KeepsAcrossServes,
        /// Its harness says it outlives the serve, and it loses its marks
        /// between trackers.
        ClaimsToResume,
        /// It says it is atomic with outputs, and loses its marks between
        /// trackers.
        ClaimsAtomic,
        /// It lists no marks, whatever it holds.
        ListsNothing,
        /// It keys a mark by aggregate and root, not by edition.
        IgnoresEdition,
        /// It moves a mark from wherever it stands, whatever it was read at.
        Unconditional,
    }

    /// `stream` on main's timeline, whatever its edition.
    fn main_of(stream: &Cover) -> Cover {
        Cover {
            edition: None,
            ..stream.clone()
        }
    }

    /// A memory tracker with a flaw.
    struct Bent {
        inner: MemoryPositions,
        flaw: Flaw,
    }

    impl Positions for Bent {
        fn atomic_with_outputs(&self) -> bool {
            self.flaw == Flaw::ClaimsAtomic
        }

        fn begin(&self) {
            if self.flaw != Flaw::KeepsAcrossServes {
                self.inner.begin();
            }
        }

        fn record<'a>(
            &'a self,
            name: &'a str,
            stream: &'a Cover,
            moved: (u64, u64),
        ) -> BoxFuture<'a, Result<(), StoreError>> {
            Box::pin(async move {
                match (self.flaw, moved.1) {
                    (Flaw::Forgets, _) | (Flaw::IgnoresZero, 0) => Ok(()),
                    (Flaw::IgnoresName, _) => self.inner.record("", stream, moved).await,
                    (Flaw::IgnoresStream, _) => {
                        self.inner.record(name, &Cover::default(), moved).await
                    }
                    (Flaw::IgnoresEdition, _) => {
                        self.inner.record(name, &main_of(stream), moved).await
                    }
                    (Flaw::Unconditional, to) => {
                        let at = self.inner.marks(name).await?;
                        let from = (at.into_iter())
                            .find(|(cover, _)| cover == stream)
                            .map_or(0, |(_, mark)| mark);
                        self.inner.record(name, stream, (from, to)).await
                    }
                    _ => self.inner.record(name, stream, moved).await,
                }
            })
        }

        fn marks<'a>(
            &'a self,
            name: &'a str,
        ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>> {
            Box::pin(async move {
                match self.flaw {
                    Flaw::ListsNothing => Ok(Vec::new()),
                    Flaw::IgnoresName => self.inner.marks("").await,
                    _ => self.inner.marks(name).await,
                }
            })
        }
    }

    struct Harness(Flaw);

    impl PositionsHarness for Harness {
        type Tracker<'h> = Bent;

        fn tracker(&self) -> Bent {
            Bent {
                inner: MemoryPositions::new(),
                flaw: self.0,
            }
        }

        fn outlives_the_serve(&self) -> bool {
            self.0 == Flaw::ClaimsToResume
        }
    }

    async fn panicked<F: Future<Output = ()>>(check: F) -> bool {
        let mut check = Box::pin(check);
        std::future::poll_fn(|cx| {
            match catch_unwind(AssertUnwindSafe(|| check.as_mut().poll(cx))) {
                Ok(Poll::Pending) => Poll::Pending,
                Ok(Poll::Ready(())) => Poll::Ready(false),
                Err(_) => Poll::Ready(true),
            }
        })
        .await
    }

    /// `check` must pass the honest tracker and fail one with `flaw`.
    async fn catches<F: Future<Output = ()>>(flaw: Flaw, check: impl Fn(Harness) -> F) {
        assert!(
            !panicked(check(Harness(Flaw::Honest))).await,
            "honest passes"
        );
        assert!(
            panicked(check(Harness(flaw))).await,
            "the flaw passes the check"
        );
    }

    #[tokio::test]
    async fn a_tracker_that_records_nothing_fails_the_first_check() {
        catches(
            Flaw::Forgets,
            kit::a_stream_starts_at_zero_and_holds_what_is_recorded,
        )
        .await;
    }

    #[tokio::test]
    async fn a_tracker_that_ignores_the_name_fails_the_per_subscription_check() {
        catches(
            Flaw::IgnoresName,
            kit::marks_are_per_subscription_and_per_stream,
        )
        .await;
    }

    #[tokio::test]
    async fn a_tracker_that_ignores_the_stream_fails_the_per_stream_check() {
        catches(
            Flaw::IgnoresStream,
            kit::marks_are_per_subscription_and_per_stream,
        )
        .await;
    }

    #[tokio::test]
    async fn a_tracker_that_ignores_zero_fails_the_forgotten_check() {
        catches(Flaw::IgnoresZero, kit::a_mark_recorded_as_zero_is_forgotten).await;
    }

    /// Why: the hub opens the transport at the listed marks, so a tracker
    /// that holds marks and lists none re-offers every old sequence.
    #[tokio::test]
    async fn a_tracker_that_lists_no_marks_fails_the_listing_check() {
        catches(
            Flaw::ListsNothing,
            kit::marks_list_every_stream_a_subscription_holds_a_mark_on,
        )
        .await;
    }

    /// Why: an edition's stream is its own; a tracker keyed without the
    /// edition starts one edition at the other's mark.
    #[tokio::test]
    async fn a_tracker_that_ignores_the_edition_fails_the_per_edition_check() {
        catches(Flaw::IgnoresEdition, kit::marks_are_per_edition_stream).await;
    }

    #[tokio::test]
    async fn a_tracker_said_to_outlive_the_serve_that_loses_its_marks_fails_the_restart_check() {
        let check =
            kit::a_restart_lists_the_marks_where_they_outlive_the_serve_and_none_where_they_do_not;
        catches(Flaw::ClaimsToResume, check).await;
    }

    #[tokio::test]
    async fn a_tracker_that_keeps_marks_across_serves_fails_the_begin_check() {
        let check = kit::a_serve_beginning_clears_a_tracker_that_does_not_outlive_it;
        catches(Flaw::KeepsAcrossServes, check).await;
    }

    #[tokio::test]
    async fn a_tracker_atomic_with_outputs_that_loses_its_marks_fails_the_capability_check() {
        catches(
            Flaw::ClaimsAtomic,
            kit::a_tracker_atomic_with_outputs_lists_its_marks_after_a_restart,
        )
        .await;
    }

    /// Why: two instances of one subscription record from the mark each
    /// read; a tracker that moves a mark from wherever it stands lets the
    /// slower one undo the faster one's work.
    #[tokio::test]
    async fn a_tracker_that_records_unconditionally_fails_the_conditional_check() {
        catches(
            Flaw::Unconditional,
            kit::a_mark_moves_only_from_the_mark_it_was_read_at,
        )
        .await;
    }

    #[test]
    fn every_positions_check_has_a_broken_tracker_test() {
        let source = include_str!("positions.test.rs");
        for check in kit::CHECKS {
            assert!(
                source.contains(&format!("kit::{check}")),
                "{check} has no broken tracker"
            );
        }
    }
}
