//! [`KernelEditions`] as the edge's command half: EndEdition through the
//! kernel, and no input served.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_coordinator::angzarr_coordinator_base::Code;
use angzarr_coordinator::{Commands, Reach, Served};
use angzarr_embedded::angzarr_ports::{
    is_ended, Cause, Editions, EventRead, EventStore as _, StoreError, StreamRef, Uuid, Write,
};
use angzarr_embedded::testing::{MemoryStore, Ready as _, Samples};
use angzarr_embedded::v1::{
    event_page, meta_event, CommandBook, EditionCreated, EditionSummary, EventMeta, EventPage,
    MetaEvent, ReferenceBook, Sequence,
};
use angzarr_embedded::{OnRetryable, Sampled, Wait};

use super::KernelEditions;

/// Stream `root` of `player`, forked into `edition` by its one
/// `EditionCreated` page.
fn fork(store: &MemoryStore, root: u8, edition: &'static str) -> StreamRef<'static> {
    let forked = StreamRef {
        aggregate: "player",
        root: Uuid::from_bytes([root; 16]),
        edition: Some(edition),
    };
    let created = EventPage {
        sequence: Some(Sequence::at(0)),
        body: Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(EditionCreated { parent: None })),
        })),
        meta: None,
    };
    store
        .write(Write::append("player", forked, 0, &[created]))
        .ready()
        .expect("forked");
    forked
}

/// The `EditionEnded` pages of `stream`.
fn ended(store: &MemoryStore, stream: StreamRef<'_>) -> Vec<EventPage> {
    let read = EventRead::read(store, stream, 0, None)
        .ready()
        .expect("read");
    read.pages.into_iter().filter(is_ended).collect()
}

/// A sampler counting its samples, each from `Samples` at 1_700_000_000.
fn sampler() -> (
    impl Fn() -> Sampled + Send + Sync + 'static,
    Arc<Mutex<Samples>>,
) {
    let samples = Arc::new(Mutex::new(Samples::starting_at(1_700_000_000)));
    let taken = Arc::clone(&samples);
    (move || taken.lock().unwrap().next_sample(), samples)
}

/// Why: EndEdition through the adapter ends every forked stream of the
/// edition once (decision 14.129), its `EditionEnded` stamped with a
/// sample taken for that call; a second call ends none and is no failure.
#[test]
fn end_edition_ends_each_forked_stream_once_sampled_afresh_each_call() {
    let store = MemoryStore::new();
    let (one, two) = (fork(&store, 1, "what-if"), fork(&store, 2, "what-if"));
    let other = fork(&store, 3, "elsewhere");
    let (sample, samples) = sampler();
    let editions = KernelEditions::new(store.clone(), sample);

    editions
        .end_edition("what-if".to_string())
        .ready()
        .expect("ended");
    for stream in [one, two] {
        let pages = ended(&store, stream);
        assert_eq!(pages.len(), 1, "{stream:?}");
        let meta = pages[0].meta.clone().unwrap_or_default();
        assert_eq!(meta.recorded_at.map(|t| t.seconds), Some(1_700_000_001));
        assert_eq!(meta.correlation_id, Some(Samples::command_id(1)));
    }
    assert!(
        ended(&store, other).is_empty(),
        "another edition is untouched"
    );

    editions
        .end_edition("what-if".to_string())
        .ready()
        .expect("again");
    assert_eq!(ended(&store, one).len(), 1, "never ended twice");
    let taken = samples.lock().unwrap().next_sample();
    assert_eq!(taken.now.seconds, 1_700_000_003, "one sample per call");
}

/// Why: an edition no stream is forked in is NOT_FOUND (C-1055), and an
/// empty name is the caller's to fix; neither writes.
#[test]
fn an_unknown_edition_is_not_found_and_an_empty_name_invalid() {
    let store = MemoryStore::new();
    let forked = fork(&store, 1, "what-if");
    let (sample, _) = sampler();
    let editions = KernelEditions::new(store.clone(), sample);
    let unknown = editions.end_edition("never".to_string()).ready();
    assert_eq!(unknown.map_err(|c| c.code), Err(Code::NotFound));
    let empty = editions.end_edition(String::new()).ready();
    assert_eq!(empty.map_err(|c| c.code), Err(Code::InvalidArgument));
    assert!(ended(&store, forked).is_empty());
}

/// A store whose EndEdition fails unavailable `failing` times, then is the
/// memory store's.
struct Flaky {
    store: MemoryStore,
    failing: AtomicU32,
}

impl Editions for Flaky {
    async fn list_editions(&self) -> Result<Vec<EditionSummary>, StoreError> {
        self.store.list_editions().await
    }

    async fn end_edition(&self, name: &str, meta: &EventMeta) -> Result<u64, StoreError> {
        let left = self.failing.load(Ordering::SeqCst);
        if left > 0 {
            self.failing.store(left - 1, Ordering::SeqCst);
            return Err(StoreError::Unavailable(Cause::new("flaky", [])));
        }
        self.store.end_edition(name, meta).await
    }
}

/// A wait that is over at once, counting the backoffs it was asked for.
#[derive(Default)]
struct Instant {
    waits: AtomicU32,
}

impl Wait for Instant {
    fn wait(
        &self,
        _backoff: Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        self.waits.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.0
    }
}

/// Why: the store failing to answer is retried as the kernel is told
/// (`on_retryable`), each backoff waited out by the application's wait
/// (`wait_with`); once the retries are spent, the caller is answered the
/// spec's STORE_UNAVAILABLE, UNAVAILABLE, and calls again.
#[test]
fn a_store_unavailable_is_retried_as_told_then_answered_unavailable() {
    let store = MemoryStore::new();
    let forked = fork(&store, 1, "what-if");
    let once = OnRetryable {
        max_retries: 1,
        ..OnRetryable::default()
    };
    let wait = Arc::new(Instant::default());
    let editions = |failing| {
        let (sample, _) = sampler();
        let flaky = Flaky {
            store: store.clone(),
            failing: AtomicU32::new(failing),
        };
        KernelEditions::new(flaky, sample)
            .on_retryable(once)
            .wait_with(wait.clone())
    };

    let spent = editions(2).end_edition("what-if".to_string()).ready();
    let refused = spent.expect_err("two failures, one retry");
    assert_eq!(refused.code, Code::Unavailable);
    assert_eq!(refused.key, "ANGZARR_REASON_STORE_UNAVAILABLE");
    assert!(ended(&store, forked).is_empty());
    assert_eq!(wait.waits.load(Ordering::SeqCst), 1);

    editions(1)
        .end_edition("what-if".to_string())
        .ready()
        .expect("retried");
    assert_eq!(ended(&store, forked).len(), 1);
    assert_eq!(wait.waits.load(Ordering::SeqCst), 2);
}

/// Why: the adapter serves no aggregate's inputs: it reaches none, and a
/// command or a fact that got past the gate is refused as not served,
/// UNIMPLEMENTED, never handled.
#[test]
fn no_input_is_served() {
    let (sample, _) = sampler();
    let editions = KernelEditions::new(MemoryStore::new(), sample);
    assert_eq!(editions.reach("player"), Reach::None);
    let handled = editions.handle(CommandBook::default()).ready();
    let recorded = editions.record(ReferenceBook::default()).ready();
    for refused in [handled.map(|_| ()), recorded.map(|_| ())] {
        let refused = refused.expect_err("not served");
        assert_eq!(refused.code, Code::Unimplemented);
        assert_eq!(refused.key, "DISTRIBUTED_REASON_COMMANDS_NOT_SERVED");
    }
    assert_eq!(
        editions.unknown_aggregate("player").key,
        "DISTRIBUTED_REASON_COMMANDS_NOT_SERVED"
    );
}
