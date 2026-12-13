//! processed_state.feature: the record a projector's or a policy's driver
//! keeps of what its handler processed (angzarr-ports' `Processed`, its
//! positions), which a purge never touches (decision 14.68). A projector
//! here is a recording one, caught up stored; a policy is caught up by the
//! kernel's resume, which first tells it of the streams gone.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_bus::DurablePositions;
use angzarr_embedded::angzarr_ports::{ListStreams as _, Processed as _};
use angzarr_embedded::angzarr_router::error::{CodedError, RetryableStatus};
use angzarr_embedded::v1::{Cover, EventBook};
#[cfg(feature = "purge")]
use angzarr_embedded::Purge as _;
use angzarr_embedded::{CatchUp, EventStore as _, StreamRef, Write};
use cucumber::{given, then, when};

use crate::tests::policy::locked;
use crate::tests::world::Coordinator;

/// A catch-up projector a scenario declares: its source aggregate, and every
/// book it was handed.
#[derive(Clone, Default)]
pub(crate) struct Projected {
    pub(crate) aggregates: Vec<String>,
    pub(crate) books: Arc<Mutex<Vec<EventBook>>>,
    /// What it answers its next run with instead of a projection.
    pub(crate) fails: Arc<Mutex<Option<CodedError>>>,
    /// The event type every run holding one fails on, if any.
    pub(crate) fails_on: Option<String>,
}

impl Projected {
    /// The handler that records into it, under `name`.
    pub(crate) fn recording(&self, name: &str) -> Recording {
        Recording {
            name: name.to_string(),
            books: Arc::clone(&self.books),
            fails: Arc::clone(&self.fails),
            fails_on: self.fails_on.clone(),
        }
    }
}

/// The projector handler that records what it is handed.
pub(crate) struct Recording {
    name: String,
    books: Arc<Mutex<Vec<EventBook>>>,
    fails: Arc<Mutex<Option<CodedError>>>,
    fails_on: Option<String>,
}

impl angzarr_embedded::ProjectorHandler for Recording {
    fn name(&self) -> &str {
        &self.name
    }

    async fn dispatch(
        &self,
        request: &angzarr_embedded::angzarr_router::cpb::ProjectRequest,
    ) -> Result<
        angzarr_embedded::angzarr_router::cpb::ProjectResponse,
        angzarr_embedded::angzarr_router::error::CodedError,
    > {
        let book = request.events.clone().unwrap_or_default();
        self.books.lock().unwrap().push(book.clone());
        if let Some(error) = self.fails.lock().unwrap().take() {
            return Err(error);
        }
        let holds = |name: &String| {
            (book.pages.iter())
                .filter_map(angzarr_embedded::angzarr_router::page_event)
                .any(|event| crate::tests::policy::bare(event) == *name)
        };
        if let Some(name) = self.fails_on.as_ref().filter(|name| holds(name)) {
            return Err(CodedError::bug(
                "VIEW_CANNOT_PROJECT",
                [("type".to_string(), name.clone())],
            ));
        }
        Ok(angzarr_embedded::angzarr_router::cpb::ProjectResponse::default())
    }
}

/// Order `name`'s stream, `n` events long, with `handler`'s position at its
/// end: what the handler has processed.
fn processed_to(w: &mut Coordinator, handler: &str, name: &str, n: usize) -> Cover {
    let cover = w.cover("order", name);
    let names = vec!["Happened"; n];
    w.write(&cover, &names);
    let stream = StreamRef::try_from(&cover).unwrap();
    let marked = angzarr_embedded::testing::mark(&w.store, handler, stream, n as u64);
    futures_ready(marked);
    cover
}

/// A future the in-memory store answers at once.
fn futures_ready<T>(
    future: impl std::future::Future<Output = Result<T, angzarr_embedded::StoreError>>,
) -> T {
    angzarr_embedded::testing::block_on_ready(future).expect("the in-memory store")
}

#[given(
    regex = r#"^a projector "(\w+)" of aggregate "([\w-]+)" that has processed order "([\w-]+)" to sequence (\d+)$"#
)]
fn projector_processed(
    w: &mut Coordinator,
    name: String,
    aggregate: String,
    order: String,
    n: usize,
) {
    w.projectors.insert(
        name.clone(),
        Projected {
            aggregates: vec![aggregate],
            ..Projected::default()
        },
    );
    processed_to(w, &name, &order, n);
}

#[given(
    regex = r#"^a policy "(\w+)" translating from "([\w-]+)" to "([\w-]+)" that has processed order "([\w-]+)" to sequence (\d+)$"#
)]
fn policy_processed(
    w: &mut Coordinator,
    name: String,
    input: String,
    output: String,
    order: String,
    n: usize,
) {
    w.policy(&name, &input, &output);
    processed_to(w, &name, &order, n);
}

#[cfg(feature = "purge")]
#[when(regex = r#"^order "([\w-]+)" is purged$"#)]
fn purged(w: &mut Coordinator, order: String) {
    let cover = w.cover("order", &order);
    let stream = StreamRef::try_from(&cover).unwrap();
    let head = futures_ready(w.store.head(stream)).next_sequence;
    futures_ready(w.store.purge(stream, head));
}

#[cfg(feature = "purge")]
#[given(regex = r#"^order "([\w-]+)" is purged(?: while "\w+" is not running)?$"#)]
fn purged_given(w: &mut Coordinator, order: String) {
    purged(w, order);
}

#[when(regex = r#"^"(\w+)" catches up$"#)]
pub(crate) async fn catches_up(w: &mut Coordinator, name: String) {
    match w.projectors.get(&name).cloned() {
        Some(projected) => catch_up(w, &name, &projected).await,
        None => {
            let resumed = w.resume().await;
            w.resumed.push(resumed);
        }
    }
}

/// One catch-up step of `projected`, under `name`, its positions on the
/// store: every stream of its sources, in the order it names them, handed
/// what it is owed.
async fn catch_up(w: &Coordinator, name: &str, projected: &Projected) {
    let recording = projected.recording(name);
    let registry = w.registry();
    let sources: Vec<&str> = projected.aggregates.iter().map(String::as_str).collect();
    let store = w.store.clone();
    let tracker = Arc::new(DurablePositions::owning(Arc::new(store.clone())));
    let mut catch_up = CatchUp::tracked(&sources, recording, tracker).unwrap();
    catch_up
        .step(&store, registry.catalog())
        .await
        .expect("the catch-up steps");
}

/// The books `name`, a projector or a policy, was handed of `cover`.
fn handed(w: &Coordinator, name: &str, cover: &Cover) -> Vec<EventBook> {
    let books = match w.projectors.get(name) {
        Some(projected) => projected.books.lock().unwrap().clone(),
        None => {
            let def = w
                .policies
                .iter()
                .find(|p| p.name == name)
                .expect("a policy");
            locked(&def.script).sources.clone()
        }
    };
    books
        .into_iter()
        .filter(|b| b.cover.as_ref() == Some(cover))
        .collect()
}

#[then(
    regex = r#"^"(\w+)" is handed the tombstone of order "([\w-]+)" at sequence (\d+)(, and answers nothing)?$"#
)]
fn handed_tombstone(w: &mut Coordinator, name: String, order: String, n: u64, nothing: String) {
    let cover = w.cover("order", &order);
    let books = handed(w, &name, &cover);
    let [book] = books.as_slice() else {
        panic!("one book: {books:?}");
    };
    let sequences: Vec<u64> = book.pages.iter().map(|p| p.plain_sequence()).collect();
    assert_eq!(sequences, [n], "the tombstone alone");
    assert!(angzarr_embedded::angzarr_ports::tombstone::is(
        &book.pages[0]
    ));
    if !nothing.is_empty() {
        let others: Vec<String> = (w.aggregates.keys())
            .filter(|d| d.as_str() != "order")
            .cloned()
            .collect();
        for aggregate in others {
            assert!(w.business(&aggregate).delivered().is_empty(), "{aggregate}");
        }
    }
}

#[then(regex = r#"^"(\w+)" is handed nothing of order "([\w-]+)"$"#)]
fn handed_nothing(w: &mut Coordinator, name: String, order: String) {
    let cover = w.cover("order", &order);
    assert_eq!(handed(w, &name, &cover), []);
}

#[then(
    regex = r#"^(?:the|after its affirmative answer the) record of "(\w+)" (?:still )?holds order "([\w-]+)" at (?:next_)?sequence (\d+)$"#
)]
fn still_holds(w: &mut Coordinator, name: String, order: String, n: u64) {
    let cover = w.cover("order", &order);
    let record = futures_ready(w.store.processed(&name));
    // A record with no mark for the stream holds it at its start, 0.
    let unmarked = n == 0 && !record.iter().any(|(marked, _)| *marked == cover);
    assert!(unmarked || record.contains(&(cover, n)), "{record:?}");
}

/// The Projection the coordinator builds from an affirmative answer
/// (projectors.md section 5): the run's cover, the projector's registered name,
/// and next_sequence the run's last page's sequence plus one. On the
/// catch-up path this scenario drives the kernel keeps it as the
/// projector's position, under the name the projector registered with
/// (`Kernel::handle_sync` builds it as a value too, for a book its own call
/// committed): the run handed was the cover's, its last page is the one
/// before next_sequence, and the named projector's record holds the cover
/// there.
#[then(
    regex = r#"^the coordinator builds the Projection with cover order "([\w-]+)", projector "(\w+)" and next_sequence (\d+)$"#
)]
fn builds_projection(w: &mut Coordinator, order: String, name: String, n: u64) {
    let cover = w.cover("order", &order);
    let books = w.projectors[&name].books.lock().unwrap().clone();
    let run = books.last().expect("a run handed");
    assert_eq!(run.cover.as_ref(), Some(&cover), "the run's cover");
    let last = run.pages.last().map(|p| p.plain_sequence());
    assert_eq!(last.map(|l| l + 1), Some(n), "the run's last page plus one");
    still_holds(w, name, order, n);
}

/// `order`'s stream as the store holds it: every page.
fn stored(w: &Coordinator, cover: &Cover) -> Vec<angzarr_embedded::v1::EventPage> {
    let stream = StreamRef::try_from(cover).unwrap();
    futures_ready(w.store.read(stream, 0, None)).pages
}

fn tombstones(pages: &[angzarr_embedded::v1::EventPage]) -> Vec<u64> {
    (pages.iter())
        .filter(|p| angzarr_embedded::angzarr_ports::tombstone::is(p))
        .map(|p| p.plain_sequence())
        .collect()
}

#[then(
    regex = r#"^order "([\w-]+)" is destroyed: its last event is a tombstone at sequence (\d+)$"#
)]
fn destroyed(w: &mut Coordinator, order: String, n: u64) {
    let cover = w.cover("order", &order);
    let pages = stored(w, &cover);
    let last = pages.last().expect("a stream");
    assert!(
        angzarr_embedded::angzarr_ports::tombstone::is(last),
        "{last:?}"
    );
    assert_eq!(last.plain_sequence(), n);
}

#[then(regex = r#"^order "([\w-]+)" is still listed$"#)]
fn still_listed(w: &mut Coordinator, order: String) {
    let cover = w.cover("order", &order);
    assert!(futures_ready(w.store.list_streams(None)).contains(&cover));
}

#[when(regex = r#"^an event is appended to order "([\w-]+)"$"#)]
fn appended(w: &mut Coordinator, order: String) {
    let cover = w.cover("order", &order);
    w.write(&cover, &["Happened"]);
}

#[then(regex = r#"^order "([\w-]+)" holds an event at sequence (\d+) after the tombstone$"#)]
fn holds_after(w: &mut Coordinator, order: String, n: u64) {
    let cover = w.cover("order", &order);
    let pages = stored(w, &cover);
    let last = pages.last().expect("a stream");
    assert_eq!(last.plain_sequence(), n);
    assert!(!angzarr_embedded::angzarr_ports::tombstone::is(last));
}

#[then(regex = r#"^order "([\w-]+)" holds one tombstone, at sequence (\d+)$"#)]
fn one_tombstone(w: &mut Coordinator, order: String, n: u64) {
    let cover = w.cover("order", &order);
    assert_eq!(tombstones(&stored(w, &cover)), [n]);
}

#[then(regex = r#"^order "([\w-]+)" holds tombstones at sequences (\d+) and (\d+)$"#)]
fn two_tombstones(w: &mut Coordinator, order: String, a: u64, b: u64) {
    let cover = w.cover("order", &order);
    assert_eq!(tombstones(&stored(w, &cover)), [a, b]);
}

/// `order` in `edition`.
fn in_edition(w: &Coordinator, order: &str, edition: &str) -> Cover {
    Cover {
        edition: Some(edition.to_string()),
        ..w.cover("order", order)
    }
}

#[given(
    regex = r#"^order "([\w-]+)" is forked into edition "([\w-]+)" with one event of its own$"#
)]
fn forked(w: &mut Coordinator, order: String, edition: String) {
    let cover = in_edition(w, &order, &edition);
    let head = futures_ready(w.store.head(StreamRef::try_from(&cover).unwrap())).next_sequence;
    let fork = angzarr_embedded::v1::EventPage {
        sequence: Some(angzarr_embedded::v1::Sequence::at(head)),
        body: Some(angzarr_embedded::v1::event_page::Body::MetaEvent(
            angzarr_embedded::v1::MetaEvent {
                kind: Some(angzarr_embedded::v1::meta_event::Kind::Created(
                    angzarr_embedded::v1::EditionCreated { parent: None },
                )),
            },
        )),
        ..Default::default()
    };
    let stream = StreamRef::try_from(&cover).unwrap();
    futures_ready(
        w.store
            .write(Write::append(stream.aggregate, stream, head, &[fork])),
    );
    w.write(&cover, &["Happened"]);
}

#[cfg(feature = "purge")]
#[when(regex = r#"^the edition "([\w-]+)" of order "([\w-]+)" is purged$"#)]
fn edition_purged(w: &mut Coordinator, edition: String, order: String) {
    let cover = in_edition(w, &order, &edition);
    let stream = StreamRef::try_from(&cover).unwrap();
    let head = futures_ready(w.store.head(stream)).next_sequence;
    futures_ready(w.store.purge(stream, head));
}

/// Edition `edition` ended through the kernel's EndEdition (decision
/// 14.129), as an application ends one.
#[given(regex = r#"^edition "([\w-]+)" is ended$"#)]
async fn edition_is_ended(w: &mut Coordinator, edition: String) {
    let store = w.store.clone();
    w.end_edition(store, &edition).await;
    let ended = w.ended.last().expect("EndEdition answered");
    assert!(matches!(ended, Ok(n) if *n > 0), "{ended:?}");
}

/// The purge succeeded: the When step's purge panics on a refusal. An
/// ended stream's end stays, before its tombstone (decision 14.144).
#[then(
    regex = r#"^(?:the purge succeeds, and )?the edition "([\w-]+)" of order "([\w-]+)" ends with a tombstone(?: at sequence (\d+))?$"#
)]
fn edition_ends(w: &mut Coordinator, edition: String, order: String, n: String) {
    let cover = in_edition(w, &order, &edition);
    let pages = stored(w, &cover);
    let last = pages.last().expect("a stream");
    assert!(
        angzarr_embedded::angzarr_ports::tombstone::is(last),
        "{last:?}"
    );
    if let Ok(n) = n.parse::<u64>() {
        assert_eq!(last.plain_sequence(), n);
    }
    assert!(
        pages.iter().any(angzarr_embedded::angzarr_ports::is_fork),
        "its fork is kept"
    );
}

#[then(regex = r#"^order "([\w-]+)" in main still holds events at sequences 0 to (\d+)$"#)]
fn main_still_holds(w: &mut Coordinator, order: String, last: u64) {
    let cover = w.cover("order", &order);
    let sequences: Vec<u64> = stored(w, &cover)
        .iter()
        .map(|p| p.plain_sequence())
        .collect();
    assert_eq!(sequences, (0..=last).collect::<Vec<_>>());
}

#[then(regex = r#"^"(\w+)"'s React is not called for order "([\w-]+)"$"#)]
fn react_not_called(w: &mut Coordinator, name: String, order: String) {
    let cover = w.cover("order", &order);
    let def = w
        .policies
        .iter()
        .find(|p| p.name == name)
        .expect("the policy");
    let sources = crate::tests::policy::locked(&def.script).sources.clone();
    assert!(
        sources.iter().all(|s| s.cover.as_ref() != Some(&cover)),
        "{sources:?}"
    );
}

#[given(
    regex = r#"^a projector "(\w+)" of (?:aggregate "([\w-]+)"|aggregates "([\w-]+)" and "([\w-]+)")$"#
)]
fn projector_of(w: &mut Coordinator, name: String, one: String, first: String, second: String) {
    let aggregates = match one.is_empty() {
        true => vec![first, second],
        false => vec![one],
    };
    w.projectors.insert(
        name,
        Projected {
            aggregates,
            ..Projected::default()
        },
    );
}

#[given(regex = r#"^order "([\w-]+)" holds events at sequences 0 to (\d+)$"#)]
fn order_holds(w: &mut Coordinator, order: String, last: usize) {
    let cover = w.cover("order", &order);
    w.write(&cover, &vec!["Happened"; last + 1]);
}

#[given(regex = r#"^order "([\w-]+)" and payment "([\w-]+)" each record events$"#)]
fn each_record(w: &mut Coordinator, order: String, payment: String) {
    for cover in [w.cover("order", &order), w.cover("payment", &payment)] {
        w.write(&cover, &["Happened", "Happened"]);
    }
}

#[given(regex = r#"^"(\w+)" has processed order "([\w-]+)" to next_sequence (\d+)$"#)]
fn has_processed(w: &mut Coordinator, name: String, order: String, n: u64) {
    let cover = w.cover("order", &order);
    let stream = StreamRef::try_from(&cover).unwrap();
    let marked = angzarr_embedded::testing::mark(&w.store, &name, stream, n);
    futures_ready(marked);
}

#[given(
    regex = r#"^"(\w+)" (answers UNAVAILABLE|answers INTERNAL|does not answer before its deadline) for its next run$"#
)]
fn fails_next_run(w: &mut Coordinator, name: String, failure: String) {
    // A deadline missed reaches the kernel as the port's DEADLINE_EXCEEDED.
    let error = match failure.as_str() {
        "answers UNAVAILABLE" => {
            CodedError::retryable_bug(RetryableStatus::Unavailable, "VIEW_STORE_UNAVAILABLE", [])
        }
        "answers INTERNAL" => CodedError::bug("VIEW_STORE_CORRUPT", []),
        _ => CodedError::retryable_bug(RetryableStatus::DeadlineExceeded, "PROJECTOR_DEADLINE", []),
    };
    let projected = w.projectors.get(&name).expect("the projector");
    *projected.fails.lock().unwrap() = Some(error);
}

#[when(
    regex = r#"^the coordinator delivers (?:the run of sequences (\d+) to (\d+) )?to "(\w+)"(?: and it answers a projection)?$"#
)]
async fn delivers_run(w: &mut Coordinator, first: String, last: String, name: String) {
    catches_up(w, name.clone()).await;
    if let (Ok(first), Ok(last)) = (first.parse::<u64>(), last.parse::<u64>()) {
        assert_eq!(last_run(w, &name), (first..=last).collect::<Vec<_>>());
    }
}

/// The sequences of the last book `name` was handed.
fn last_run(w: &Coordinator, name: &str) -> Vec<u64> {
    let books = w.projectors[name].books.lock().unwrap().clone();
    let book = books.last().expect("a run delivered");
    book.pages.iter().map(|p| p.plain_sequence()).collect()
}

#[then(regex = r#"^the run of sequences (\d+) to (\d+) is delivered to "(\w+)" again$"#)]
async fn delivered_again(w: &mut Coordinator, first: u64, last: u64, name: String) {
    catches_up(w, name.clone()).await;
    let run: Vec<u64> = (first..=last).collect();
    let books = w.projectors[&name].books.lock().unwrap().clone();
    let runs = books
        .iter()
        .filter(|b| {
            b.pages
                .iter()
                .map(|p| p.plain_sequence())
                .collect::<Vec<_>>()
                == run
        })
        .count();
    assert_eq!(runs, 2, "{books:?}");
}

#[then("each Project call holds pages of one stream only, in sequence order")]
fn one_stream_each(w: &mut Coordinator) {
    let books: Vec<EventBook> = w
        .projectors
        .values()
        .flat_map(|p| p.books.lock().unwrap().clone())
        .collect();
    let covers: BTreeSet<String> = books.iter().map(|b| format!("{:?}", b.cover)).collect();
    assert_eq!(covers.len(), 2, "each stream's run: {books:?}");
    for book in &books {
        let sequences: Vec<u64> = book.pages.iter().map(|p| p.plain_sequence()).collect();
        assert!(sequences.windows(2).all(|p| p[0] < p[1]), "{book:?}");
    }
}

/// Each stream's runs as `projected` was handed them, by stream, in the
/// order the streams were first handed.
fn runs_by_stream(projected: &Projected) -> Vec<(String, Vec<u64>)> {
    let books = projected.books.lock().unwrap().clone();
    let mut runs: Vec<(String, Vec<u64>)> = Vec::new();
    for book in books {
        let stream = format!("{:?}", book.cover);
        let sequences = book.pages.iter().map(|p| p.plain_sequence());
        match runs.iter_mut().find(|(s, _)| *s == stream) {
            Some((_, run)) => run.extend(sequences),
            None => runs.push((stream, sequences.collect())),
        }
    }
    runs
}

/// No order across the streams is promised, so a projector may be handed
/// either stream first: both orders are driven. The projector is caught up
/// again from nothing, under a name of its own, taking its sources the
/// other way round, so it is handed the streams in the other order; each
/// stream's run is the same either way, so what a stream's run holds does
/// not depend on the other stream's being handed before or after it.
#[then("no order is promised between the order stream's runs and the payment stream's runs")]
async fn no_order_promised(w: &mut Coordinator) {
    let (name, projected) = (w.projectors.iter())
        .find(|(_, p)| p.aggregates.len() == 2)
        .map(|(name, p)| (name.clone(), p.clone()))
        .expect("a projector of two aggregates");
    let other = format!("{name}InTheOtherOrder");
    let reversed = Projected {
        aggregates: projected.aggregates.iter().rev().cloned().collect(),
        ..Projected::default()
    };
    catch_up(w, &other, &reversed).await;
    let first = runs_by_stream(&projected);
    let second = runs_by_stream(&reversed);
    let streams = |runs: &[(String, Vec<u64>)]| -> Vec<String> {
        runs.iter().map(|(stream, _)| stream.clone()).collect()
    };
    let mut reordered = streams(&second);
    reordered.reverse();
    assert_eq!(streams(&first), reordered, "handed in both orders");
    let sorted = |mut runs: Vec<(String, Vec<u64>)>| {
        runs.sort();
        runs
    };
    assert_eq!(
        sorted(first),
        sorted(second),
        "each stream's run, either way"
    );
}
