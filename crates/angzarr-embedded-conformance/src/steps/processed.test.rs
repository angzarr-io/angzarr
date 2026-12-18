//! processed_state.feature: the record a projector's or a policy's driver
//! keeps of what its handler processed (angzarr-ports' `Processed`, its
//! positions), which a purge never touches (decision 14.68). A projector
//! here is a recording one, caught up stored, or run inline when an event
//! of its stream arrives; a policy is caught up by a catch-up the operator
//! triggers (`Kernel::catch_up`), which passes a purged stream's tombstone.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_bus::DurablePositions;
use angzarr_embedded::angzarr_ports::{ListStreams as _, Processed as _};
use angzarr_embedded::angzarr_router::error::{CodedError, RetryableStatus};
use angzarr_embedded::v1::{Cover, EventBook};
#[cfg(feature = "purge")]
use angzarr_embedded::Purge as _;
use angzarr_embedded::{CatchUp, EventStore as _, StreamRef, Write};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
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
    /// The sequence every run holding it fails on, if any.
    pub(crate) fails_at: Option<u64>,
}

impl Projected {
    /// The handler that records into it, under `name`.
    pub(crate) fn recording(&self, name: &str) -> Recording {
        Recording {
            name: name.to_string(),
            books: Arc::clone(&self.books),
            fails: Arc::clone(&self.fails),
            fails_on: self.fails_on.clone(),
            fails_at: self.fails_at,
        }
    }
}

/// The projector handler that records what it is handed.
pub(crate) struct Recording {
    name: String,
    books: Arc<Mutex<Vec<EventBook>>>,
    fails: Arc<Mutex<Option<CodedError>>>,
    fails_on: Option<String>,
    fails_at: Option<u64>,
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
        let at = |sequence: &u64| (book.pages.iter()).any(|p| p.plain_sequence() == *sequence);
        if let Some(sequence) = self.fails_at.as_ref().filter(|s| at(s)) {
            return Err(CodedError::bug(
                "VIEW_CANNOT_PROJECT",
                [("sequence".to_string(), sequence.to_string())],
            ));
        }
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

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)" that has processed order "([\w-]+)" to sequence (\d+)$"#,
        |w, c| {
            projector_processed(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" translating from "([\w-]+)" to "([\w-]+)" that has processed order "([\w-]+)" to sequence (\d+)$"#,
        |w, c| {
            policy_processed(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    when(r#"^"(\w+)" catches up$"#, |w, c| {
        Box::pin(async move { catches_up(w, c.arg(0)).await })
    }),
    then(
        r#"^"(\w+)" is handed the tombstone of order "([\w-]+)" at sequence (\d+)(, and answers nothing)?$"#,
        |w, c| {
            handed_tombstone(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed the tombstone of order "([\w-]+)" at sequence (\d+), then the event at sequence (\d+)$"#,
        |w, c| {
            handed_tombstone_then(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed nothing of order "([\w-]+)"$"#,
        |w, c| {
            handed_nothing(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^(?:the|after its affirmative answer the) record of "(\w+)" (?:still )?holds order "([\w-]+)" at (?:next_)?sequence (\d+)$"#,
        |w, c| {
            still_holds(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^the coordinator builds the Projection with cover order "([\w-]+)", projector "(\w+)" and next_sequence (\d+)$"#,
        |w, c| {
            builds_projection(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" is destroyed: its last event is a tombstone at sequence (\d+)$"#,
        |w, c| {
            destroyed(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r#"^order "([\w-]+)" is still listed$"#, |w, c| {
        still_listed(w, c.arg(0));
        done()
    }),
    when(r#"^an event is appended to order "([\w-]+)"$"#, |w, c| {
        appended(w, c.arg(0));
        done()
    }),
    then(
        r#"^order "([\w-]+)" holds an event at sequence (\d+) after the tombstone$"#,
        |w, c| {
            holds_after(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" holds one tombstone, at sequence (\d+)$"#,
        |w, c| {
            one_tombstone(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" holds tombstones at sequences (\d+) and (\d+)$"#,
        |w, c| {
            two_tombstones(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" is forked into edition "([\w-]+)" with one event of its own$"#,
        |w, c| {
            forked(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(r#"^edition "([\w-]+)" is ended$"#, |w, c| {
        Box::pin(async move { edition_is_ended(w, c.arg(0)).await })
    }),
    then(
        r#"^(?:the purge succeeds, and )?the edition "([\w-]+)" of order "([\w-]+)" ends with a tombstone(?: at sequence (\d+))?$"#,
        |w, c| {
            edition_ends(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" in main still holds events at sequences 0 to (\d+)$"#,
        |w, c| {
            main_still_holds(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^"(\w+)"'s React is not called for order "([\w-]+)"$"#,
        |w, c| {
            react_not_called(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^a projector "(\w+)" of (?:aggregate "([\w-]+)"|aggregates "([\w-]+)" and "([\w-]+)")$"#,
        |w, c| {
            projector_of(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" holds events at sequences 0 to (\d+)$"#,
        |w, c| {
            order_holds(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" and payment "([\w-]+)" each record events$"#,
        |w, c| {
            each_record(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^"(\w+)" has processed order "([\w-]+)" to next_sequence (\d+)$"#,
        |w, c| {
            has_processed(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^"(\w+)" (answers UNAVAILABLE|answers INTERNAL|does not answer before its deadline) for its next run$"#,
        |w, c| {
            fails_next_run(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    when(
        r#"^the coordinator delivers (?:the run of sequences (\d+) to (\d+) )?to "(\w+)"(?: and it answers a projection)?$"#,
        |w, c| Box::pin(async move { delivers_run(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    then(
        r#"^the run of sequences (\d+) to (\d+) is delivered to "(\w+)" again$"#,
        |w, c| Box::pin(async move { delivered_again(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    then(
        r"^each Project call holds pages of one stream only, in sequence order$",
        |w, _| {
            one_stream_each(w);
            done()
        },
    ),
    then(
        r"^no order is promised between the order stream's runs and the payment stream's runs$",
        |w, _| Box::pin(no_order_promised(w)),
    ),
];

/// This module's steps that only a build with `purge` runs, bound.
#[cfg(feature = "purge")]
pub(crate) const PURGE_STEPS: &[Binding<Coordinator>] = &[
    when(r#"^order "([\w-]+)" is purged$"#, |w, c| {
        purged(w, c.arg(0));
        done()
    }),
    given(
        r#"^order "([\w-]+)" is purged(?: while "\w+" is not running)?$"#,
        |w, c| {
            purged_given(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^the edition "([\w-]+)" of order "([\w-]+)" is purged$"#,
        |w, c| {
            edition_purged(w, c.arg(0), c.arg(1));
            done()
        },
    ),
];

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
pub(crate) fn purged(w: &mut Coordinator, order: String) {
    let cover = w.cover("order", &order);
    let stream = StreamRef::try_from(&cover).unwrap();
    let head = futures_ready(w.store.head(stream)).next_sequence;
    futures_ready(w.store.purge(stream, head));
}

#[cfg(feature = "purge")]
fn purged_given(w: &mut Coordinator, order: String) {
    purged(w, order);
}

pub(crate) async fn catches_up(w: &mut Coordinator, name: String) {
    match w.projectors.get(&name).cloned() {
        Some(projected) => catch_up(w, &name, &projected).await,
        None => {
            w.catch_up_all().await;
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

/// The books `name`, a projector, a process manager or a policy, was
/// handed of `cover`.
pub(crate) fn handed(w: &Coordinator, name: &str, cover: &Cover) -> Vec<EventBook> {
    let managed = crate::tests::pm_events::manager_books(w, name);
    let books = match (w.projectors.get(name), managed) {
        (Some(projected), _) => projected.books.lock().unwrap().clone(),
        (None, Some(books)) => books,
        (None, None) => {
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

/// The tombstone first, then the event after it, as one stream's
/// catch-up hands them.
fn handed_tombstone_then(w: &mut Coordinator, name: String, order: String, n: u64, next: u64) {
    let cover = w.cover("order", &order);
    let pages: Vec<_> = (handed(w, &name, &cover).into_iter())
        .flat_map(|book| book.pages)
        .collect();
    let sequences: Vec<u64> = pages.iter().map(|p| p.plain_sequence()).collect();
    assert_eq!(sequences, [n, next], "the tombstone, then the event");
    assert!(angzarr_embedded::angzarr_ports::tombstone::is(&pages[0]));
}

fn handed_nothing(w: &mut Coordinator, name: String, order: String) {
    let cover = w.cover("order", &order);
    assert_eq!(handed(w, &name, &cover), []);
}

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

fn still_listed(w: &mut Coordinator, order: String) {
    let cover = w.cover("order", &order);
    let listed = futures_ready(w.store.list_streams(None));
    assert!(listed.iter().any(|(listed, _)| *listed == cover));
}

fn appended(w: &mut Coordinator, order: String) {
    let cover = w.cover("order", &order);
    w.write(&cover, &["Happened"]);
}

fn holds_after(w: &mut Coordinator, order: String, n: u64) {
    let cover = w.cover("order", &order);
    let pages = stored(w, &cover);
    let last = pages.last().expect("a stream");
    assert_eq!(last.plain_sequence(), n);
    assert!(!angzarr_embedded::angzarr_ports::tombstone::is(last));
}

fn one_tombstone(w: &mut Coordinator, order: String, n: u64) {
    let cover = w.cover("order", &order);
    assert_eq!(tombstones(&stored(w, &cover)), [n]);
}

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
fn edition_purged(w: &mut Coordinator, edition: String, order: String) {
    let cover = in_edition(w, &order, &edition);
    let stream = StreamRef::try_from(&cover).unwrap();
    let head = futures_ready(w.store.head(stream)).next_sequence;
    futures_ready(w.store.purge(stream, head));
}

/// Edition `edition` ended through the kernel's EndEdition (decision
/// 14.129), as an application ends one.
async fn edition_is_ended(w: &mut Coordinator, edition: String) {
    let store = w.store.clone();
    w.end_edition(store, &edition).await;
    let ended = w.ended.last().expect("EndEdition answered");
    assert!(matches!(ended, Ok(n) if *n > 0), "{ended:?}");
}

/// The purge succeeded: the When step's purge panics on a refusal. An
/// ended stream's end stays, before its tombstone (decision 14.144).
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

fn main_still_holds(w: &mut Coordinator, order: String, last: u64) {
    let cover = w.cover("order", &order);
    let sequences: Vec<u64> = stored(w, &cover)
        .iter()
        .map(|p| p.plain_sequence())
        .collect();
    assert_eq!(sequences, (0..=last).collect::<Vec<_>>());
}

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

fn order_holds(w: &mut Coordinator, order: String, last: usize) {
    let cover = w.cover("order", &order);
    w.write(&cover, &vec!["Happened"; last + 1]);
}

fn each_record(w: &mut Coordinator, order: String, payment: String) {
    for cover in [w.cover("order", &order), w.cover("payment", &payment)] {
        w.write(&cover, &["Happened", "Happened"]);
    }
}

fn has_processed(w: &mut Coordinator, name: String, order: String, n: u64) {
    let cover = w.cover("order", &order);
    let stream = StreamRef::try_from(&cover).unwrap();
    let marked = angzarr_embedded::testing::mark(&w.store, &name, stream, n);
    futures_ready(marked);
}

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

async fn delivers_run(w: &mut Coordinator, first: String, last: String, name: String) {
    if crate::tests::own_position::declares(w, &name) {
        let run = |at: String| at.parse::<u64>().expect("a run's bound");
        let (first, last) = (run(first), run(last));
        return crate::tests::own_position::delivers(w, first, last, name).await;
    }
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
