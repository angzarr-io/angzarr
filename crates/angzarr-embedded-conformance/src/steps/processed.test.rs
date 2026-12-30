//! processed_state.feature: the record a projector's or a policy's driver
//! keeps of what its handler processed (angzarr-ports' `Processed`, its
//! positions), which a delete never touches (decision 14.68). A projector
//! here is a recording one, caught up stored, or run when an event
//! of its stream arrives; a policy is caught up by a catch-up the operator
//! triggers (`Kernel::catch_up`), which passes a deleted stream's tombstone.

use angzarr_embedded::angzarr_router::cpb::ProjectorService;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_ports::Processed as _;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::v1::{Cover, EventBook};
use angzarr_embedded::StreamRef;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business_process;
use crate::tests::hold::Hold;
use crate::tests::policy::locked;
use crate::tests::world::Coordinator;

/// A catch-up projector a scenario declares: its source aggregate, and every
/// book it was handed.
#[derive(Clone, Default)]
pub(crate) struct Projected {
    pub(crate) aggregates: Vec<String>,
    pub(crate) books: Arc<Mutex<Vec<EventBook>>>,
    /// How many runs it did not fail.
    pub(crate) handled: Arc<Mutex<usize>>,
    /// What it answers every run with, for as long as it is set.
    pub(crate) down: Arc<Mutex<Option<CodedError>>>,
    /// The event type every run holding one fails on, if any.
    pub(crate) fails_on: Option<String>,
    /// The sequence every run holding it fails on, if any.
    pub(crate) fails_at: Option<u64>,
    /// Its next run waits in the middle of it, if set.
    pub(crate) pauses: Arc<Mutex<Option<Arc<Midway>>>>,
    /// Where every run hangs, if set.
    pub(crate) hangs: Arc<Mutex<Option<Arc<Hold>>>>,
}

/// A run stopped in the middle of what it was handed.
#[derive(Default)]
pub(crate) struct Midway {
    /// Told once the run is there.
    pub(crate) reached: tokio::sync::Notify,
    /// What the run waits for.
    pub(crate) goes_on: tokio::sync::Notify,
}

impl Projected {
    /// The handler that records into it.
    pub(crate) fn recording(&self) -> Recording {
        Recording {
            books: Arc::clone(&self.books),
            handled: Arc::clone(&self.handled),
            down: Arc::clone(&self.down),
            fails_on: self.fails_on.clone(),
            fails_at: self.fails_at,
            pauses: Arc::clone(&self.pauses),
            hangs: Arc::clone(&self.hangs),
        }
    }
}

/// The projector handler that records what it is handed.
pub(crate) struct Recording {
    books: Arc<Mutex<Vec<EventBook>>>,
    handled: Arc<Mutex<usize>>,
    down: Arc<Mutex<Option<CodedError>>>,
    fails_on: Option<String>,
    fails_at: Option<u64>,
    pauses: Arc<Mutex<Option<Arc<Midway>>>>,
    hangs: Arc<Mutex<Option<Arc<Hold>>>>,
}

impl ProjectorService for Recording {
    fn project<'a>(
        &'a self,
        request: &'a angzarr_embedded::angzarr_router::cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<
        'a,
        Result<
            angzarr_embedded::angzarr_router::cpb::ProjectResponse,
            angzarr_embedded::angzarr_router::error::CodedError,
        >,
    > {
        Box::pin(async move {
            let book = request.events.clone().unwrap_or_default();
            self.books.lock().unwrap().push(book.clone());
            let pause = self.pauses.lock().unwrap().take();
            if let Some(midway) = pause {
                midway.reached.notify_one();
                midway.goes_on.notified().await;
            }
            let hangs = self.hangs.lock().unwrap().clone();
            if let Some(hold) = hangs {
                hold.block();
            }
            if let Some(error) = self.down.lock().unwrap().clone() {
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
            *locked(&self.handled) += 1;
            Ok(angzarr_embedded::angzarr_router::cpb::ProjectResponse::default())
        })
    }
}

/// A future the in-memory store answers at once.
fn futures_ready<T>(
    future: impl std::future::Future<Output = Result<T, angzarr_embedded::StoreError>>,
) -> T {
    angzarr_embedded::testing::block_on_ready(future).expect("the in-memory store")
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    then(
        r#"^"(\w+)" is handed nothing of order "([\w-]+)"$"#,
        |w, c| {
            handed_nothing(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^a projector "(\w+)" of (?:aggregate "([\w-]+)"|aggregates "([\w-]+)" and "([\w-]+)")( that declares a book per call|, with no position recorded)?$"#,
        |w, c| {
            let name: String = c.arg(0);
            projector_of(w, name.clone(), c.arg(1), c.arg(2), c.arg(3));
            if c.text(4).starts_with(", with no position") {
                assert_eq!(futures_ready(w.store.processed(&name)), []);
            }
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" holds events at sequences 0 to (\d+)$"#,
        |w, c| {
            match w.children {
                Some(_) => business_process::holds(w, c.text(0), c.arg(1), ("AddItem", 0)),
                None => order_holds(w, c.arg(0), c.arg(1)),
            }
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
    when(
        r#"^the coordinator delivers (?:the run of sequences (\d+) to (\d+) )?to "(\w+)"(?: and it answers a projection)?$"#,
        |w, c| Box::pin(async move { delivers_run(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
];

pub(crate) async fn catches_up(w: &mut Coordinator, name: String) {
    match w.projectors.get(&name) {
        Some(_) => crate::tests::catch_up::catches_up_behind(w, &name).await,
        None => {
            w.catch_up_all().await;
        }
    }
}

/// The books `name`, a projector or a policy, was handed of `cover`.
pub(crate) fn handed(w: &Coordinator, name: &str, cover: &Cover) -> Vec<EventBook> {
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

fn handed_nothing(w: &mut Coordinator, name: String, order: String) {
    let cover = w.cover("order", &order);
    assert_eq!(handed(w, &name, &cover), []);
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

async fn delivers_run(w: &mut Coordinator, first: String, last: String, name: String) {
    let run = delivered(w, &name).await;
    let (Ok(first), Ok(last)) = (first.parse::<u64>(), last.parse::<u64>()) else {
        return;
    };
    match w.projectors[&name].down.lock().unwrap().is_some() {
        true => assert_eq!(run, [first], "stopped at the first it did not answer"),
        false => assert_eq!(run, (first..=last).collect::<Vec<_>>()),
    }
}

/// The sequences `name` is handed by one catch-up, one it is handed again at
/// once counted once. The kernel hands a projector one event a call, whatever
/// it declares (C-1303's tag), so a run is what the calls hand together.
async fn delivered(w: &mut Coordinator, name: &str) -> Vec<u64> {
    let before = w.projectors[name].books.lock().unwrap().len();
    catches_up(w, name.to_string()).await;
    let books = w.projectors[name].books.lock().unwrap();
    let pages = books[before..].iter().flat_map(|book| &book.pages);
    let mut run: Vec<u64> = pages.map(|page| page.plain_sequence()).collect();
    run.dedup();
    run
}
