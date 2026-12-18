//! projector_own_position.feature (decision 14.172): a projector that
//! keeps its own position, registered by its descriptor
//! (`keeps_position`) beside the scenario's aggregates, its own database
//! [`Db`]: its view and its position per stream, written in one commit,
//! and every call it was asked. A delivery is the bus driven from the
//! change-feed cursor taken when the projector was declared, before any
//! event was written: each stream is handed from where the projector
//! answers it is. A scenario of a failure setting (a letter parking the
//! stream, SKIP) runs on a served bus, made deterministic, as the async
//! configuration's failure handling does ([`crate::SERVED`]).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_bus::Positions as _;
use angzarr_embedded::angzarr_ports::{ChangeCursor, Changes as _, Processed as _, StoreError};
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::error::{AngzarrReason, CodedError, GrpcCode};
use angzarr_embedded::angzarr_router::router::{DynProjectorHandler, PositionKeeper};
use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::v1::{
    component_descriptor, ComponentDescriptor, Cover, EventPage, ProjectorDescriptor,
};
use angzarr_embedded::{CatchUpError, KeptPositions, OnHandlerFailure, Registry};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::{BehindStream, StreamCatchUp};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::handler_failure::own;
use crate::tests::policy::locked;
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)" that keeps its own position$"#,
        |w, c| Box::pin(async move { declared(w, c.arg(0), c.arg(1), true).await }),
    ),
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)" that does not declare it keeps its own position$"#,
        |w, c| Box::pin(async move { declared(w, c.arg(0), c.arg(1), false).await }),
    ),
    given(
        r#"^"(\w+)" holds order "([\w-]+)" at sequence (\d+)$"#,
        |w, c| {
            holds(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^"(\w+)" failed before committing the run of sequences (\d+) to (\d+) it was handed$"#,
        |w, c| Box::pin(async move { failed_uncommitted(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    given(
        r#"^order "([\w-]+)", which "(\w+)" has never seen, holds events at sequences 0 to (\d+)$"#,
        |w, c| {
            never_seen(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^("\w+"|a projector that does not keep its own position) has handled order "([\w-]+)" to sequence (\d+)$"#,
        |w, c| Box::pin(async move { handled_to(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    given(
        r#"^"(\w+)" found (\w+) (ANGZARR_REASON_\w+) on order "([\w-]+)"$"#,
        |w, c| {
            found_fault(w, c.arg(0), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^a letter of "(\w+)" parks the stream at sequence (\d+)$"#,
        |w, c| Box::pin(async move { parked_by_letter(w, c.arg(0), c.arg(1)).await }),
    ),
    given(
        r#"^"(\w+)" parked order "([\w-]+)" at sequence (\d+) by a dead letter$"#,
        |w, c| Box::pin(async move { parked_at(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    given(
        r#"^a replay of the letter was applied by "(\w+)", and the coordinator crashed before recording it$"#,
        |w, c| Box::pin(async move { replay_crashed(w, c.arg(0)).await }),
    ),
    given(
        r#"^"(\w+)" follows SKIP and holds order "([\w-]+)" at sequence (\d+)$"#,
        |w, c| {
            let (name, order, at): (String, String, u64) = (c.arg(0), c.arg(1), c.arg(2));
            w.served = true;
            own(w, &name, OnHandlerFailure::Skip, None);
            holds(w, name, order, at);
            done()
        },
    ),
    when(
        r#"^an operator lists the streams behind for "(\w+)"$"#,
        |w, c| Box::pin(async move { lists_behind(w, c.arg(0)).await }),
    ),
    when(
        r#"^an operator asks a catch-up of that stream from its start for ("\w+"|a projector that does not keep its own position)$"#,
        |w, c| Box::pin(async move { from_start(w, c.arg(0)).await }),
    ),
    when(
        r#"^the coordinator asks "(\w+)" where it is on that stream$"#,
        |w, c| Box::pin(async move { asks_where(w, c.arg(0)).await }),
    ),
    when(
        r#"^the coordinator advances "(\w+)" past sequence (\d+) from the position it read, sequence (\d+)$"#,
        |w, c| Box::pin(async move { advances(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    when(
        r#"^the coordinator next asks "(\w+)" for that stream's position$"#,
        |w, c| Box::pin(async move { asks_where(w, c.arg(0)).await }),
    ),
    when(r"^an operator deletes the letter$", |w, _| {
        Box::pin(async move { deletes_letter(w).await })
    }),
    when(r#"^"(\w+)" fails for good on sequence (\d+)$"#, |w, c| {
        Box::pin(async move { fails_for_good(w, c.arg(0), c.arg(1)).await })
    }),
    then(
        r#"^"(\w+)" holds order "([\w-]+)" at sequence (\d+), committed with its view$"#,
        |w, c| {
            committed_with_view(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^the coordinator's record holds no position of "(\w+)"$"#,
        |w, c| Box::pin(async move { no_record(w, c.arg(0)).await }),
    ),
    then(
        r#"^the events at sequences (\d+) to (\d+) are handed to "(\w+)" again, ahead of sequence (\d+)$"#,
        |w, c| {
            handed_again(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^the view of "(\w+)" reflects each of sequences (\d+) to (\d+) once$"#,
        |w, c| {
            reflects_once(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" is answered behind by (\d+)$"#,
        |w, c| {
            behind_by(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r#"^"(\w+)" is never asked for its position$"#, |w, c| {
        never_asked(w, c.arg(0));
        done()
    }),
    then(
        r#"^"(\w+)" is told to clear the stream, and only then handed sequences (\d+) to (\d+), its view reflecting each once$"#,
        |w, c| {
            cleared_then_handed(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^the request is refused (\w+) (ANGZARR_REASON_\w+) naming (\w+), and nothing is handed$",
        |w, c| {
            refused(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^the stream is left owed and reported failed with the coordinator's own (moved position|discontinuity|conflict)$",
        |w, c| {
            left_owed(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is not reported as failing to say where it is$"#,
        |w, c| {
            not_unanswered(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^"(\w+)" refuses it (\w+) (ANGZARR_REASON_\w+), at sequence (\d+)$"#,
        |w, c| {
            refuses_advance(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r"^the coordinator takes the advance as covered, and reports no failure$",
        |w, _| {
            covered(w);
            done()
        },
    ),
    then(
        r#"^"(\w+)" holds the stream at sequence (\d+), its view unchanged$"#,
        |w, c| {
            advanced_to(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^sequences (\d+) to (\d+) are handed to "(\w+)", and sequence (\d+) never$"#,
        |w, c| {
            handed_never(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed the stream's tombstone at sequence (\d+)$"#,
        |w, c| {
            handed_tombstone(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^"(\w+)" holds nothing of the stream's view, at sequence (\d+)$"#,
        |w, c| {
            view_dropped(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the replay is recorded APPLIED and the stream released$",
        |w, _| Box::pin(async move { replay_settled(w).await }),
    ),
    then(
        r#"^the event at sequence (\d+) is not handed to "(\w+)" again$"#,
        |w, c| {
            not_handed_again(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^the failure is dead-lettered$", |w, _| {
        failure_lettered(w);
        done()
    }),
    then(r#"^sequence (\d+) is handed to "(\w+)" next$"#, |w, c| {
        handed_next(w, c.arg(0), c.arg(1));
        done()
    }),
];

/// This module's steps that only a build with `purge` runs, bound.
#[cfg(feature = "purge")]
pub(crate) const PURGE_STEPS: &[Binding<Coordinator>] = &[given(
    r#"^order "([\w-]+)" was purged while the coordinator was down$"#,
    |w, c| {
        let order_name: String = c.arg(0);
        order(w, &order_name);
        crate::tests::processed::purged(w, order_name);
        done()
    },
)];

/// The scenario's projectors, and what its whens came to.
#[derive(Default)]
pub(crate) struct OwnPosition {
    projectors: Vec<Def>,
    /// The change-feed cursor taken before any event was written.
    since: Option<ChangeCursor>,
    /// The stream the scenario speaks of.
    stream: Option<Cover>,
    /// What the operator's listing of streams behind answered.
    behind: Vec<BehindStream>,
    /// What the operator's catch-up from the start came to.
    caught: Option<Result<Vec<StreamCatchUp>, CatchUpError>>,
    /// What the coordinator's advance came to.
    advanced: Option<Result<(), StoreError>>,
}

impl OwnPosition {
    /// Every projector of the scenario registered into `registry` by its
    /// descriptor.
    pub(crate) fn register(&self, registry: &mut Registry) {
        for def in &self.projectors {
            let registered = registry.described_projector(def.descriptor(), def.handler());
            registered.unwrap_or_else(|e| panic!("{} registers: {e}", def.name));
        }
    }
}

/// A projector as declared.
struct Def {
    name: String,
    source: String,
    keeps: bool,
    db: Arc<Mutex<Db>>,
}

impl Def {
    fn descriptor(&self) -> ComponentDescriptor {
        ComponentDescriptor {
            name: self.name.clone(),
            rules_version: "conformance".to_string(),
            kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
                input_aggregates: vec![self.source.clone()],
                accepts_resequenced: false,
                keeps_position: self.keeps,
            })),
        }
    }

    fn handler(&self) -> Viewed {
        Viewed {
            name: self.name.clone(),
            keeps: self.keeps,
            db: Arc::clone(&self.db),
        }
    }

    fn db(&self) -> std::sync::MutexGuard<'_, Db> {
        locked(&self.db)
    }
}

/// What a [`Viewed`] projector holds in its own database, and what it was
/// asked.
#[derive(Default)]
struct Db {
    /// Its view: every sequence it applied, per stream, in order.
    view: BTreeMap<String, Vec<u64>>,
    /// Its positions: the last sequence applied, per stream.
    positions: BTreeMap<String, (Cover, u64)>,
    /// Every call it was asked, in order: `positions`, `list`, `clear`,
    /// `hand <sequence>`, `advance <past> from <held>`.
    calls: Vec<String>,
    /// Each sequence its position was moved to, in order: by a commit or
    /// an advance.
    moved: Vec<u64>,
    /// While set, a run it is handed fails before it commits.
    crashing: bool,
    /// A sequencing fault it answers every position ask with.
    fault: Option<CodedError>,
    /// A run holding this sequence fails, a bug, every time.
    fails_on: Option<u64>,
    /// How many calls it had been asked when the scenario's when began.
    calls_before: usize,
    /// Each advance it refused: the next sequence it holds.
    refused: Vec<u64>,
    /// Each tombstone it was handed: its sequence.
    tombstones: Vec<u64>,
}

/// A stream as the projector's database keys it.
fn row(stream: &Cover) -> String {
    format!("{stream:?}")
}

impl Db {
    fn last(&self, stream: &Cover) -> Option<u64> {
        self.positions.get(&row(stream)).map(|(_, at)| *at)
    }

    fn view(&self, stream: &Cover) -> Vec<u64> {
        self.view.get(&row(stream)).cloned().unwrap_or_default()
    }

    /// It applied `sequences` of `stream`, and holds the last.
    fn applied(&mut self, stream: &Cover, sequences: std::ops::RangeInclusive<u64>) {
        let applied: Vec<u64> = sequences.collect();
        if let Some(last) = applied.last() {
            self.positions.insert(row(stream), (stream.clone(), *last));
        }
        self.view.insert(row(stream), applied);
    }

    /// The sequences it was handed since the when, in order.
    fn handed_since(&self) -> Vec<u64> {
        let since = self.calls[self.calls_before..].iter();
        let handed = since.filter_map(|call| call.strip_prefix("hand ")?.parse().ok());
        handed.collect()
    }

    /// Asked where it is: the fault it answers, if it does.
    fn asked(&mut self, call: &str) -> Result<(), CodedError> {
        self.calls.push(call.to_string());
        self.fault.clone().map_or(Ok(()), Err)
    }
}

/// A sequencing fault `reason` about `stream`, FAILED_PRECONDITION, its
/// next sequences `expected` and the other (`actual` or `found`).
fn sequencing(
    reason: AngzarrReason,
    stream: &Cover,
    expected: u64,
    other: (&str, u64),
) -> CodedError {
    let text = |at: u64| at.to_string();
    let root = stream.root.clone().unwrap_or_default();
    CodedError {
        errors: Vec::new(),
        code: reason.as_str_name().to_string(),
        extras: [
            ("stream".to_string(), format!("{}/{root}", stream.aggregate)),
            ("expected".to_string(), text(expected)),
            (other.0.to_string(), text(other.1)),
        ]
        .into_iter()
        .collect(),
        grpc: GrpcCode::FailedPrecondition,
    }
}

/// A projector writing its view and its position in one commit, ignoring
/// any page at or below the position it holds: keeping it itself, or, not
/// declaring it, tracked by the coordinator.
#[derive(Clone)]
struct Viewed {
    name: String,
    keeps: bool,
    db: Arc<Mutex<Db>>,
}

impl angzarr_embedded::ProjectorHandler for Viewed {
    fn name(&self) -> &str {
        &self.name
    }

    async fn dispatch(
        &self,
        request: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
        let book = request.events.clone().unwrap_or_default();
        let stream = book.cover.clone().unwrap_or_default();
        let mut db = locked(&self.db);
        for page in &book.pages {
            db.calls.push(format!("hand {}", page.plain_sequence()));
        }
        let held = db.last(&stream);
        // A purge's tombstone: the stream's view dropped, its position the
        // tombstone's, in one commit.
        let tombstone =
            (book.pages.iter()).find(|page| angzarr_embedded::angzarr_ports::tombstone::is(page));
        if let Some(at) = tombstone.map(EventPage::plain_sequence) {
            db.tombstones.push(at);
            db.view.remove(&row(&stream));
            db.positions.insert(row(&stream), (stream, at));
            db.moved.push(at);
            return Ok(cpb::ProjectResponse::default());
        }
        let fresh: Vec<u64> = (book.pages.iter())
            .map(EventPage::plain_sequence)
            .filter(|at| held.is_none_or(|held| *at > held))
            .collect();
        if fresh.iter().any(|at| Some(*at) == db.fails_on) {
            return Err(CodedError::bug("VIEW_REFUSED", []));
        }
        if db.crashing && !fresh.is_empty() {
            let unavailable = angzarr_embedded::angzarr_router::error::RetryableStatus::Unavailable;
            return Err(CodedError::retryable_bug(unavailable, "VIEW_CRASHED", []));
        }
        let Some(last) = fresh.last().copied() else {
            return Ok(cpb::ProjectResponse::default());
        };
        // One commit: the view and the position, together.
        db.view.entry(row(&stream)).or_default().extend(&fresh);
        db.positions.insert(row(&stream), (stream, last));
        db.moved.push(last);
        Ok(cpb::ProjectResponse::default())
    }

    fn keeper(&self) -> Option<&dyn PositionKeeper> {
        self.keeps.then_some(self as &dyn PositionKeeper)
    }
}

/// A future answered at once.
fn ready<'a, T: Send + 'a>(answer: T) -> angzarr_embedded::angzarr_router::send::BoxFuture<'a, T> {
    Box::pin(std::future::ready(answer))
}

impl PositionKeeper for Viewed {
    fn positions<'a>(
        &'a self,
        req: &'a cpb::PositionsRequest,
    ) -> angzarr_embedded::angzarr_router::send::BoxFuture<
        'a,
        Result<cpb::PositionsResponse, CodedError>,
    > {
        let mut db = locked(&self.db);
        if let Err(fault) = db.asked("positions") {
            return ready(Err(fault));
        }
        let held = (req.streams.iter()).filter_map(|stream| db.positions.get(&row(stream)));
        let positions = held
            .map(|(stream, last)| cpb::StreamPosition {
                stream: Some(stream.clone()),
                sequence: Some(angzarr_embedded::v1::Sequence::at(*last)),
            })
            .collect();
        ready(Ok(cpb::PositionsResponse { positions }))
    }

    fn list_positions<'a>(
        &'a self,
        _: &'a cpb::ListPositionsRequest,
    ) -> angzarr_embedded::angzarr_router::send::BoxFuture<
        'a,
        Result<cpb::ListPositionsResponse, CodedError>,
    > {
        let mut db = locked(&self.db);
        if let Err(fault) = db.asked("list") {
            return ready(Err(fault));
        }
        let positions = (db.positions.values())
            .map(|(stream, last)| cpb::StreamPosition {
                stream: Some(stream.clone()),
                sequence: Some(angzarr_embedded::v1::Sequence::at(*last)),
            })
            .collect();
        let page = cpb::ListPositionsResponse {
            positions,
            next_page_token: String::new(),
        };
        ready(Ok(page))
    }

    fn clear<'a>(
        &'a self,
        req: &'a cpb::ClearRequest,
    ) -> angzarr_embedded::angzarr_router::send::BoxFuture<'a, Result<cpb::ClearResponse, CodedError>>
    {
        let mut db = locked(&self.db);
        db.calls.push("clear".to_string());
        if req.all {
            db.view.clear();
            db.positions.clear();
        }
        for stream in &req.streams {
            db.view.remove(&row(stream));
            db.positions.remove(&row(stream));
        }
        ready(Ok(cpb::ClearResponse {}))
    }

    /// At `held`, `past` is recorded, the view unchanged; anywhere else,
    /// refused ANGZARR_REASON_POSITION_MOVED with where it is
    /// (projectors.md §7).
    fn advance<'a>(
        &'a self,
        req: &'a cpb::AdvanceRequest,
    ) -> angzarr_embedded::angzarr_router::send::BoxFuture<
        'a,
        Result<cpb::AdvanceResponse, CodedError>,
    > {
        let mut db = locked(&self.db);
        let stream = req.stream.clone().unwrap_or_default();
        let past = req.past.as_ref().map_or(0, |at| at.sequence);
        let held = req.held.as_ref().map(|at| at.sequence);
        let shown = held.map_or("none".to_string(), |at| at.to_string());
        db.calls.push(format!("advance {past} from {shown}"));
        let at = db.last(&stream);
        if at != held {
            let next = |at: Option<u64>| at.map_or(0, |at| at + 1);
            db.refused.push(next(at));
            let moved = AngzarrReason::PositionMoved;
            let refusal = sequencing(moved, &stream, next(held), ("actual", next(at)));
            return ready(Err(refusal));
        }
        db.positions.insert(row(&stream), (stream, past));
        db.moved.push(past);
        ready(Ok(cpb::AdvanceResponse {}))
    }
}

// ------------------------------------------------------------------ lookups

fn def<'w>(w: &'w Coordinator, name: &str) -> &'w Def {
    let found = w.kept.projectors.iter().find(|def| def.name == name);
    found.unwrap_or_else(|| panic!("a projector {name}"))
}

/// The projector a step names: by its quoted name, or the one that does
/// not keep its own position.
fn receiver(w: &Coordinator, said: &str) -> String {
    match said.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        Some(name) => name.to_string(),
        None => {
            let plain = w.kept.projectors.iter().find(|def| !def.keeps);
            plain
                .expect("a projector keeping none of its own")
                .name
                .clone()
        }
    }
}

/// The stream the scenario speaks of.
fn stream(w: &Coordinator) -> Cover {
    w.kept.stream.clone().expect("a stream spoken of")
}

/// The order stream `order`, from here on the scenario's.
fn order(w: &mut Coordinator, order: &str) -> Cover {
    let cover = w.cover("order", order);
    w.kept.stream = Some(cover.clone());
    cover
}

/// The when begins: what each projector was asked before it is the
/// givens'.
fn begin(w: &mut Coordinator) {
    w.begin();
    for def in &w.kept.projectors {
        let mut db = def.db();
        db.calls_before = db.calls.len();
    }
}

/// The bus driven from the cursor taken before any event was written.
async fn drive(w: &mut Coordinator) {
    let since = w.kept.since.clone();
    let registry = w.registry();
    let store = w.store.clone();
    let kernel = w.kernel(&registry);
    let driven = w
        .logged
        .during(kernel.drive(&store, since.as_ref(), None))
        .await;
    driven.expect("the drive ends");
}

// ------------------------------------------------------------------ givens

async fn declared(w: &mut Coordinator, name: String, source: String, keeps: bool) {
    w.aggregate(&source);
    if w.kept.since.is_none() {
        let cursor = w.store.changes_cursor().await.expect("the feed's cursor");
        w.kept.since = Some(cursor);
    }
    w.kept.projectors.push(Def {
        name,
        source,
        keeps,
        db: Arc::default(),
    });
}

fn holds(w: &mut Coordinator, name: String, order_name: String, at: u64) {
    let cover = order(w, &order_name);
    def(w, &name).db().applied(&cover, 0..=at);
}

/// The run handed and failed before its commit: driven, its failure held,
/// the run owed.
async fn failed_uncommitted(w: &mut Coordinator, name: String, first: u64, last: u64) {
    def(w, &name).db().crashing = true;
    drive(w).await;
    let mut db = def(w, &name).db();
    db.crashing = false;
    // The bus stops the stream at the run's first failure: what it was
    // handed is the run's start, all of it owed.
    let handed = db.handed_since();
    assert_eq!(handed.first(), Some(&first), "handed: {:?}", db.calls);
    assert!(
        handed.iter().all(|at| (first..=last).contains(at)),
        "{handed:?}"
    );
    let cover = stream(w);
    assert_eq!(db.last(&cover), Some(first - 1), "nothing committed");
    assert_eq!(
        db.view(&cover),
        (0..first).collect::<Vec<_>>(),
        "nothing committed"
    );
}

fn never_seen(w: &mut Coordinator, order: String, name: String, last: usize) {
    let cover = w.cover("order", &order);
    assert_eq!(def(w, &name).db().last(&cover), None, "seen");
    w.write(&cover, &vec!["Happened"; last + 1]);
}

async fn handled_to(w: &mut Coordinator, said: String, order_name: String, at: u64) {
    if said.starts_with('"') {
        let name = receiver(w, &said);
        return holds(w, name, order_name, at);
    }
    declared(w, "OrderAudit".to_string(), "order".to_string(), false).await;
    let cover = order(w, &order_name);
    let stream = angzarr_embedded::StreamRef::try_from(&cover).expect("a stream");
    let marked = angzarr_embedded::testing::mark(&w.store, "OrderAudit", stream, at + 1);
    marked.await.expect("its position is written");
}

fn found_fault(w: &mut Coordinator, name: String, reason: String, order_name: String) {
    let cover = order(w, &order_name);
    let reason = AngzarrReason::from_str_name(&reason).expect("a reason");
    let other = match reason {
        AngzarrReason::PositionDiscontinuous => "found",
        _ => "actual",
    };
    def(w, &name).db().fault = Some(sequencing(reason, &cover, 2, (other, 4)));
}

/// A letter parking the stream at `at`: the projector, holding the stream
/// at the event before, fails on it for good under PARK on a served bus,
/// then is mended.
async fn parked_by_letter(w: &mut Coordinator, name: String, at: u64) {
    w.served = true;
    own(w, &name, OnHandlerFailure::Park, None);
    def(w, &name).db().fails_on = Some(at);
    drive(w).await;
    def(w, &name).db().fails_on = None;
    let letters = w.log.letters();
    assert_eq!(letters.len(), 1, "one letter: {letters:?}");
    let cover = stream(w);
    assert_eq!(
        def(w, &name).db().last(&cover),
        Some(at - 1),
        "held before it"
    );
}

/// Projector `name`, holding order `order_name` at the event before `at`,
/// parked at `at` by its letter.
async fn parked_at(w: &mut Coordinator, name: String, order_name: String, at: u64) {
    holds(w, name.clone(), order_name, at - 1);
    parked_by_letter(w, name, at).await;
}

/// The letter's replay handed to `name`, which applied it (its commit
/// landed), and the replay's record lost: the store failed it, as a crash
/// between the two commits leaves them.
async fn replay_crashed(w: &mut Coordinator, name: String) {
    use angzarr_embedded::angzarr_ports::faulty::FaultyStore;
    let registry = w.registry();
    let [letter] = letter_ids(w, &name).await[..] else {
        panic!("one letter of {name}");
    };
    let sampled = w.next_sample();
    let faulty = FaultyStore::new(w.store.clone());
    faulty.fail_replay_record(1);
    let kernel = w.kernel(&registry);
    let replayed = w
        .logged
        .during(kernel.replay_dead_letter(&faulty, letter, &sampled));
    assert!(replayed.await.is_err(), "the record lost");
    let cover = stream(w);
    let applied = def(w, &name).db().view(&cover);
    let at = parked_sequence(w, &name).await;
    assert!(applied.contains(&at), "applied: {applied:?}");
}

/// `name`'s letters, by id, as the DLQ admin lists them.
async fn letter_ids(w: &Coordinator, name: &str) -> Vec<angzarr_embedded::angzarr_ports::LetterId> {
    let registry = w.registry();
    let kernel = w.kernel(&registry);
    let listed = kernel.list_dead_letters(&w.store, None, usize::MAX).await;
    (listed.expect("listed").into_iter())
        .filter(|kept| kept.letter.letter.source_component == name)
        .map(|kept| kept.id)
        .collect()
}

/// The sequence `name`'s one letter is at.
async fn parked_sequence(w: &Coordinator, name: &str) -> u64 {
    let kept = one_letter(w, name).await;
    match kept.letter.at {
        angzarr_embedded::angzarr_ports::DeadLetterAt::Sequence(at) => at,
        other => panic!("a letter of events: {other:?}"),
    }
}

/// `name`'s one letter, as the DLQ admin reads it.
async fn one_letter(w: &Coordinator, name: &str) -> angzarr_embedded::angzarr_ports::KeptLetter {
    let [id] = letter_ids(w, name).await[..] else {
        panic!("one letter of {name}");
    };
    let registry = w.registry();
    let kernel = w.kernel(&registry);
    kernel.dead_letter(&w.store, id).await.expect("read")
}

// ------------------------------------------------------------------- whens

/// Whether `name` is one of this feature's projectors.
pub(crate) fn declares(w: &Coordinator, name: &str) -> bool {
    w.kept.projectors.iter().any(|def| def.name == name)
}

/// The run delivered to `name`: the bus driven, the run handed.
pub(crate) async fn delivers(w: &mut Coordinator, first: u64, last: u64, name: String) {
    let cover = w.order();
    w.kept.stream.get_or_insert(cover);
    begin(w);
    drive(w).await;
    let handed = def(w, &name).db().handed_since();
    assert_eq!(handed, (first..=last).collect::<Vec<_>>(), "the run handed");
}

/// The event at `at` recorded on `order_name` by a command, for
/// projector `name`: the command's chain hands the stream to it from where
/// it answers it is.
pub(crate) async fn arrives(w: &mut Coordinator, at: u64, order_name: String, name: String) {
    begin(w);
    let cover = order(w, &order_name);
    assert_eq!(w.pages(&cover).len() as u64, at, "the event's sequence");
    let _ = def(w, &name);
    w.record(&cover, "OrderShipped", None).await;
}

async fn lists_behind(w: &mut Coordinator, name: String) {
    begin(w);
    let registry = w.registry();
    let store = w.store.clone();
    let kernel = w.kernel(&registry);
    let behind = kernel.behind_streams(&store, &name, None).await;
    w.kept.behind = behind.expect("the streams behind are listed");
}

async fn from_start(w: &mut Coordinator, said: String) {
    begin(w);
    let name = receiver(w, &said);
    let registry = w.registry();
    let store = w.store.clone();
    let sampled = w.next_sample();
    let scope = Scope::Stream(stream(w));
    let kernel = w.kernel(&registry);
    let caught = kernel.catch_up_from_start(&store, &name, scope, &sampled);
    w.kept.caught = Some(w.logged.during(caught).await);
}

/// The coordinator's next ask of `name`'s position: its letters read for
/// readiness, which settles a replay a crash left unrecorded from the
/// position it answers (`Kernel::settle_replays`; decision 14.172), then
/// the bus driven, which asks it where it is on each stream it hands.
async fn asks_where(w: &mut Coordinator, name: String) {
    let _ = def(w, &name);
    begin(w);
    let registry = w.registry();
    let store = w.store.clone();
    let sampled = w.next_sample();
    let kernel = w.kernel(&registry);
    let settled = w
        .logged
        .during(kernel.settle_replays(&store, &name, &sampled));
    settled.await.expect("its letters are read");
    drive(w).await;
}

/// The coordinator's tracker of the projector's own positions (the one a
/// bus serves it with) recording its move past `past` from the position
/// it read.
async fn advances(w: &mut Coordinator, name: String, past: u64, read: u64) {
    begin(w);
    let handler: Arc<dyn DynProjectorHandler> = Arc::new(def(w, &name).handler());
    let kept = KeptPositions::of(handler).expect("it keeps its own");
    let cover = w.order();
    let cover = w.kept.stream.clone().unwrap_or(cover);
    let advanced = kept.record(&name, &cover, (read + 1, past + 1)).await;
    w.kept.advanced = Some(advanced);
}

async fn deletes_letter(w: &mut Coordinator) {
    begin(w);
    let name = (w.kept.projectors.iter().find(|def| def.keeps))
        .expect("a projector keeping its own position")
        .name
        .clone();
    let removed = crate::tests::handler_failure::deleted(w, &name, None).await;
    assert_eq!(removed, 1, "the letter deleted");
}

async fn fails_for_good(w: &mut Coordinator, name: String, at: u64) {
    begin(w);
    def(w, &name).db().fails_on = Some(at);
    drive(w).await;
}

// ------------------------------------------------------------------- thens

fn committed_with_view(w: &mut Coordinator, name: String, order_name: String, at: u64) {
    let cover = w.cover("order", &order_name);
    let db = def(w, &name).db();
    assert_eq!(db.last(&cover), Some(at), "its position");
    assert_eq!(db.view(&cover), (0..=at).collect::<Vec<_>>(), "its view");
}

async fn no_record(w: &mut Coordinator, name: String) {
    let processed = w.store.processed(&name).await.expect("read");
    assert_eq!(processed, [], "a position of {name}");
    assert_eq!(w.position(&name, &stream(w)), 0, "a position of {name}");
}

fn handed_again(w: &mut Coordinator, first: u64, last: u64, name: String, then: u64) {
    let mut expected: Vec<u64> = (first..=last).collect();
    expected.push(then);
    assert_eq!(def(w, &name).db().handed_since(), expected);
}

fn reflects_once(w: &mut Coordinator, name: String, first: u64, last: u64) {
    let cover = stream(w);
    let view = def(w, &name).db().view(&cover);
    let reflected: Vec<u64> = view.iter().copied().filter(|at| *at >= first).collect();
    assert_eq!(reflected, (first..=last).collect::<Vec<_>>(), "{view:?}");
}

fn behind_by(w: &mut Coordinator, order_name: String, by: u64) {
    let cover = w.cover("order", &order_name);
    let found = (w.kept.behind.iter()).find(|behind| behind.cover.as_ref() == Some(&cover));
    let found = found.unwrap_or_else(|| panic!("{order_name} behind: {:?}", w.kept.behind));
    assert_eq!(found.behind, by, "{found:?}");
}

fn never_asked(w: &mut Coordinator, name: String) {
    let db = def(w, &name).db();
    let asked = (db.calls.iter()).filter(|call| !call.starts_with("hand "));
    assert_eq!(asked.count(), 0, "{:?}", db.calls);
}

fn cleared_then_handed(w: &mut Coordinator, name: String, first: u64, last: u64) {
    let caught = w.kept.caught.as_ref().expect("a catch-up");
    assert!(caught.is_ok(), "{caught:?}");
    let db = def(w, &name).db();
    let since = &db.calls[db.calls_before..];
    let cleared = since.iter().position(|call| call == "clear");
    let first_hand = since.iter().position(|call| call.starts_with("hand "));
    assert!(cleared.is_some() && cleared < first_hand, "{since:?}");
    let expected: Vec<u64> = (first..=last).collect();
    assert_eq!(db.handed_since(), expected, "handed");
    assert_eq!(db.view(&stream(w)), expected, "each once");
}

fn refused(w: &mut Coordinator, status: String, reason: String, field: String) {
    let caught = w.kept.caught.as_ref().expect("a catch-up");
    let error = caught.as_ref().expect_err("refused");
    assert_eq!(error.code(), reason, "{error:?}");
    assert_eq!(
        error.status(),
        crate::tests::answer::status(&status),
        "{error:?}"
    );
    let named = (error.args().into_iter()).any(|(_, value)| format!("{value:?}").contains(&field));
    assert!(named, "{error:?}");
    for def in &w.kept.projectors {
        assert_eq!(def.db().handed_since(), [0u64; 0], "{} handed", def.name);
    }
}

/// The store's own fault of `kind`, for comparison by its code.
fn own_fault(kind: &str, cover: &Cover) -> StoreError {
    match kind {
        "moved position" => StoreError::position_moved("OrderSummary", cover.clone(), 2, 4),
        "discontinuity" => StoreError::discontinuous(cover.clone(), 2, 4),
        _ => StoreError::conflict(cover.clone(), 2, 4),
    }
}

fn left_owed(w: &mut Coordinator, kind: String) {
    let cover = stream(w);
    let failed = w.last_failed();
    assert_eq!(failed.stream, cover, "{failed:?}");
    assert_eq!(
        failed.cause.code(),
        own_fault(&kind, &cover).code(),
        "{failed:?}"
    );
    for def in &w.kept.projectors {
        assert_eq!(def.db().handed_since(), [0u64; 0], "nothing handed");
    }
    assert_eq!(w.log.letters(), [], "owed, not dead-lettered");
}

fn not_unanswered(w: &mut Coordinator, name: String) {
    let failed = w.last_failed();
    assert_eq!(failed.subscription, name, "{failed:?}");
    let unanswered = AngzarrReason::ProjectorPositionUnanswered.as_str_name();
    assert_ne!(failed.cause.code(), unanswered, "{failed:?}");
}

fn refuses_advance(w: &mut Coordinator, name: String, status: String, reason: String, at: u64) {
    assert_eq!(status, "FAILED_PRECONDITION");
    assert_eq!(reason, AngzarrReason::PositionMoved.as_str_name());
    let db = def(w, &name).db();
    assert_eq!(db.refused, [at], "refused, holding the next sequence {at}");
    let advanced = w.kept.advanced.as_ref().expect("an advance");
    let refusal = advanced.as_ref().expect_err("refused");
    assert!(
        matches!(refusal, StoreError::PositionMoved { .. }),
        "{refusal:?}"
    );
}

/// The tracker's refusal is one the bus takes as covered: another
/// instance moved the projector to the advance's next sequence or past
/// (`StoreError::covers_mark`, which the hub applies to every record it
/// is refused), so nothing is owed and nothing reported.
fn covered(w: &mut Coordinator) {
    let advanced = w.kept.advanced.as_ref().expect("an advance");
    let refusal = advanced.as_ref().expect_err("refused");
    assert!(refusal.covers_mark(3), "{refusal:?}");
}

/// The projector moved past the failed event to `at` by an advance, never
/// handed it whole: its position went from `at - 1` to `at`, and its view
/// holds no `at`.
fn advanced_to(w: &mut Coordinator, name: String, at: u64) {
    let cover = stream(w);
    let db = def(w, &name).db();
    let advance = format!("advance {at} from {}", at - 1);
    assert!(db.calls.contains(&advance), "{:?}", db.calls);
    let moved = db.moved.iter().position(|moved| *moved == at);
    assert!(moved.is_some(), "moved to {at}: {:?}", db.moved);
    assert!(!db.view(&cover).contains(&at), "{:?}", db.view(&cover));
}

fn handed_never(w: &mut Coordinator, first: u64, last: u64, name: String, never: u64) {
    let db = def(w, &name).db();
    let handed = db.handed_since();
    assert_eq!(handed, (first..=last).collect::<Vec<_>>(), "handed");
    assert!(!handed.contains(&never));
    let cover = stream(w);
    let view: Vec<u64> = db.view(&cover);
    assert!(!view.contains(&never), "{view:?}");
}

fn handed_tombstone(w: &mut Coordinator, name: String, at: u64) {
    let db = def(w, &name).db();
    assert_eq!(
        db.handed_since(),
        [at],
        "the tombstone alone: {:?}",
        db.calls
    );
    assert_eq!(db.tombstones, [at], "a tombstone");
}

fn view_dropped(w: &mut Coordinator, name: String, at: u64) {
    let cover = stream(w);
    let db = def(w, &name).db();
    assert_eq!(db.view(&cover), [0u64; 0], "its view of the stream");
    assert_eq!(db.last(&cover), Some(at), "its position");
}

/// The keeping projector's letter: its replay recorded APPLIED, once,
/// and no longer parking the stream.
async fn replay_settled(w: &mut Coordinator) {
    let name = (w.kept.projectors.iter().find(|def| def.keeps))
        .expect("a projector keeping its own position")
        .name
        .clone();
    let kept = one_letter(w, &name).await;
    let outcomes: Vec<_> = kept.replays.iter().map(|replay| replay.outcome).collect();
    let applied = angzarr_embedded::angzarr_ports::ReplayOutcome::Applied;
    assert_eq!(outcomes, [applied], "{kept:?}");
    assert_eq!(kept.parks, None, "the stream released: {kept:?}");
}

fn not_handed_again(w: &mut Coordinator, at: u64, name: String) {
    let db = def(w, &name).db();
    let handed = db.handed_since();
    assert!(!handed.contains(&at), "handed again: {:?}", db.calls);
    let cover = stream(w);
    let once = db.view(&cover).iter().filter(|seq| **seq == at).count();
    assert_eq!(once, 1, "applied once: {:?}", db.view(&cover));
}

fn failure_lettered(w: &mut Coordinator) {
    let name = (w.kept.projectors.iter().find(|def| def.keeps))
        .expect("a projector keeping its own position")
        .name
        .clone();
    let letters = w.log.letters();
    let theirs = letters
        .iter()
        .filter(|letter| letter.source_component == name);
    assert_eq!(theirs.count(), 1, "{letters:?}");
}

/// After the failed event, `at` is the next it is handed.
fn handed_next(w: &mut Coordinator, at: u64, name: String) {
    let db = def(w, &name).db();
    let failed = db.fails_on.expect("a failing event");
    let handed = db.handed_since();
    let after = handed.iter().find(|seq| **seq > failed);
    assert_eq!(after, Some(&at), "{handed:?}");
}
