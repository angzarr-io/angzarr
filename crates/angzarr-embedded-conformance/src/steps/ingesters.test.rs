//! ingester_delivery.feature (decision 14.173): an ingester, an outside
//! feed's records recorded as facts, registered by its descriptor
//! (`Registry::described_ingester`) beside the scenario's aggregates and
//! served by `Ingest::serve` as a host runs it on a task of its own, over
//! the scenario's store and kernel. Its own store is [`Db`]: where it
//! holds each feed, and every call it was asked. A serve ends when the
//! feed has nothing more to read (the ingester fires its stop, as a host
//! stops a serve that has caught up), when the ingester has been asked
//! twice for a position it cannot answer, or when it reports its feed
//! parked, as an operator would find it.

use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_bus::StopHandle;
use angzarr_embedded::angzarr_ports::Processed as _;
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::IngesterService;
use angzarr_embedded::angzarr_router::error::{CodedError, RetryableStatus};
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::v1::{
    angzarr_dead_letter::Payload, component_descriptor, fact_page, ComponentDescriptor, Cover,
    IngesterDescriptor,
};
use angzarr_embedded::{EventStore as _, Ingest, Ingesting, Misconfigured};

use crate::tests::answer::status;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::policy::{bare, locked, payload};
use crate::tests::world::{package, root, Coordinator};

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an ingester "(\w+)" that records each settled payment of feed "([\w-]+)" as "(\w+)" on aggregate "([\w-]+)"$"#,
        |w, c| {
            declared(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^feed "([\w-]+)" holds the settled payments "(\w+)" to "(\w+)", in that order$"#,
        |w, c| {
            feed_holds(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^"(\w+)" (?:still )?holds feed "([\w-]+)" past "(\w+)"$"#,
        |w, c| {
            holds_past(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^the coordinator holds no position of "(\w+)"$"#,
        |w, c| Box::pin(async move { no_position(w, c.arg(0)).await }),
    ),
    given(
        r#"^the payment of "(\w+)" was recorded from feed "([\w-]+)"$"#,
        |w, c| Box::pin(async move { recorded_before(w, c.arg(0), c.arg(1)).await }),
    ),
    given(r#"^"(\w+)" cannot open its own store$"#, |w, c| {
        named(w, &c.arg::<String>(0));
        locked(&the_feed(w).db).closed = true;
        done()
    }),
    given(
        r#"^"(\w+)" turns "(\w+)" into a fact with no root$"#,
        |w, c| {
            rootless(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^an ingester declaration whose sends name the command "(\w+)"$"#,
        |w, c| {
            sends_command(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^feed "([\w-]+)" is read (?:again )?past "(\w+)"$"#,
        |w, c| {
            Box::pin(async move {
                let (feed, past): (String, String) = (c.arg(0), c.arg(1));
                reads_past(w, &feed, &past);
                started(w).await;
            })
        },
    ),
    when(r"^the coordinator starts$", |w, _| {
        Box::pin(async move { coordinator_starts(w).await })
    }),
    when(r"^its descriptor is registered$", |w, _| {
        registered(w);
        done()
    }),
    then(
        r#"^"(\w+)" is asked where it is before anything is read$"#,
        |w, c| {
            asked_first(w, c.arg(0));
            done()
        },
    ),
    then(r#"^the payment of "(\w+)" is recorded$"#, |w, c| {
        recorded_once(w, c.arg(0));
        done()
    }),
    then(
        r#"^nothing of "(\w+)" to "(\w+)" is recorded again$"#,
        |w, c| {
            none_again(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r#"^"(\w+)" holds feed "([\w-]+)" past "(\w+)"$"#, |w, c| {
        holds_after(w, c.arg(0), c.arg(1), c.arg(2));
        done()
    }),
    then(
        r#"^the payment of "(\w+)" is answered DUPLICATE$"#,
        |w, c| {
            duplicate(w, c.arg(0));
            done()
        },
    ),
    then(r#"^the payment holds "(\w+)" for "(\w+)" once$"#, |w, c| {
        holds_once(w, c.arg(0), c.arg(1));
        done()
    }),
    then(r#"^nothing of feed "([\w-]+)" is read$"#, |w, c| {
        nothing_read(w, c.arg(0));
        done()
    }),
    then(
        r#"^"(\w+)" reports degraded with (\w+) (ANGZARR_REASON_\w+)$"#,
        |w, c| {
            degraded(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^the fact of "(\w+)" is dead-lettered and alerted$"#,
        |w, c| {
            lettered(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^feed "([\w-]+)" is parked for "(\w+)" past "(\w+)", and "(\w+)" is not recorded$"#,
        |w, c| {
            Box::pin(async move {
                let (feed, name, past, unrecorded) = (c.arg(0), c.arg(1), c.arg(2), c.arg(3));
                parked(w, feed, name, past, unrecorded).await;
            })
        },
    ),
    then(
        r#"^"(\w+)" is halted, and "(\w+)" is not recorded$"#,
        |w, c| {
            halted(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^it is refused with (ANGZARR_REASON_\w+) naming "(\w+)"$"#,
        |w, c| {
            refused(w, c.arg(0), c.arg(1));
            done()
        },
    ),
];

/// The scenario's ingester, and what its serves and its registration came
/// to.
#[derive(Default)]
pub(crate) struct Ingesters {
    feed: Option<Feed>,
    /// Every report of the scenario's serves, in order.
    reports: Vec<Seen>,
    /// The ingester declaration a step registers, and what its
    /// registration came to.
    declaration: Option<ComponentDescriptor>,
    refusal: Option<Misconfigured>,
}

impl Ingesters {
    /// Whether the scenario declared an ingester.
    pub(crate) fn declared(&self) -> bool {
        self.feed.is_some()
    }

    /// The aggregate the scenario's ingester records on.
    fn aggregate(&self) -> String {
        let feed = self.feed.as_ref().expect("an ingester");
        feed.aggregate.clone()
    }
}

/// One report of a serve, as a step reads it.
#[derive(Clone, Debug)]
enum Seen {
    Unanswered(CodedError),
    Recorded(String),
    Duplicate(String),
    Lettered(String),
    Parked(String),
    Halted,
    Other,
}

impl Seen {
    fn of(report: &Ingesting<'_>) -> Seen {
        match report {
            Ingesting::Unanswered { error } => {
                Seen::Unanswered(error.as_coded().expect("a key the spec keys"))
            }
            Ingesting::Recorded { external_id, .. } => Seen::Recorded(external_id.to_string()),
            Ingesting::Duplicate { external_id, .. } => Seen::Duplicate(external_id.to_string()),
            Ingesting::Lettered { external_id, .. } => Seen::Lettered(external_id.to_string()),
            Ingesting::Parked { feed } => Seen::Parked(feed.to_string()),
            Ingesting::Halted => Seen::Halted,
            _ => Seen::Other,
        }
    }
}

/// The ingester as declared: its name, its feed, the fact each record is
/// recorded as and the aggregate it is recorded on, and its own store.
struct Feed {
    name: String,
    feed: String,
    fact: String,
    aggregate: String,
    db: Arc<Mutex<Db>>,
}

/// What the ingester holds in its own store, and what it was asked.
#[derive(Default)]
struct Db {
    /// The feed's records, by id, in order.
    records: Vec<String>,
    /// Its position in the feed: past this many records; `None` before
    /// it read any.
    held: Option<u64>,
    /// Its store cannot be opened: every ask of its position fails.
    closed: bool,
    /// The record it turns into a fact with no root: its bug.
    rootless: Option<String>,
    /// Every call it was asked, in order: `positions`, `read <n>` (the
    /// records it read past) and `advance <n>`.
    calls: Vec<String>,
    /// What stops the serve reading it.
    stop: Option<StopHandle>,
}

/// The position past record `n` (0 before the first), as the feed writes
/// it: opaque to angzarr.
fn cursor(n: u64) -> cpb::FeedCursor {
    cpb::FeedCursor {
        cursor: n.to_be_bytes().to_vec().into(),
    }
}

/// How many records `at` is past; 0 for none.
fn past_of(at: Option<&cpb::FeedCursor>) -> u64 {
    at.map_or(0, |at| {
        let mut bytes = [0_u8; 8];
        bytes.copy_from_slice(&at.cursor);
        u64::from_be_bytes(bytes)
    })
}

/// The payment stream each record's fact is recorded on: one payment per
/// settled payment, rooted at the record's id.
fn payment(aggregate: &str, record: &str) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(root(record)),
        edition: None,
    }
}

/// The ingester as its business process: it reads the feed's records
/// after the position it is asked from, in one batch, each its fact keyed
/// by the record's id; once none is left it fires the serve's stop and
/// answers empty, as a feed with nothing new answers at its deadline.
#[derive(Clone)]
struct PaymentFeed {
    feed: String,
    fact: String,
    aggregate: String,
    db: Arc<Mutex<Db>>,
}

/// Its store's failure: what a closed store answers, retryable.
fn closed() -> CodedError {
    CodedError::retryable_bug(RetryableStatus::Unavailable, "PAYMENTS_DB_CLOSED", [])
}

impl IngesterService for PaymentFeed {
    fn read<'a>(
        &'a self,
        req: &'a cpb::ReadRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReadResponse, CodedError>> {
        Box::pin(async move {
            let from = past_of(req.from.as_ref());
            let mut db = locked(&self.db);
            db.calls.push(format!("read {from}"));
            let left =
                (db.records.iter().zip(1_u64..)).skip(usize::try_from(from).expect("a count"));
            let facts: Vec<cpb::IngestedFact> = left
                .map(|(id, n)| cpb::IngestedFact {
                    cover: Some(angzarr_embedded::v1::Cover {
                        root: (db.rootless.as_ref() != Some(id)).then(|| root(id)),
                        ..Default::default()
                    }),
                    fact: Some(payload(&self.aggregate, &self.fact)),
                    external_id: id.clone(),
                    after: Some(cursor(n)),
                })
                .collect();
            if facts.is_empty() {
                if let Some(stop) = &db.stop {
                    stop.fire();
                }
                return Ok(cpb::ReadResponse::default());
            }
            let through = Some(cursor(db.records.len() as u64));
            Ok(cpb::ReadResponse { facts, through })
        })
    }

    fn positions<'a>(
        &'a self,
        _: &'a cpb::FeedPositionsRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::FeedPositionsResponse, CodedError>> {
        Box::pin(async move {
            let mut db = locked(&self.db);
            db.calls.push("positions".to_string());
            if db.closed {
                // Asked again after its failure: the serve never took the
                // first for "never read"; it is stopped there.
                let asked = (db.calls.iter())
                    .filter(|call| *call == "positions")
                    .count();
                if let (2.., Some(stop)) = (asked, &db.stop) {
                    stop.fire();
                }
                return Err(closed());
            }
            let positions = vec![cpb::FeedPosition {
                feed: self.feed.clone(),
                cursor: db.held.map(cursor),
            }];
            Ok(cpb::FeedPositionsResponse { positions })
        })
    }

    fn advance<'a>(
        &'a self,
        req: &'a cpb::FeedAdvanceRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::FeedAdvanceResponse, CodedError>> {
        Box::pin(async move {
            let to = past_of(req.past.as_ref());
            let mut db = locked(&self.db);
            db.calls.push(format!("advance {to}"));
            if db.held.unwrap_or(0) < to {
                db.held = Some(to);
            }
            Ok(cpb::FeedAdvanceResponse {})
        })
    }
}

/// An ingester's descriptor: `name`, recording `sends`.
fn descriptor(name: &str, sends: Vec<String>) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        rules_version: "conformance".to_string(),
        kind: Some(component_descriptor::Kind::Ingester(IngesterDescriptor {
            sends,
        })),
    }
}

// ------------------------------------------------------------------ lookups

fn the_feed(w: &Coordinator) -> &Feed {
    w.ingesters.feed.as_ref().expect("an ingester")
}

/// The scenario's ingester is `name`.
fn named(w: &Coordinator, name: &str) {
    assert_eq!(the_feed(w).name, name, "the scenario's ingester");
}

/// Its feed is `feed`.
fn feed_named(w: &Coordinator, feed: &str) {
    assert_eq!(the_feed(w).feed, feed, "the ingester's feed");
}

/// How many records of the feed `record` is, counted from 1.
fn nth(w: &Coordinator, record: &str) -> u64 {
    let db = locked(&the_feed(w).db);
    let at = db.records.iter().position(|id| id == record);
    let at = at.unwrap_or_else(|| panic!("{record} in the feed"));
    at as u64 + 1
}

/// The external ids of the facts recorded on `record`'s payment, each its
/// fact's origin.
fn recorded(w: &Coordinator, record: &str) -> Vec<String> {
    let feed = the_feed(w);
    let cover = payment(&feed.aggregate, record);
    let of_type = w.pages(&cover).into_iter().filter(|page| {
        angzarr_embedded::angzarr_router::page_event(page).is_some_and(|any| bare(any) == feed.fact)
    });
    let origins = of_type.filter_map(|page| {
        let meta = page.meta.unwrap_or_default();
        crate::tests::world::cause_of(&meta).1
    });
    origins.map(|origin| origin.external_id).collect()
}

// ------------------------------------------------------------------ givens

fn declared(w: &mut Coordinator, name: String, feed: String, fact: String, aggregate: String) {
    w.business(&aggregate).declare_fact(&fact);
    w.ingesters.feed = Some(Feed {
        name,
        feed,
        fact,
        aggregate,
        db: Arc::default(),
    });
}

fn feed_holds(w: &mut Coordinator, feed: String, first: String, last: String) {
    feed_named(w, &feed);
    let numbered = |id: &str| -> u32 {
        let digits = id.trim_start_matches(|c: char| !c.is_ascii_digit());
        digits.parse().expect("a numbered record")
    };
    let prefix = first.trim_end_matches(|c: char| c.is_ascii_digit());
    let records = (numbered(&first)..=numbered(&last)).map(|n| format!("{prefix}{n}"));
    locked(&the_feed(w).db).records = records.collect();
}

fn holds_past(w: &mut Coordinator, name: String, feed: String, record: String) {
    named(w, &name);
    feed_named(w, &feed);
    let n = nth(w, &record);
    locked(&the_feed(w).db).held = Some(n);
}

async fn no_position(w: &mut Coordinator, name: String) {
    named(w, &name);
    let processed = w.store.processed(&name).await.expect("read");
    assert_eq!(processed, [], "a position of {name}");
}

/// `record`'s payment recorded through a serve that read it: the
/// ingester then held the feed past it.
async fn recorded_before(w: &mut Coordinator, record: String, feed: String) {
    feed_named(w, &feed);
    let before = nth(w, &record) - 1;
    locked(&the_feed(w).db).held = Some(before);
    served(w).await;
    assert_eq!(
        recorded(w, &record),
        std::slice::from_ref(&record),
        "recorded"
    );
    w.ingesters.reports.clear();
}

fn rootless(w: &mut Coordinator, name: String, record: String) {
    named(w, &name);
    nth(w, &record);
    locked(&the_feed(w).db).rootless = Some(record);
}

/// A declaration of another ingester, recording on the scenario's
/// ingester's aggregate, whose sends name `command`, a command that
/// aggregate takes.
fn sends_command(w: &mut Coordinator, command: String) {
    let aggregate = w.ingesters.aggregate();
    w.business(&aggregate).sent(&command);
    let sends = vec![format!("{}{command}", package(&aggregate))];
    w.ingesters.declaration = Some(descriptor("CardCharger", sends));
}

// ------------------------------------------------------------------- whens

/// The ingester holds the feed past `past` as the read begins.
fn reads_past(w: &Coordinator, feed: &str, past: &str) {
    feed_named(w, feed);
    let n = nth(w, past);
    assert_eq!(locked(&the_feed(w).db).held, Some(n), "held past {past}");
}

/// The coordinator's start: the scenario's ingester served.
async fn coordinator_starts(w: &mut Coordinator) {
    assert!(w.ingesters.declared(), "an ingester to serve");
    started(w).await;
}

/// The coordinator's start, for an ingester: its serve.
async fn started(w: &mut Coordinator) {
    w.begin();
    served(w).await;
}

/// The scenario's ingester served over the scenario's store and kernel
/// until it stops, every report kept.
async fn served(w: &mut Coordinator) {
    let seen = serve(w).await;
    w.ingesters.reports.extend(seen);
}

/// The serve [`served`] runs: its reports.
async fn serve(w: &Coordinator) -> Vec<Seen> {
    let feed = the_feed(w);
    let ingester = PaymentFeed {
        feed: feed.feed.clone(),
        fact: feed.fact.clone(),
        aggregate: feed.aggregate.clone(),
        db: Arc::clone(&feed.db),
    };
    let name = feed.name.clone();
    let (handle, stop) = angzarr_embedded::angzarr_bus::stop();
    locked(&feed.db).stop = Some(handle.clone());
    let mut registry = w.registry();
    let sends = vec![format!("{}{}", package(&feed.aggregate), feed.fact)];
    let registered = registry.described_ingester(descriptor(&name, sends), ingester);
    registered.unwrap_or_else(|e| panic!("{name} registers: {e}"));
    let registry = Arc::new(registry);
    let seen = Mutex::new(Vec::new());
    let report = |report: &Ingesting<'_>| {
        let one = Seen::of(report);
        if matches!(one, Seen::Parked(_)) {
            handle.fire();
        }
        locked(&seen).push(one);
    };
    let store = w.store.clone();
    let kernel = w.kernel(&registry);
    let identity = store.identity().await.expect("the store's identity");
    let ingest = Ingest::new(&store, &kernel).identified(identity);
    let ended = w.logged.during(ingest.serve(&name, stop, report)).await;
    ended.expect("the ingester is served");
    seen.into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn registered(w: &mut Coordinator) {
    let declaration = w.ingesters.declaration.clone().expect("a declaration");
    let mut registry = w.registry();
    let ingester = PaymentFeed {
        feed: String::new(),
        fact: String::new(),
        aggregate: String::new(),
        db: Arc::default(),
    };
    let refused = registry.described_ingester(declaration, ingester).err();
    w.ingesters.refusal = refused;
}

// ------------------------------------------------------------------- thens

fn asked_first(w: &mut Coordinator, name: String) {
    named(w, &name);
    let calls = locked(&the_feed(w).db).calls.clone();
    assert_eq!(
        calls.first().map(String::as_str),
        Some("positions"),
        "{calls:?}"
    );
    let read = calls.iter().position(|call| call.starts_with("read"));
    assert!(read.is_some_and(|read| read > 0), "{calls:?}");
}

fn recorded_once(w: &mut Coordinator, record: String) {
    assert_eq!(
        recorded(w, &record),
        std::slice::from_ref(&record),
        "recorded once"
    );
    let reported = (w.ingesters.reports.iter())
        .any(|seen| matches!(seen, Seen::Recorded(id) if *id == record));
    assert!(reported, "recorded by the serve: {:?}", w.ingesters.reports);
}

/// None of the records `first` to `last` recorded by the serve: their
/// payments hold nothing.
fn none_again(w: &mut Coordinator, first: String, last: String) {
    let (first, last) = (nth(w, &first), nth(w, &last));
    let records = locked(&the_feed(w).db).records.clone();
    for record in &records
        [usize::try_from(first - 1).expect("a count")..usize::try_from(last).expect("a count")]
    {
        assert_eq!(
            recorded(w, record),
            Vec::<String>::new(),
            "{record} recorded"
        );
        let touched = (w.ingesters.reports.iter()).any(|seen| match seen {
            Seen::Recorded(id) | Seen::Duplicate(id) => id == record,
            _ => false,
        });
        assert!(!touched, "{record} read again");
    }
}

fn holds_after(w: &mut Coordinator, name: String, feed: String, record: String) {
    named(w, &name);
    feed_named(w, &feed);
    let n = nth(w, &record);
    assert_eq!(locked(&the_feed(w).db).held, Some(n), "past {record}");
}

fn duplicate(w: &mut Coordinator, record: String) {
    let answered: Vec<&Seen> = (w.ingesters.reports.iter())
        .filter(|seen| match seen {
            Seen::Recorded(id) | Seen::Duplicate(id) => *id == record,
            _ => false,
        })
        .collect();
    assert!(
        matches!(answered.as_slice(), [Seen::Duplicate(_)]),
        "{record}: {answered:?}"
    );
}

fn holds_once(w: &mut Coordinator, fact: String, record: String) {
    assert_eq!(the_feed(w).fact, fact);
    assert_eq!(
        recorded(w, &record),
        std::slice::from_ref(&record),
        "held once"
    );
}

fn nothing_read(w: &mut Coordinator, feed: String) {
    feed_named(w, &feed);
    let calls = locked(&the_feed(w).db).calls.clone();
    let read = calls.iter().any(|call| call.starts_with("read"));
    assert!(!read, "{calls:?}");
    let records = locked(&the_feed(w).db).records.clone();
    for record in &records {
        assert_eq!(recorded(w, record), Vec::<String>::new(), "{record}");
    }
}

/// The serve reported the ingester unanswered: DEGRADED, the reason its
/// failure is coded under.
fn degraded(w: &mut Coordinator, name: String, code: String, reason: String) {
    named(w, &name);
    let unanswered = (w.ingesters.reports.iter()).find_map(|seen| match seen {
        Seen::Unanswered(error) => Some(error.clone()),
        _ => None,
    });
    let error = unanswered.unwrap_or_else(|| panic!("unanswered: {:?}", w.ingesters.reports));
    assert_eq!(error.key, reason, "{error:?}");
    assert_eq!(error.code, status(&code), "{error:?}");
}

fn lettered(w: &mut Coordinator, record: String) {
    let name = the_feed(w).name.clone();
    let letters = w.log.letters();
    let of_record = letters.iter().find(|letter| {
        let Some(Payload::RejectedFact(fact)) = &letter.payload else {
            return false;
        };
        let provenance = fact.page.as_ref().and_then(|page| page.provenance.as_ref());
        let origin = match provenance {
            Some(fact_page::Provenance::External(origin)) => origin.external_id.as_str(),
            _ => "",
        };
        letter.source_component == name && origin == record
    });
    assert!(of_record.is_some(), "{record}'s letter: {letters:?}");
    assert!(!w.alerts().is_empty(), "an alert");
    let reported = (w.ingesters.reports.iter())
        .any(|seen| matches!(seen, Seen::Lettered(id) if *id == record));
    assert!(reported, "{:?}", w.ingesters.reports);
}

/// `feed` parked for `name` past `past`: the ingester holds it there, the
/// store keeps its park mark, the serve reported it parked, and
/// `unrecorded` was never recorded.
async fn parked(w: &mut Coordinator, feed: String, name: String, past: String, unrecorded: String) {
    named(w, &name);
    feed_named(w, &feed);
    let n = nth(w, &past);
    assert_eq!(locked(&the_feed(w).db).held, Some(n), "held past {past}");
    let reads = w.store.letter_reads().expect("the store keeps letters");
    let marks = reads.feed_park_marks(&name).await.expect("read");
    let parked: Vec<&str> = marks.iter().map(|mark| mark.feed.as_str()).collect();
    assert_eq!(parked, [feed.as_str()], "its park mark");
    let reported =
        (w.ingesters.reports.iter()).any(|seen| matches!(seen, Seen::Parked(at) if *at == feed));
    assert!(reported, "{:?}", w.ingesters.reports);
    assert_eq!(
        recorded(w, &unrecorded),
        Vec::<String>::new(),
        "{unrecorded}"
    );
}

/// The ingester reported itself halted (none of its feeds is read), and
/// `unrecorded` reached no stream.
fn halted(w: &mut Coordinator, name: String, unrecorded: String) {
    named(w, &name);
    let reports = &w.ingesters.reports;
    assert!(
        reports.iter().any(|r| matches!(r, Seen::Halted)),
        "{reports:?}"
    );
    let written = recorded(w, &unrecorded);
    assert_eq!(written, Vec::<String>::new(), "{unrecorded}");
}

fn refused(w: &mut Coordinator, reason: String, command: String) {
    let refusal = w.ingesters.refusal.as_ref().expect("refused");
    assert_eq!(refusal.code(), reason, "{refusal:?}");
    let sent = format!("{}{command}", package(&w.ingesters.aggregate()));
    let named = (refusal.args().into_iter())
        .any(|(name, value)| name == "output_type" && format!("{value:?}").contains(&sent));
    assert!(named, "{refusal:?}");
}
