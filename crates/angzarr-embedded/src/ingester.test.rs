//! An ingester served (decision 14.173): an outside feed's records
//! recorded as facts, each keyed by the record's own id; its position its
//! own, asked before anything is read and advanced only after the facts
//! are recorded. Every await of these tests is ready at once (an in-memory
//! store, the kernel's inert time, a fake ingester), so a serve runs to its
//! end in one poll, and an interleaving is one the fake injects, never a
//! sleep.

use crate::Settings;
use std::sync::{Arc, Mutex};

use angzarr_bus::StopHandle;

use crate::angzarr_router::cpb;
use crate::angzarr_router::cpb::IngesterService;
use crate::angzarr_router::error::{CodedError, RetryableStatus};
use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::toys::account;
use crate::toys::prelude::*;
use crate::toys::{cover, no_retries, payloads, registry, stored, AccountEvent};
use crate::v1::{component_descriptor, ComponentDescriptor, Cover, IngesterDescriptor};
use crate::{Ingest, Ingesting, Kernel, Misconfigured, Registry};

/// The ingester's name.
const INGESTER: &str = "ingester-payments";

/// The one feed it reads.
const FEED: &str = "payments-0";

/// The settled payments the feed holds, in order: record `n` (from 1) is
/// `pi_n`.
const RECORDS: [&str; 4] = ["pi_1", "pi_2", "pi_3", "pi_4"];

/// The fact every record is recorded as.
fn payment_received() -> String {
    <account::fact::PaymentReceived as prost::Name>::full_name()
}

/// The account every payment is recorded on.
fn payments() -> Cover {
    cover("account", 1)
}

/// The position past record `n` (from 1; 0 before the first), as the
/// feed writes it: opaque to angzarr.
fn past(n: u64) -> cpb::FeedCursor {
    cpb::FeedCursor {
        cursor: n.to_be_bytes().to_vec().into(),
    }
}

/// How many records `cursor` is past; 0 for none.
fn read_past(cursor: Option<&cpb::FeedCursor>) -> u64 {
    cursor.map_or(0, |cursor| {
        let mut bytes = [0_u8; 8];
        bytes.copy_from_slice(&cursor.cursor);
        u64::from_be_bytes(bytes)
    })
}

/// What the ingester holds in its own store, and what it was asked.
#[derive(Default)]
struct Db {
    /// Its position: past this many records; `None` before it read any.
    held: Option<u64>,
    /// Its store cannot be opened: every ask of its position fails.
    closed: bool,
    /// Every call it was asked, in order: `positions`, `read <n>` (the
    /// records it read past) and `advance <past> from <held>`.
    calls: Vec<String>,
    /// What stops the serve reading it: fired once it has nothing left.
    stop: Option<StopHandle>,
    /// The record it turns into a fact with no root: its bug.
    rootless: Option<u64>,
    /// What the facts of its records are keyed by.
    keyed: Keyed,
    /// The payments the account that is down was asked to record, in order.
    refused: Vec<crate::Any>,
    /// The store the facts are recorded in, read at each advance it is
    /// asked: what had been recorded by then.
    watched: Option<MemoryStore>,
    /// What the watched store held at each advance, in order.
    at_advance: Vec<Vec<String>>,
    /// How many of its first reads fail: its feed unreachable.
    reads_failing: usize,
    /// Its first advance finds it moved past the read already (another
    /// instance advanced it), and refuses POSITION_MOVED.
    moved_once: bool,
    /// The store identity each position ask and advance carried.
    stamped: Vec<Option<crate::v1::Uuid>>,
    /// Its second feed, [`SECOND`], and its position there, when it reads
    /// one: the same records, each keyed `payments-1/pi_n`, its calls
    /// logged `payments-1: read <n>` and `payments-1: advance <past>`.
    second: Option<Option<u64>>,
}

/// What an ingester keys a record's fact by.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
enum Keyed {
    /// The record's own id.
    #[default]
    Record,
    /// An id that its component library made from the fact: the record has none.
    Made,
    /// Both.
    Both,
    /// Neither: its bug.
    Nothing,
}

impl Keyed {
    /// The external id and the fact id that the ingester sends of `record`.
    fn ids(self, record: &str) -> (String, Option<crate::v1::Uuid>) {
        let external = [Keyed::Record, Keyed::Both].contains(&self);
        let made = [Keyed::Made, Keyed::Both].contains(&self);
        (
            record.to_string().repeat(external.into()),
            made.then(|| made_of(record)),
        )
    }
}

/// The id that the component library made of `record`'s fact.
fn made_of(record: &str) -> crate::v1::Uuid {
    angzarr_proto::ids::external_fact_id(&format!("made of {record}"))
}

/// The second feed an ingester may read ([`Db::second`]).
const SECOND: &str = "payments-1";

/// An ingester reading a feed of [`RECORDS`]: every record a
/// PaymentReceived on [`payments`], keyed by its id. Its Read answers the
/// records after the position it is asked from, in one batch; once none
/// is left, it fires the serve's stop and answers empty, as a feed with
/// nothing new answers at its deadline.
#[derive(Clone)]
struct Payments {
    db: Arc<Mutex<Db>>,
}

impl Payments {
    fn db(&self) -> std::sync::MutexGuard<'_, Db> {
        self.db.lock().unwrap()
    }
}

impl Payments {
    /// [`SECOND`]'s records after `from`, as [`FEED`]'s are read, each
    /// keyed by the feed; once none is left, the serve's stop fired.
    fn read_second(&self, from: u64) -> cpb::ReadResponse {
        let mut db = self.db();
        db.calls.push(format!("{SECOND}: read {from}"));
        let left = RECORDS.iter().zip(1_u64..).skip(from as usize);
        let facts: Vec<cpb::IngestedFact> = left
            .map(|(id, n)| cpb::IngestedFact {
                cover: Some(crate::v1::Cover {
                    root: payments().root,
                    ..Default::default()
                }),
                fact: Some(crate::pack(&account::fact::PaymentReceived {
                    cents: n as i64 * 100,
                })),
                external_id: format!("{SECOND}/{id}"),
                after: Some(past(n)),
                ..Default::default()
            })
            .collect();
        if facts.is_empty() {
            if let Some(stop) = &db.stop {
                stop.fire();
            }
            return cpb::ReadResponse::default();
        }
        cpb::ReadResponse {
            facts,
            through: Some(past(RECORDS.len() as u64)),
        }
    }
}

/// Its store's failure: what a closed store answers, retryable.
fn closed() -> CodedError {
    CodedError::retryable_bug(RetryableStatus::Unavailable, "toy-payments-db-closed", [])
}

impl IngesterService for Payments {
    fn read<'a>(
        &'a self,
        req: &'a cpb::ReadRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReadResponse, CodedError>> {
        Box::pin(async move {
            if req.feed == SECOND {
                return Ok(self.read_second(read_past(req.from.as_ref())));
            }
            let from = read_past(req.from.as_ref());
            {
                let mut db = self.db();
                db.calls.push(format!("read {from}"));
                if db.reads_failing > 0 {
                    db.reads_failing -= 1;
                    return Err(closed());
                }
            }
            let rootless = self.db().rootless;
            let keyed = self.db().keyed;
            let left = RECORDS.iter().zip(1_u64..).skip(from as usize);
            let facts: Vec<cpb::IngestedFact> = left
                .map(|(id, n)| (keyed.ids(id), n))
                .map(|((external_id, fact_id), n)| cpb::IngestedFact {
                    cover: Some(crate::v1::Cover {
                        root: payments().root.filter(|_| rootless != Some(n)),
                        ..Default::default()
                    }),
                    fact: Some(crate::pack(&account::fact::PaymentReceived {
                        cents: n as i64 * 100,
                    })),
                    external_id,
                    fact_id,
                    after: Some(past(n)),
                    ..Default::default()
                })
                .collect();
            if facts.is_empty() {
                if let Some(stop) = &self.db().stop {
                    stop.fire();
                }
                return Ok(cpb::ReadResponse::default());
            }
            Ok(cpb::ReadResponse {
                facts,
                through: Some(past(RECORDS.len() as u64)),
            })
        })
    }

    fn positions<'a>(
        &'a self,
        req: &'a cpb::FeedPositionsRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::FeedPositionsResponse, CodedError>> {
        Box::pin(async move {
            let mut db = self.db();
            db.calls.push("positions".to_string());
            db.stamped.push(req.store.clone());
            if db.closed {
                // Asked again after its failure: the serve never took the
                // first failure for "never read"; stop it there.
                let asked = db.calls.iter().filter(|call| *call == "positions").count();
                if let (2.., Some(stop)) = (asked, &db.stop) {
                    stop.fire();
                }
                return Err(closed());
            }
            let mut positions = vec![cpb::FeedPosition {
                feed: FEED.to_string(),
                cursor: db.held.map(past),
            }];
            if let Some(held) = db.second {
                positions.push(cpb::FeedPosition {
                    feed: SECOND.to_string(),
                    cursor: held.map(past),
                });
            }
            Ok(cpb::FeedPositionsResponse { positions })
        })
    }

    fn advance<'a>(
        &'a self,
        req: &'a cpb::FeedAdvanceRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::FeedAdvanceResponse, CodedError>> {
        Box::pin(async move {
            let (to, from) = (read_past(req.past.as_ref()), read_past(req.held.as_ref()));
            let mut db = self.db();
            if req.feed == SECOND {
                db.calls.push(format!("{SECOND}: advance {to}"));
                db.second = Some(Some(to));
                return Ok(cpb::FeedAdvanceResponse {});
            }
            db.calls.push(format!("advance {to} from {from}"));
            db.stamped.push(req.store.clone());
            if std::mem::take(&mut db.moved_once) {
                db.held = Some(to);
                return Err(moved(to, from));
            }
            if let Some(store) = db.watched.clone() {
                db.at_advance.push(recorded(&store));
            }
            if db.held.unwrap_or(0) < to {
                db.held = Some(to);
            }
            Ok(cpb::FeedAdvanceResponse {})
        })
    }
}

/// The ingester's refusal of an advance from `from`, held at `held`:
/// another instance moved it.
fn moved(held: u64, from: u64) -> CodedError {
    CodedError {
        errors: Vec::new(),
        key: crate::v1::AngzarrReason::PositionMoved
            .as_str_name()
            .to_string(),
        args: [
            ("component".to_string(), INGESTER.to_string()),
            ("expected".to_string(), from.to_string()),
            ("actual".to_string(), held.to_string()),
        ]
        .into_iter()
        .collect(),
        code: crate::angzarr_router::error::Code::FailedPrecondition,
    }
}

/// An ingester's descriptor: `name`, recording `sends`.
fn ingester_descriptor(name: &str, sends: &[String]) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        rules_version: "v1".to_string(),
        kind: Some(component_descriptor::Kind::Ingester(IngesterDescriptor {
            sends: sends.to_vec(),
        })),
    }
}

/// The toys' registry, with [`Payments`] registered as [`INGESTER`], its
/// store `db`.
fn with_payments(db: &Arc<Mutex<Db>>) -> Registry {
    let mut registry = registry();
    let ingester = Payments { db: db.clone() };
    let descriptor = ingester_descriptor(INGESTER, &[payment_received()]);
    registry.described_ingester(descriptor, ingester).unwrap();
    registry
}

/// The account, every payment failing as its destination's own retryable
/// failure (its store down, say), and [`Payments`] as [`INGESTER`].
fn with_account_down(db: &Arc<Mutex<Db>>) -> Registry {
    let mut registry = Registry::new();
    let upcaster = crate::Upcaster::new("account-upcaster", "account");
    let asked = db.clone();
    let down = move |table: crate::angzarr_router::aggregate::AggregateDispatch<_>| {
        table.on_fact(&payment_received(), move |fact, _, _| {
            asked.lock().unwrap().refused.push(fact.clone());
            let status = RetryableStatus::Unavailable;
            Err(crate::angzarr_router::error::Bug::retryable(
                status,
                "toy-account-down",
                [],
            ))
        })
    };
    let account = crate::toys::generated::<crate::toys::Account>();
    (registry.register::<crate::toys::Account>(account, upcaster, down)).unwrap();
    let descriptor = ingester_descriptor(INGESTER, &[payment_received()]);
    let ingester = Payments { db: db.clone() };
    registry.described_ingester(descriptor, ingester).unwrap();
    registry
}

/// The external ids of the payments recorded on [`payments`], in order.
fn recorded(store: &MemoryStore) -> Vec<String> {
    let events = payloads::<AccountEvent>(&[stored(store, &payments())]);
    (events.into_iter())
        .filter_map(|event| match event {
            AccountEvent::Received(received) => Some(received.external_id),
            _ => None,
        })
        .collect()
}

/// The id of the fact that `page`'s event was recorded for.
fn fact_of(page: &crate::v1::EventPage) -> Option<crate::v1::Uuid> {
    use crate::v1::event_meta::Causation;
    match page.meta.as_ref()?.causation.as_ref()? {
        Causation::Fact(fact) => fact.fact_id.clone(),
        _ => None,
    }
}

/// A serve of [`INGESTER`] over `store` and `registry` until its stop
/// fires (`db`'s, handed to the ingester), every report kept, as each
/// one's debug line.
fn served(
    store: &MemoryStore,
    registry: &Arc<Registry>,
    db: &Arc<Mutex<Db>>,
) -> (Result<(), Misconfigured>, Vec<String>) {
    let served = served_under(store, registry, db, no_retries());
    (served.ended, served.reports)
}

/// What a serve came to: how it ended, its reports (each one's debug
/// line).
struct Served {
    ended: Result<(), Misconfigured>,
    reports: Vec<String>,
}

/// [`served`], a retryable failure retried as `retry` says.
fn served_under(
    store: &MemoryStore,
    registry: &Arc<Registry>,
    db: &Arc<Mutex<Db>>,
    retry: crate::OnRetryable,
) -> Served {
    let (handle, stop) = angzarr_bus::stop();
    db.lock().unwrap().stop = Some(handle);
    let settings = Settings::new(registry.clone()).on_retryable(retry);
    let kernel = Kernel::new(settings);
    let reports = Mutex::new(Vec::new());
    let report = |seen: &Ingesting<'_>| reports.lock().unwrap().push(format!("{seen:?}"));
    let ended = Ingest::new(store, &kernel)
        .serve(INGESTER, stop, report)
        .ready();
    Served {
        ended,
        reports: reports.into_inner().unwrap(),
    }
}

/// WHY: a serve names its ingester; one never registered is the host's
/// misconfiguration, refused before anything is read.
#[test]
fn serving_an_unregistered_ingester_is_refused() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    let (ended, _) = served(&store, &registry, &Arc::default());
    assert_eq!(
        ended,
        Err(Misconfigured::UnknownComponent {
            component: INGESTER.to_string()
        })
    );
}

/// C-1297. WHY: the ingester's position is its own (decision 14.173):
/// angzarr keeps none and asks it before reading anything, then reads
/// after it, so a record it already holds is never recorded again and the
/// one after it is recorded, its position then moved past it.
#[test]
fn an_ingester_resumes_from_its_own_position() {
    let db = Arc::new(Mutex::new(Db {
        held: Some(3),
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = Arc::new(with_payments(&db));

    let (ended, _) = served(&store, &registry, &db);

    assert_eq!(ended, Ok(()));
    let calls = db.lock().unwrap().calls.clone();
    assert_eq!(calls.first().map(String::as_str), Some("positions"));
    assert_eq!(calls.get(1).map(String::as_str), Some("read 3"));
    assert_eq!(recorded(&store), ["pi_4"]);
    assert_eq!(db.lock().unwrap().held, Some(4));
}

/// C-1298. WHY: each fact is keyed by the outside record's own id
/// (decision 14.173), so a record read again after its advance was lost (a
/// crash between the fact and the advance) is answered DUPLICATE: recorded
/// once, and the ingester then moved past it.
#[test]
fn a_record_read_again_is_recorded_once() {
    let db = Arc::new(Mutex::new(Db {
        held: Some(3),
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = Arc::new(with_payments(&db));
    let (first, _) = served(&store, &registry, &db);
    assert_eq!(first, Ok(()));
    assert_eq!(recorded(&store), ["pi_4"]);
    // Its advance lost: it still holds the feed past pi_3.
    db.lock().unwrap().held = Some(3);

    let (_, reports) = served(&store, &registry, &db);

    let pi_4: Vec<&String> = (reports.iter())
        .filter(|report| report.contains("\"pi_4\""))
        .collect();
    assert_eq!(pi_4.len(), 1, "{reports:?}");
    assert!(pi_4[0].contains("Duplicate"), "{reports:?}");
    assert_eq!(recorded(&store), ["pi_4"]);
    assert_eq!(db.lock().unwrap().held, Some(4));
}

/// WHY: a record without an id of its own is known by the id that the ingester's
/// component library made of its fact, and by no other: a coordinator that made one
/// of the empty record id would take every such fact for the first. Where the record
/// has an id, that one is the coordinator's to make, whatever came with it.
#[test]
fn a_fact_is_known_by_its_records_id_or_else_by_the_one_the_ingester_made() {
    let of_record = angzarr_proto::ids::external_fact_id;
    for (keyed, ids) in [
        (Keyed::Record, ["pi_3", "pi_4"].map(of_record)),
        (Keyed::Made, ["pi_3", "pi_4"].map(made_of)),
        (Keyed::Both, ["pi_3", "pi_4"].map(of_record)),
    ] {
        let db = Arc::new(Mutex::new(Db {
            held: Some(2),
            keyed,
            ..Db::default()
        }));
        let store = MemoryStore::new();
        let registry = Arc::new(with_payments(&db));
        // Its advance lost, it reads both again.
        for _ in 0..2 {
            db.lock().unwrap().held = Some(2);
            let (ended, _) = served(&store, &registry, &db);
            assert_eq!(ended, Ok(()));
        }
        let book = stored(&store, &payments());
        let recorded: Vec<_> = book.pages.iter().map(fact_of).collect();
        assert_eq!(recorded, ids.map(Some), "{keyed:?}: each once");
    }
}

/// WHY: a fact that nothing keys would be recorded again at each reading.
#[test]
fn a_fact_that_nothing_keys_stops_its_feed() {
    let db = Arc::new(Mutex::new(Db {
        held: Some(2),
        keyed: Keyed::Nothing,
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = Arc::new(with_payments(&db));
    let served = served_under(&store, &registry, &db, no_retries());
    failed_alone(&served, &store, "", "EmptyExternalId");
    assert_eq!(recorded(&store), [""; 0]);
    assert_eq!(db.lock().unwrap().held, Some(2));
}

/// C-1299. WHY: an ingester that cannot say where it is has failed: nothing of
/// its feed is read, its silence is never taken for "never read" (which
/// would record the feed again from its start), it is reported unanswered
/// (UNAVAILABLE ANGZARR_REASON_PROJECTOR_POSITION_UNANSWERED, DEGRADED),
/// and it is asked again.
#[test]
fn an_ingester_that_cannot_say_where_it_is_reads_nothing() {
    let db = Arc::new(Mutex::new(Db {
        held: Some(3),
        closed: true,
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = Arc::new(with_payments(&db));

    let (ended, reports) = served(&store, &registry, &db);

    assert_eq!(ended, Ok(()));
    assert_eq!(db.lock().unwrap().calls, ["positions", "positions"]);
    assert!(recorded(&store).is_empty());
    assert!(
        reports
            .iter()
            .any(|report| report.contains("PositionUnanswered")),
        "{reports:?}"
    );
}

/// A serve of [`Payments`] holding the feed past pi_1, turning pi_3 into a
/// fact with no root.
fn rootless_pi_3() -> (Served, MemoryStore, Arc<Mutex<Db>>) {
    let db = Arc::new(Mutex::new(Db {
        held: Some(1),
        rootless: Some(3),
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = Arc::new(with_payments(&db));
    let served = served_under(&store, &registry, &db, no_retries());
    (served, store, db)
}

/// That `served` reported the fact of record `external_id` failed, once,
/// for `why`, and that `store` keeps no letter of it.
#[track_caller]
fn failed_alone(served: &Served, store: &MemoryStore, external_id: &str, why: &str) {
    let failed: Vec<&String> = (served.reports.iter())
        .filter(|report| report.starts_with("Failed"))
        .collect();
    let [failed] = failed.as_slice() else {
        panic!("one failure, not {:?}", served.reports);
    };
    assert!(failed.contains(external_id), "{failed}");
    assert!(failed.contains(why), "{failed}");
    assert_eq!(crate::toys::letters(store), []);
}

/// WHY: a record passed without its fact recorded is lost, and nothing keeps
/// it for later (ruling 430): a fact the ingester got wrong (one with no
/// root) is reported and stops its feed there, the ingester's position left
/// where it was. The fact before it is recorded, none after it is.
#[test]
fn a_fact_the_ingester_got_wrong_stops_its_feed_where_it_was() {
    let (served, store, db) = rootless_pi_3();

    assert_eq!(served.ended, Ok(()));
    failed_alone(&served, &store, "pi_3", "NoRoot");
    assert_eq!(recorded(&store), ["pi_2"]);
    let db = db.lock().unwrap();
    assert_eq!(db.calls, ["positions", "read 1"], "no advance");
    assert_eq!(db.held, Some(1));
}

/// WHY: a feed stopped by a fact stays where the ingester holds it, so what
/// starts it again is the next serve: once the ingester is mended the fact
/// that failed is recorded, and the one before it, read again, once.
#[test]
fn the_next_serve_reads_a_stopped_feed_again() {
    let (_, store, db) = rootless_pi_3();
    db.lock().unwrap().rootless = None;

    let (ended, _) = served(&store, &Arc::new(with_payments(&db)), &db);

    assert_eq!(ended, Ok(()));
    assert_eq!(recorded(&store), ["pi_2", "pi_3", "pi_4"]);
    assert_eq!(db.lock().unwrap().held, Some(4));
}

/// WHY: a fact its destination fails to record (unreachable, a lost race) is
/// tried again under the retry policy, the kernel's alone: tried again by the
/// ingester too, its business logic would be called nine times. Its tries
/// spent, it is still recorded nowhere, so its feed stops there as for any fact that failed, and the
/// record after it is not read past it.
#[test]
fn a_fact_its_destination_cannot_record_is_retried_then_stops_its_feed() {
    let db = Arc::new(Mutex::new(Db {
        held: Some(2),
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = Arc::new(with_account_down(&db));
    let retry = crate::OnRetryable {
        max_retries: 2,
        ..crate::OnRetryable::default()
    };

    let served = served_under(&store, &registry, &db, retry);

    assert_eq!(served.ended, Ok(()));
    failed_alone(&served, &store, "pi_3", "toy-account-down");
    assert!(recorded(&store).is_empty());
    let db = db.lock().unwrap();
    let pi_3 = crate::pack(&account::fact::PaymentReceived { cents: 300 });
    assert_eq!(db.refused.len(), 3, "three times in all: {:?}", db.refused);
    assert!(db.refused.iter().all(|asked| *asked == pi_3), "pi_4 never");
    assert_eq!(db.held, Some(2));
}

/// A time whose waits never end, the first of them stopping the serve.
struct StoppedWhileWaiting(Arc<Mutex<Db>>);

impl crate::Time for StoppedWhileWaiting {
    fn now(&self) -> crate::Timestamp {
        crate::Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }

    fn sleep(&self, _: std::time::Duration) -> BoxFuture<'_, ()> {
        self.0.lock().unwrap().stop.as_ref().unwrap().fire();
        Box::pin(std::future::pending())
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// WHY: a stop has to end in time while a fact waits to be tried again: it is
/// tried no more, nothing is reported failed, and the feed stays before it,
/// for the next serve to read it again.
#[test]
fn a_stop_ends_the_wait_of_a_fact_that_is_to_be_tried_again() {
    let db = Arc::new(Mutex::new(Db {
        held: Some(2),
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = Arc::new(with_account_down(&db));
    let (handle, stop) = angzarr_bus::stop();
    db.lock().unwrap().stop = Some(handle);
    let settings = Settings::new(registry).time_with(Arc::new(StoppedWhileWaiting(db.clone())));
    let kernel = Kernel::new(settings);
    let reports = Mutex::new(Vec::new());
    let report = |seen: &Ingesting<'_>| reports.lock().unwrap().push(format!("{seen:?}"));

    let ended = (Ingest::new(&store, &kernel).serve(INGESTER, stop, report)).ready();

    assert_eq!(ended, Ok(()));
    assert!(reports.lock().unwrap().is_empty());
    assert_eq!(db.lock().unwrap().refused.len(), 1);
    assert_eq!(db.lock().unwrap().held, Some(2));
}

/// WHY: an ingester is served by no program alone yet: a program told that it
/// is one component would serve a feed that no coordinator reads.
#[test]
fn an_ingester_alone_is_no_logic_to_serve() {
    let mut registry = Registry::new();
    let descriptor = ingester_descriptor(INGESTER, &[]);
    let ingester = Payments { db: Arc::default() };
    let added = registry.described_ingester(descriptor.clone(), ingester);
    added.expect("registered");
    assert_eq!(registry.descriptors(), [descriptor]);
    assert!(registry.logic().is_none());
}

/// WHY: an ingester's sends are the whole set of facts it may record
/// (decision 14.126's rule, an ingester's by decision 14.173): one its
/// sends do not list is its bug, ANGZARR_REASON_UNDECLARED_OUTPUT, never
/// recorded, and stops its feed.
#[test]
fn a_fact_its_sends_do_not_list_is_the_ingesters_bug() {
    let db = Arc::new(Mutex::new(Db {
        held: Some(3),
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let mut registry = registry();
    let ingester = Payments { db: db.clone() };
    let sends_nothing = ingester_descriptor(INGESTER, &[]);
    registry
        .described_ingester(sends_nothing, ingester)
        .unwrap();

    let served = served_under(&store, &Arc::new(registry), &db, no_retries());

    let undeclared = "ANGZARR_REASON_UNDECLARED_OUTPUT";
    failed_alone(&served, &store, "pi_4", undeclared);
    assert!(recorded(&store).is_empty());
    assert_eq!(db.lock().unwrap().held, Some(3));
}

/// WHY: a fact that fails stops its own feed and no other: the ingester's
/// other feed is read and recorded to its end.
#[test]
fn a_fact_that_fails_stops_its_own_feed_alone() {
    let db = Arc::new(Mutex::new(Db {
        held: Some(2),
        rootless: Some(3),
        second: Some(None),
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = Arc::new(with_payments(&db));

    let served = served_under(&store, &registry, &db, no_retries());

    failed_alone(&served, &store, "pi_3", "NoRoot");
    let second: Vec<String> = RECORDS.iter().map(|id| format!("{SECOND}/{id}")).collect();
    assert_eq!(recorded(&store), second);
    let db = db.lock().unwrap();
    assert_eq!((db.held, db.second), (Some(2), Some(Some(4))));
}

/// C-1301. WHY: an ingester records facts only (decision 14.173): what an
/// outside system reports has already happened, and a command, which its
/// destination may refuse, would leave the ingester holding a record
/// nobody recorded. A declaration whose sends name a command is refused
/// when it is registered, UNDECLARED_OUTPUT naming the command, and the
/// ingester is not registered.
#[test]
fn an_ingester_whose_sends_name_a_command_is_refused() {
    use coded_diagnostic::Diagnostic as _;
    let command = <account::cmd::Withdraw as prost::Name>::full_name();
    let mut registry = registry();
    let ingester = Payments { db: Arc::default() };
    let descriptor = ingester_descriptor(INGESTER, &[payment_received(), command.clone()]);

    let refused = registry
        .described_ingester(descriptor, ingester)
        .err()
        .expect("refused");

    assert_eq!(refused.code(), "ANGZARR_REASON_UNDECLARED_OUTPUT");
    let named = (refused.args().into_iter())
        .any(|(name, value)| name == "output_type" && format!("{value:?}").contains(&command));
    assert!(named, "{refused:?}");
    assert_eq!(registry.kind_of(INGESTER), None);
}

/// C-1301. WHY: the refusal of an ingester whose sends name a command
/// must not depend on the order of registration: an ingester registered
/// before the aggregate taking that command would otherwise pass, and
/// send it as a fact nobody records. The aggregate registered after it is
/// refused, UNDECLARED_OUTPUT naming the ingester and the command, and is
/// not registered.
#[test]
fn an_aggregate_taking_a_command_an_ingester_sends_is_refused() {
    use coded_diagnostic::Diagnostic as _;
    let command = <account::cmd::Withdraw as prost::Name>::full_name();
    let mut registry = Registry::new();
    let ingester = Payments { db: Arc::default() };
    let descriptor = ingester_descriptor(INGESTER, &[payment_received(), command.clone()]);
    (registry.described_ingester(descriptor, ingester)).expect("no aggregate takes it yet");

    let upcaster = crate::Upcaster::new("account-upcaster", "account");
    let refused = crate::toys::register::<crate::toys::Account>(&mut registry, upcaster)
        .expect_err("refused");

    assert_eq!(refused.code(), "ANGZARR_REASON_UNDECLARED_OUTPUT");
    let named = |arg: &str, wanted: &str| {
        (refused.args().into_iter())
            .any(|(name, value)| name == arg && format!("{value:?}").contains(wanted))
    };
    assert!(named("output_type", &command), "{refused:?}");
    assert!(named("component", INGESTER), "{refused:?}");
    assert_eq!(registry.kind_of("account"), None);
}

/// C-1301. WHY: an aggregate described again (a child restarted,
/// C-0563) is listed by its new descriptor whole, its commands among it:
/// one that newly takes a command a registered ingester sends would let
/// the ingester send it as a fact nobody records, the order-independent
/// refusal bypassed. The new descriptor is refused, UNDECLARED_OUTPUT
/// naming the ingester and the command, and the old one kept.
#[test]
fn an_aggregate_described_again_to_take_a_command_an_ingester_sends_is_refused() {
    use crate::v1::component_descriptor::Kind;
    use coded_diagnostic::Diagnostic as _;
    let command = <account::cmd::Withdraw as prost::Name>::full_name();
    let mut registry = Registry::new();
    let mut without = crate::toys::generated::<crate::toys::Account>();
    if let Some(Kind::Aggregate(aggregate)) = without.kind.as_mut() {
        aggregate.commands.retain(|c| c.type_name != command);
    }
    let description = (registry.described_handler("account", Unasked, without))
        .expect("it takes no command an ingester sends");
    let ingester = Payments { db: Arc::default() };
    let descriptor = ingester_descriptor(INGESTER, &[payment_received(), command.clone()]);
    (registry.described_ingester(descriptor, ingester)).expect("no aggregate takes it yet");

    let refused = description
        .replace(crate::toys::generated::<crate::toys::Account>())
        .expect_err("refused");

    assert_eq!(refused.code(), "ANGZARR_REASON_UNDECLARED_OUTPUT");
    let named = |arg: &str, wanted: &str| {
        (refused.args().into_iter())
            .any(|(name, value)| name == arg && format!("{value:?}").contains(wanted))
    };
    assert!(named("output_type", &command), "{refused:?}");
    assert!(named("component", INGESTER), "{refused:?}");
    assert!(!registry.catalog().takes_command(&command), "the old kept");
}

/// An aggregate's handler that is never asked anything: what registers an
/// aggregate by its descriptor alone.
struct Unasked;

impl crate::angzarr_router::cpb::CommandHandlerService for Unasked {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move { unreachable!("registered, never asked") })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("registered, never asked") })
    }
}

/// WHY: the ingester records a position only when Advance asks, after
/// every fact before it is recorded (decision 14.173, the projector's
/// rule): a crash between the facts and the advance reads them again,
/// each answered DUPLICATE, but an advance before them would lose them.
/// The ingester reads the store at the moment it is asked to advance.
#[test]
fn an_ingester_is_advanced_only_after_its_facts_are_recorded() {
    let store = MemoryStore::new();
    let db = Arc::new(Mutex::new(Db {
        watched: Some(store.clone()),
        ..Db::default()
    }));
    let registry = Arc::new(with_payments(&db));

    let (ended, _) = served(&store, &registry, &db);

    assert_eq!(ended, Ok(()));
    let db = db.lock().unwrap();
    assert_eq!(
        db.calls,
        ["positions", "read 0", "advance 4 from 0", "read 4"]
    );
    assert_eq!(db.at_advance, [RECORDS.to_vec()]);
    assert_eq!(db.held, Some(4));
}

/// WHY: a Read that fails (the feed unreachable) holds the feed: it is
/// reported and read again from where it was after the retry delay, never
/// dead-lettered, since no record failed (ingesters.md §4).
#[test]
fn a_read_that_fails_holds_the_feed_and_reads_it_again() {
    let db = Arc::new(Mutex::new(Db {
        held: Some(3),
        reads_failing: 1,
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = Arc::new(with_payments(&db));

    let served = served_under(&store, &registry, &db, no_retries());

    assert_eq!(served.ended, Ok(()));
    assert_eq!(crate::toys::letters(&store), []);
    assert!(
        served
            .reports
            .iter()
            .any(|report| report.starts_with("ReadFailed")),
        "{:?}",
        served.reports
    );
    let db = db.lock().unwrap();
    assert_eq!(
        db.calls,
        [
            "positions",
            "read 3",
            "read 3",
            "advance 4 from 3",
            "read 4"
        ]
    );
    assert_eq!(recorded(&store), ["pi_4"]);
}

/// WHY: an advance refused as moved (decision 14.173) says the ingester is not where the
/// serve read it: the serve asks it where it is and reads on from its
/// answer, never advancing from a position it no longer holds.
#[test]
fn an_advance_refused_as_moved_asks_where_the_ingester_is() {
    let db = Arc::new(Mutex::new(Db {
        held: Some(3),
        moved_once: true,
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = Arc::new(with_payments(&db));

    let (ended, _) = served(&store, &registry, &db);

    assert_eq!(ended, Ok(()));
    let db = db.lock().unwrap();
    let calls = [
        "positions",
        "read 3",
        "advance 4 from 3",
        "positions",
        "read 4",
    ];
    assert_eq!(db.calls, calls);
    assert_eq!(db.held, Some(4));
}

/// WHY: every ask of the ingester's position, and every advance, carries
/// the store's identity (decision 14.173): an ingester holding
/// positions of another store's facts clears them before it answers.
#[test]
fn every_ask_carries_the_stores_identity() {
    let db = Arc::new(Mutex::new(Db {
        held: Some(3),
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = Arc::new(with_payments(&db));
    let kernel = Kernel::new(Settings::new(registry.clone()).on_retryable(no_retries()));
    let (handle, stop) = angzarr_bus::stop();
    db.lock().unwrap().stop = Some(handle);
    let identity = angzarr_proto::uuid::Uuid::from_bytes([9; 16]);

    let ingest = Ingest::new(&store, &kernel).identified(Some(identity));
    let ended = ingest.serve(INGESTER, stop, |_: &Ingesting<'_>| {}).ready();

    assert_eq!(ended, Ok(()));
    let stamp = Some(crate::v1::Uuid::from_bytes([9; 16]));
    assert_eq!(db.lock().unwrap().stamped, [stamp.clone(), stamp]);
}
