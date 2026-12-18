//! An ingester served (decision 14.173): an outside feed's records
//! recorded as facts, each keyed by the record's own id; its position its
//! own, asked before anything is read and advanced only after the facts
//! are recorded. Every await of these tests is ready at once (an in-memory
//! store, the kernel's inert time, a fake ingester), so a serve runs to its
//! end in one poll, and an interleaving is one the fake injects, never a
//! sleep.

use std::sync::{Arc, Mutex};

use angzarr_bus::StopHandle;

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{CodedError, RetryableStatus};
use crate::angzarr_router::router::IngesterComponent;
use crate::toys::account;
use crate::toys::prelude::*;
use crate::toys::{cover, no_retries, payloads, registry, stored, AccountEvent};
use crate::v1::{component_descriptor, ComponentDescriptor, Cover, IngesterDescriptor};
use crate::{Ingest, Ingested, Ingesting, Kernel, Misconfigured, Registry};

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
}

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

/// Its store's failure: what a closed store answers, retryable.
fn closed() -> CodedError {
    CodedError::retryable_bug(RetryableStatus::Unavailable, "toy-payments-db-closed", [])
}

impl IngesterComponent for Payments {
    fn name(&self) -> &str {
        INGESTER
    }

    async fn read(&self, req: &cpb::ReadRequest) -> Result<cpb::ReadResponse, CodedError> {
        let from = read_past(req.from.as_ref());
        self.db().calls.push(format!("read {from}"));
        let left = RECORDS.iter().zip(1_u64..).skip(from as usize);
        let facts: Vec<cpb::IngestedFact> = left
            .map(|(id, n)| cpb::IngestedFact {
                root: payments().root,
                fact: Some(crate::pack(&account::fact::PaymentReceived {
                    cents: n as i64 * 100,
                })),
                external_id: id.to_string(),
                after: Some(past(n)),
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
    }

    async fn positions(
        &self,
        _: &cpb::FeedPositionsRequest,
    ) -> Result<cpb::FeedPositionsResponse, CodedError> {
        let mut db = self.db();
        db.calls.push("positions".to_string());
        if db.closed {
            // Asked again after its failure: the serve never took the
            // first failure for "never read"; stop it there.
            let asked = db.calls.iter().filter(|call| *call == "positions").count();
            if let (2.., Some(stop)) = (asked, &db.stop) {
                stop.fire();
            }
            return Err(closed());
        }
        Ok(cpb::FeedPositionsResponse {
            positions: vec![cpb::FeedPosition {
                feed: FEED.to_string(),
                cursor: db.held.map(past),
            }],
        })
    }

    async fn advance(
        &self,
        req: &cpb::FeedAdvanceRequest,
    ) -> Result<cpb::FeedAdvanceResponse, CodedError> {
        let (to, from) = (read_past(req.past.as_ref()), read_past(req.held.as_ref()));
        let mut db = self.db();
        db.calls.push(format!("advance {to} from {from}"));
        if db.held.unwrap_or(0) < to {
            db.held = Some(to);
        }
        Ok(cpb::FeedAdvanceResponse {})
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

/// A serve of [`INGESTER`] over `store` and `registry` until its stop
/// fires (`db`'s, handed to the ingester), every report kept, as each
/// one's debug line.
fn served(
    store: &MemoryStore,
    registry: &Registry,
    db: &Arc<Mutex<Db>>,
) -> (Result<Ingested, Misconfigured>, Vec<String>) {
    let (handle, stop) = angzarr_bus::stop();
    db.lock().unwrap().stop = Some(handle);
    let kernel = Kernel::new(registry).on_retryable(no_retries());
    let reports = Mutex::new(Vec::new());
    let report = |seen: &Ingesting<'_>| reports.lock().unwrap().push(format!("{seen:?}"));
    let ended = Ingest::new(store, &kernel)
        .serve(INGESTER, stop, report)
        .ready();
    (ended, reports.into_inner().unwrap())
}

/// WHY: a serve names its ingester; one never registered is the host's
/// misconfiguration, refused before anything is read.
#[test]
fn serving_an_unregistered_ingester_is_refused() {
    let store = MemoryStore::new();
    let registry = registry();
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
    let registry = with_payments(&db);

    let (ended, _) = served(&store, &registry, &db);

    assert_eq!(ended, Ok(Ingested::Stopped));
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
    let registry = with_payments(&db);
    let (first, _) = served(&store, &registry, &db);
    assert_eq!(first, Ok(Ingested::Stopped));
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

/// C-1299. WHY: as for a projector that keeps its own position (decision
/// 14.172), an ingester that cannot say where it is has failed: nothing of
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
    let registry = with_payments(&db);

    let (ended, reports) = served(&store, &registry, &db);

    assert_eq!(ended, Ok(Ingested::Stopped));
    assert_eq!(db.lock().unwrap().calls, ["positions", "positions"]);
    assert!(recorded(&store).is_empty());
    assert!(
        reports
            .iter()
            .any(|report| report.contains("PositionUnanswered")),
        "{reports:?}"
    );
}
