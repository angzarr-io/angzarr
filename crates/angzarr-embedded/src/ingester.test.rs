//! An ingester served (decision 14.173): an outside feed's records
//! recorded as facts, each keyed by the record's own id; its position its
//! own, asked before anything is read and advanced only after the facts
//! are recorded. Every await of these tests is ready at once (an in-memory
//! store, the kernel's inert time, a fake ingester), so a serve runs to its
//! end in one poll, and an interleaving is one the fake injects, never a
//! sleep.

use std::future::Future as _;
use std::sync::{Arc, Mutex};

use angzarr_ports::{DeadLetterStore as _, LetterId};

use angzarr_bus::StopHandle;

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{CodedError, RetryableStatus};
use crate::angzarr_router::router::IngesterComponent;
use crate::toys::account;
use crate::toys::prelude::*;
use crate::toys::{cover, no_retries, payloads, registry, stored, AccountEvent};
use crate::v1::{component_descriptor, ComponentDescriptor, Cover, IngesterDescriptor};
use crate::{
    FailureSetting, HandlerFailures, Ingest, Ingested, Ingesting, Kernel, MemoryDeadLetters,
    Misconfigured, OnHandlerFailure, Registry,
};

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
    /// The record of [`SECOND`] it turns into a fact with no root: its
    /// bug there.
    second_rootless: Option<u64>,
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
        let rootless = db.second_rootless;
        let left = RECORDS.iter().zip(1_u64..).skip(from as usize);
        let facts: Vec<cpb::IngestedFact> = left
            .map(|(id, n)| cpb::IngestedFact {
                root: payments().root.filter(|_| rootless != Some(n)),
                fact: Some(crate::pack(&account::fact::PaymentReceived {
                    cents: n as i64 * 100,
                })),
                external_id: format!("{SECOND}/{id}"),
                after: Some(past(n)),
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

impl IngesterComponent for Payments {
    fn name(&self) -> &str {
        INGESTER
    }

    async fn read(&self, req: &cpb::ReadRequest) -> Result<cpb::ReadResponse, CodedError> {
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
        let left = RECORDS.iter().zip(1_u64..).skip(from as usize);
        let facts: Vec<cpb::IngestedFact> = left
            .map(|(id, n)| cpb::IngestedFact {
                root: payments().root.filter(|_| rootless != Some(n)),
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
        req: &cpb::FeedPositionsRequest,
    ) -> Result<cpb::FeedPositionsResponse, CodedError> {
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
    }

    async fn advance(
        &self,
        req: &cpb::FeedAdvanceRequest,
    ) -> Result<cpb::FeedAdvanceResponse, CodedError> {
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
    }
}

/// The ingester's refusal of an advance from `from`, held at `held`:
/// another instance moved it (decision 14.172's sequencing fault).
fn moved(held: u64, from: u64) -> CodedError {
    CodedError {
        code: crate::v1::AngzarrReason::PositionMoved
            .as_str_name()
            .to_string(),
        extras: [
            ("component".to_string(), INGESTER.to_string()),
            ("expected".to_string(), from.to_string()),
            ("actual".to_string(), held.to_string()),
        ]
        .into_iter()
        .collect(),
        grpc: crate::angzarr_router::error::GrpcCode::FailedPrecondition,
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
    let down = |table: crate::angzarr_router::aggregate::AggregateDispatch<_>| {
        table.on_fact(&payment_received(), |_, _, _| {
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

/// A serve of [`INGESTER`] over `store` and `registry` until its stop
/// fires (`db`'s, handed to the ingester), every report kept, as each
/// one's debug line.
fn served(
    store: &MemoryStore,
    registry: &Registry,
    db: &Arc<Mutex<Db>>,
) -> (Result<Ingested, Misconfigured>, Vec<String>) {
    let served = served_under(
        store,
        registry,
        db,
        (OnHandlerFailure::default(), no_retries()),
    );
    (served.ended, served.reports)
}

/// What a serve came to: how it ended, its reports (each one's debug
/// line), and the dead letters it raised.
struct Served {
    ended: Result<Ingested, Misconfigured>,
    reports: Vec<String>,
    letters: Vec<crate::v1::AngzarrDeadLetter>,
}

/// [`served`], [`INGESTER`] following `mode` once its own failure is
/// dead-lettered, a retryable failure retried as `retry` says. A feed parked is read no more: the serve is stopped when
/// it reports one parked, as an operator would find it.
fn served_under(
    store: &MemoryStore,
    registry: &Registry,
    db: &Arc<Mutex<Db>>,
    under: (OnHandlerFailure, crate::OnRetryable),
) -> Served {
    serve_on(store, registry, db, under).ready()
}

/// [`served_under`] over any store.
async fn serve_on<S: crate::Store>(
    store: &S,
    registry: &Registry,
    db: &Arc<Mutex<Db>>,
    under: (OnHandlerFailure, crate::OnRetryable),
) -> Served {
    serve_until(store, registry, db, (under, true)).await
}

/// [`serve_on`], the serve stopped when it reports a feed parked only if
/// `stop_at_park`: else when a feed it reads has nothing left.
async fn serve_until<S: crate::Store>(
    store: &S,
    registry: &Registry,
    db: &Arc<Mutex<Db>>,
    ((mode, retry), stop_at_park): ((OnHandlerFailure, crate::OnRetryable), bool),
) -> Served {
    let (handle, stop) = angzarr_bus::stop();
    db.lock().unwrap().stop = Some(handle.clone());
    let failures = failures(mode);
    let log = MemoryDeadLetters::new();
    let kernel = Kernel::new(registry)
        .on_retryable(retry)
        .handler_failures(&failures)
        .log_with(&log);
    let reports = Mutex::new(Vec::new());
    let report = |seen: &Ingesting<'_>| {
        let line = format!("{seen:?}");
        if stop_at_park && line.starts_with("Parked") {
            handle.fire();
        }
        reports.lock().unwrap().push(line);
    };
    let ended = Ingest::new(store, &kernel)
        .serve(INGESTER, stop, report)
        .await;
    Served {
        ended,
        reports: reports.into_inner().unwrap(),
        letters: log.letters(),
    }
}

/// [`INGESTER`] following `mode` once its own failure is dead-lettered.
fn failures(mode: OnHandlerFailure) -> HandlerFailures {
    let setting = FailureSetting {
        mode,
        ..FailureSetting::default()
    };
    HandlerFailures::new().component(INGESTER, setting)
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

/// A serve of [`Payments`] holding the feed past pi_2, turning pi_3 into a
/// fact with no root, following `mode`.
fn rootless_pi_3(mode: OnHandlerFailure) -> (Served, MemoryStore, Arc<Mutex<Db>>) {
    let db = Arc::new(Mutex::new(Db {
        held: Some(2),
        rootless: Some(3),
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = with_payments(&db);
    let served = served_under(&store, &registry, &db, (mode, no_retries()));
    (served, store, db)
}

/// The one letter `served` raised: the ingester's, about pi_3's fact.
#[track_caller]
fn lettered_pi_3(served: &Served) {
    let [letter] = served.letters.as_slice() else {
        panic!("one letter, not {:?}", served.letters);
    };
    assert_eq!(letter.source_component, INGESTER);
    assert_eq!(
        letter.source_component_kind,
        crate::v1::ComponentKind::Ingester as i32
    );
    let Some(crate::v1::angzarr_dead_letter::Payload::RejectedFact(fact)) = &letter.payload else {
        panic!("a rejected fact, not {letter:?}");
    };
    let origin = match fact.page.as_ref().and_then(|page| page.provenance.as_ref()) {
        Some(crate::v1::fact_page::Provenance::External(origin)) => origin,
        other => panic!("an external fact, not {other:?}"),
    };
    assert_eq!(origin.external_id, "pi_3");
}

/// C-1300, SKIP. WHY: an ingester's failure setting is every handler's
/// (decision 14.173): its bug (a fact with no root) is dead-lettered and
/// alerted, and under SKIP the feed moves past it (an advance to its
/// record) and goes on: pi_4 is recorded.
#[test]
fn a_fact_the_ingester_got_wrong_is_skipped_under_skip() {
    let (served, store, db) = rootless_pi_3(OnHandlerFailure::Skip);

    assert_eq!(served.ended, Ok(Ingested::Stopped));
    lettered_pi_3(&served);
    assert_eq!(recorded(&store), ["pi_4"]);
    let db = db.lock().unwrap();
    assert!(
        db.calls.iter().any(|call| call == "advance 3 from 2"),
        "{:?}",
        db.calls
    );
    assert_eq!(db.held, Some(4));
}

/// C-1300, PARK. WHY: under PARK, the default, the feed is advanced to the
/// record before the failing one and parked there: nothing after it is
/// read or recorded, the ingester holding the feed past pi_2.
#[test]
fn a_fact_the_ingester_got_wrong_parks_its_feed_under_park() {
    let (served, store, db) = rootless_pi_3(OnHandlerFailure::Park);

    assert_eq!(served.ended, Ok(Ingested::Stopped));
    lettered_pi_3(&served);
    assert!(recorded(&store).is_empty());
    assert!(
        served
            .reports
            .iter()
            .any(|report| report.starts_with("Parked")),
        "{:?}",
        served.reports
    );
    let db = db.lock().unwrap();
    assert_eq!(db.calls, ["positions", "read 2"]);
    assert_eq!(db.held, Some(2));
}

/// WHY: under HALT the feed is parked as under PARK and the whole
/// ingester stops: its serve ends halted, of its own accord.
#[test]
fn a_fact_the_ingester_got_wrong_halts_it_under_halt() {
    let (served, store, db) = rootless_pi_3(OnHandlerFailure::Halt);

    assert_eq!(format!("{:?}", served.ended), "Ok(Halted)");
    lettered_pi_3(&served);
    assert!(recorded(&store).is_empty());
    assert_eq!(db.lock().unwrap().held, Some(2));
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

impl crate::angzarr_router::router::CommandHandler for Unasked {
    fn name(&self) -> &str {
        "account"
    }

    fn command_types(&self) -> Vec<String> {
        Vec::new()
    }

    async fn handle(&self, _: &cpb::HandleRequest) -> Result<cpb::HandleResponse, CodedError> {
        unreachable!("registered, never asked")
    }

    async fn record(&self, _: &cpb::RecordRequest) -> Result<cpb::RecordResponse, CodedError> {
        unreachable!("registered, never asked")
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
    let registry = with_payments(&db);

    let (ended, _) = served(&store, &registry, &db);

    assert_eq!(ended, Ok(Ingested::Stopped));
    let db = db.lock().unwrap();
    assert_eq!(
        db.calls,
        ["positions", "read 0", "advance 4 from 0", "read 4"]
    );
    assert_eq!(db.at_advance, [RECORDS.to_vec()]);
    assert_eq!(db.held, Some(4));
}

/// WHY: a fact its destination fails to record (unreachable, a lost race)
/// is the destination's failure, not the ingester's (ingesters.md §4): it
/// is retried under the retry policy, then dead-lettered at its
/// destination (rejected_fact, the account its component, its retries
/// counted) and passed, the feed moving on; the ingester's failure setting
/// is never consulted.
#[test]
fn a_fact_its_destination_cannot_record_is_retried_then_lettered_and_passed() {
    let db = Arc::new(Mutex::new(Db {
        held: Some(2),
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = with_account_down(&db);
    let retry = crate::OnRetryable {
        max_retries: 2,
        ..crate::OnRetryable::default()
    };

    let served = served_under(&store, &registry, &db, (OnHandlerFailure::Halt, retry));

    assert_eq!(served.ended, Ok(Ingested::Stopped));
    let lettered: Vec<(&str, i32, u32)> = (served.letters.iter())
        .map(|l| {
            (
                l.source_component.as_str(),
                l.source_component_kind,
                l.retry_count,
            )
        })
        .collect();
    let aggregate = crate::v1::ComponentKind::Aggregate as i32;
    assert_eq!(
        lettered,
        [("account", aggregate, 2), ("account", aggregate, 2)]
    );
    assert!(recorded(&store).is_empty());
    assert_eq!(db.lock().unwrap().held, Some(4));
}

/// WHY: an ingester's sends are the whole set of facts it may record
/// (decision 14.126's rule, an ingester's by decision 14.173): one its
/// sends do not list is its bug, ANGZARR_REASON_UNDECLARED_OUTPUT,
/// dead-lettered and never recorded.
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

    let served = served_under(
        &store,
        &registry,
        &db,
        (OnHandlerFailure::Skip, no_retries()),
    );

    let [letter] = served.letters.as_slice() else {
        panic!("one letter, not {:?}", served.letters);
    };
    let Some(crate::v1::angzarr_dead_letter::Why::Reason(reason)) = &letter.why else {
        panic!("a reason, not {letter:?}");
    };
    assert_eq!(reason.code, "ANGZARR_REASON_UNDECLARED_OUTPUT");
    assert!(recorded(&store).is_empty());
    assert_eq!(db.lock().unwrap().held, Some(4));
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
    let registry = with_payments(&db);

    let served = served_under(
        &store,
        &registry,
        &db,
        (OnHandlerFailure::Halt, no_retries()),
    );

    assert_eq!(served.ended, Ok(Ingested::Stopped));
    assert!(served.letters.is_empty());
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

/// WHY: an advance refused as moved (decision 14.172's sequencing fault,
/// an ingester's by decision 14.173) says the ingester is not where the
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
    let registry = with_payments(&db);

    let (ended, _) = served(&store, &registry, &db);

    assert_eq!(ended, Ok(Ingested::Stopped));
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
/// the store's identity (decision 14.172's contract): an ingester holding
/// positions of another store's facts clears them before it answers.
#[test]
fn every_ask_carries_the_stores_identity() {
    let db = Arc::new(Mutex::new(Db {
        held: Some(3),
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = with_payments(&db);
    let kernel = Kernel::new(&registry).on_retryable(no_retries());
    let (handle, stop) = angzarr_bus::stop();
    db.lock().unwrap().stop = Some(handle);
    let identity = angzarr_proto::uuid::Uuid::from_bytes([9; 16]);

    let ingest = Ingest::new(&store, &kernel).identified(Some(identity));
    let ended = ingest.serve(INGESTER, stop, |_: &Ingesting<'_>| {}).ready();

    assert_eq!(ended, Ok(Ingested::Stopped));
    let stamp = Some(crate::v1::Uuid::from_bytes([9; 16]));
    assert_eq!(db.lock().unwrap().stamped, [stamp.clone(), stamp]);
}

/// The letters `store` keeps, store-wide, each its letter as kept.
async fn kept_letters<S: crate::DeadLetterStore>(store: &S) -> Vec<crate::v1::AngzarrDeadLetter> {
    let kept = store.kept_letters(None, usize::MAX).await.unwrap();
    kept.into_iter().map(|kept| kept.letter.letter).collect()
}

/// WHY: the ingester's bug is dead-lettered (decision 14.173), and a
/// letter only the log holds cannot be listed, deleted or replayed by the
/// DLQ admin, nor hold a park across a restart. A fact with no root names
/// no stream and its serve no trigger, so it is kept at the no-origin
/// place, by its fact id: the store keeps the letter the log raised.
#[test]
fn the_letter_of_a_fact_with_no_root_is_kept_in_the_store() {
    let (served, store, _) = rootless_pi_3(OnHandlerFailure::Park);

    lettered_pi_3(&served);
    assert_eq!(kept_letters(&store).ready(), served.letters);
}

/// WHY: escalation 2 of the ingester's build: SQLite keeps a letter about a
/// fact with no root as the memory store does, at the no-origin place; a
/// store that refused it would leave the ingester's bug in the log alone.
#[tokio::test]
async fn sqlite_keeps_the_letter_of_a_fact_with_no_root() {
    let store = angzarr_store_sqlite::SqliteStore::over(
        angzarr_store_sqlite::connect::in_memory(&Default::default())
            .await
            .unwrap(),
    );
    let db = Arc::new(Mutex::new(Db {
        held: Some(2),
        rootless: Some(3),
        ..Db::default()
    }));
    let registry = with_payments(&db);
    let under = (OnHandlerFailure::Park, no_retries());

    let served = serve_on(&store, &registry, &db, under).await;

    lettered_pi_3(&served);
    assert_eq!(kept_letters(&store).await, served.letters);
}

/// `future` polled until it is ready, at most a few times, with no
/// runtime: a serve whose feeds wait on one another (one parked, woken by
/// another's stop) settles in a poll more, since nothing here wakes it.
/// Panics if it does not settle.
fn settled<F: std::future::Future>(future: F) -> F::Output {
    use std::task::{Context, Poll, Waker};
    let mut future = std::pin::pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..4 {
        if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
            return out;
        }
    }
    panic!("not settled: a feed waits on nothing that fires")
}

/// The calls `db`'s ingester was asked since `from` of them.
fn calls_since(db: &Arc<Mutex<Db>>, from: usize) -> Vec<String> {
    db.lock().unwrap().calls[from..].to_vec()
}

/// The ingester's letters `store` keeps, by id.
fn ingester_letters(store: &MemoryStore) -> Vec<LetterId> {
    let kept = store.kept_letters(None, usize::MAX).ready().unwrap();
    (kept.into_iter())
        .filter(|kept| kept.letter.letter.source_component == INGESTER)
        .map(|kept| kept.id)
        .collect()
}

/// C-1300, PARK made durable. WHY: a park is state written with its
/// letter (decision 14.173, the Captain's ruling: per-feed park marks), so
/// a serve started again over the same store, after a restart, reads none
/// of the parked feed: it reports it parked, and the record that failed is
/// not read again, even where the ingester would now answer it well.
#[test]
fn a_parked_feed_stays_parked_across_a_restart() {
    let (first, store, db) = rootless_pi_3(OnHandlerFailure::Park);
    lettered_pi_3(&first);
    db.lock().unwrap().rootless = None;
    let asked = db.lock().unwrap().calls.len();

    let again = served_under(
        &store,
        &with_payments(&db),
        &db,
        (OnHandlerFailure::Park, no_retries()),
    );

    assert_eq!(again.ended, Ok(Ingested::Stopped));
    assert!(again.letters.is_empty(), "{:?}", again.letters);
    let parked = format!("{:?}", Ingesting::Parked { feed: FEED });
    assert!(again.reports.contains(&parked), "{:?}", again.reports);
    let since = calls_since(&db, asked);
    assert!(
        !since.iter().any(|call| call.starts_with("read")),
        "{since:?}"
    );
    assert!(recorded(&store).is_empty());
    assert_eq!(db.lock().unwrap().held, Some(2));
}

/// WHY: a halt is re-derived from the park marks at a restart (decision
/// 14.165's rule, an ingester's by decision 14.173): under HALT, a serve
/// started over a store holding the ingester's parked feed halts at once,
/// asking the ingester nothing.
#[test]
fn a_halted_ingester_halts_again_at_a_restart() {
    let (first, store, db) = rootless_pi_3(OnHandlerFailure::Halt);
    assert_eq!(first.ended, Ok(Ingested::Halted));
    let asked = db.lock().unwrap().calls.len();

    let again = served_under(
        &store,
        &with_payments(&db),
        &db,
        (OnHandlerFailure::Halt, no_retries()),
    );

    assert_eq!(again.ended, Ok(Ingested::Halted));
    assert!(
        calls_since(&db, asked).is_empty(),
        "{:?}",
        db.lock().unwrap().calls
    );
}

/// WHY: deleting the letter is the operator's "move past it"
/// (dlq-admin.md, an ingester's by decision 14.173): the DLQ admin moves
/// the ingester past the record the letter is about, then removes the
/// letter, and the feed's mark with it. The next serve reads the feed
/// from past that record: it is never read, recorded or lettered again,
/// and the records after it are recorded.
#[test]
fn deleting_the_letter_moves_the_ingester_past_its_record_and_releases_the_feed() {
    let (_, store, db) = rootless_pi_3(OnHandlerFailure::Park);
    let registry = with_payments(&db);
    let [letter] = ingester_letters(&store)[..] else {
        panic!("one letter kept: {:?}", ingester_letters(&store));
    };
    let kernel = Kernel::new(&registry).on_retryable(no_retries());
    let sampled = crate::Sampled::at(kernel.time());

    let deleted = kernel.delete_dead_letter(&store, letter, &sampled).ready();

    assert_eq!(
        deleted.map(|released| released.answer),
        Ok(crate::Deleted::Removed)
    );
    assert_eq!(db.lock().unwrap().held, Some(3), "past pi_3");
    assert_eq!(store.feed_park_marks(INGESTER).ready(), Ok(vec![]));
    let asked = db.lock().unwrap().calls.len();
    let again = served_under(
        &store,
        &registry,
        &db,
        (OnHandlerFailure::Park, no_retries()),
    );
    assert_eq!(again.ended, Ok(Ingested::Stopped));
    assert!(again.letters.is_empty(), "{:?}", again.letters);
    assert_eq!(recorded(&store), ["pi_4"]);
    let read = ["positions", "read 3", "advance 4 from 3", "read 4"];
    assert_eq!(calls_since(&db, asked), read);
}

/// WHY: a serve holding a parked feed is not to be restarted for the feed
/// to move on: deleting its letter wakes it (the runtime's memory), and it
/// reads the feed again from where the ingester then is, past the record.
#[test]
fn a_serve_holding_a_parked_feed_reads_it_again_once_its_letter_is_deleted() {
    use std::task::{Context, Poll, Waker};
    let db = Arc::new(Mutex::new(Db {
        held: Some(2),
        rootless: Some(3),
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = with_payments(&db);
    let (handle, stop) = angzarr_bus::stop();
    db.lock().unwrap().stop = Some(handle);
    let failures = failures(OnHandlerFailure::Park);
    let kernel = Kernel::new(&registry)
        .on_retryable(no_retries())
        .handler_failures(&failures);
    let ingest = Ingest::new(&store, &kernel);
    let mut serve = std::pin::pin!(ingest.serve(INGESTER, stop, |_: &Ingesting<'_>| {}));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(serve.as_mut().poll(&mut cx).is_pending(), "parked");
    let [letter] = ingester_letters(&store)[..] else {
        panic!("one letter kept: {:?}", ingester_letters(&store));
    };

    let sampled = crate::Sampled::at(kernel.time());
    let deleted = kernel.delete_dead_letter(&store, letter, &sampled).ready();
    assert!(deleted.is_ok(), "{deleted:?}");

    assert_eq!(
        serve.as_mut().poll(&mut cx),
        Poll::Ready(Ok(Ingested::Stopped))
    );
    assert_eq!(recorded(&store), ["pi_4"]);
    assert_eq!(db.lock().unwrap().held, Some(4));
}

/// WHY: the Captain's ruling for relays, an ingester's feeds alike: a park
/// holds only its own target. One feed parked by the ingester's bug, the
/// ingester's other feed is read and recorded to its end.
#[test]
fn a_parked_feed_holds_only_itself() {
    let db = Arc::new(Mutex::new(Db {
        held: Some(2),
        rootless: Some(3),
        second: Some(None),
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let registry = with_payments(&db);
    let under = ((OnHandlerFailure::Park, no_retries()), false);

    let served = settled(serve_until(&store, &registry, &db, under));

    assert_eq!(served.ended, Ok(Ingested::Stopped));
    lettered_pi_3(&served);
    let second: Vec<String> = RECORDS.iter().map(|id| format!("{SECOND}/{id}")).collect();
    assert_eq!(recorded(&store), second);
    let db = db.lock().unwrap();
    assert_eq!((db.held, db.second), (Some(2), Some(Some(4))));
}

/// WHY: a replay that lands lets the letter go as a delete does (decision
/// 14.168, an ingester's by decision 14.173): the fact is recorded by the
/// replay, the ingester moved past its record, and the feed released, so
/// the record is never read again (it would be the ingester's bug again,
/// lettered and parked anew).
#[test]
fn a_replay_that_lands_moves_the_ingester_past_its_record_and_releases_the_feed() {
    let db = Arc::new(Mutex::new(Db {
        held: Some(3),
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let mut registry = registry();
    let ingester = Payments { db: db.clone() };
    let sends_nothing = ingester_descriptor(INGESTER, &[]);
    (registry.described_ingester(sends_nothing, ingester)).unwrap();
    let under = (OnHandlerFailure::Park, no_retries());
    let parked = served_under(&store, &registry, &db, under);
    assert_eq!(
        parked.letters.len(),
        1,
        "pi_4 undeclared: {:?}",
        parked.letters
    );
    let [letter] = ingester_letters(&store)[..] else {
        panic!("one letter kept: {:?}", ingester_letters(&store));
    };
    let kernel = Kernel::new(&registry).on_retryable(no_retries());
    let sampled = crate::Sampled::at(kernel.time());

    let replayed = kernel.replay_dead_letter(&store, letter, &sampled).ready();

    let outcome = replayed.map(|released| released.answer.replay.outcome);
    assert_eq!(outcome, Ok(angzarr_ports::ReplayOutcome::Applied));
    assert_eq!(recorded(&store), ["pi_4"]);
    assert_eq!(db.lock().unwrap().held, Some(4), "past pi_4");
    assert_eq!(store.feed_park_marks(INGESTER).ready(), Ok(vec![]));
    let again = served_under(&store, &registry, &db, under);
    assert!(again.letters.is_empty(), "{:?}", again.letters);
    assert_eq!(recorded(&store), ["pi_4"]);
}

/// WHY: under PARK an ingester halts when its parked feeds pass its park
/// bound at the commit of the park that passes it (decision 14.173, the
/// rule of decision 14.165). It counted its parked feeds in memory, each
/// feed's release taken off only once that feed's own wait heard of it: a
/// feed released in the store, its wait not yet woken, still counted, so
/// the next park halted the ingester one feed early. The store answers
/// the count with the write that parks (the Captain's ruling,
/// 2026-12-18). Forced here: the first feed's letter is released in the
/// store just before the second feed's park is written, and nothing tells
/// the runtime's memory, so the first feed's wait never hears of it.
#[test]
fn a_released_feed_its_wait_has_not_heard_of_does_not_halt_the_ingester() {
    use angzarr_ports::faulty::{At, FaultyStore};
    use std::task::{Context, Waker};
    let db = Arc::new(Mutex::new(Db {
        held: Some(2),
        rootless: Some(3),
        second: Some(Some(2)),
        second_rootless: Some(3),
        ..Db::default()
    }));
    let store = MemoryStore::new();
    let faulty = FaultyStore::new(store.clone());
    released_before_the_next_park(&faulty);
    let registry = with_payments(&db);
    let (_handle, stop) = angzarr_bus::stop();
    let setting = FailureSetting {
        mode: OnHandlerFailure::Park,
        park_bound: std::num::NonZeroU32::MIN,
    };
    let failures = HandlerFailures::new().component(INGESTER, setting);
    let kernel = Kernel::new(&registry)
        .on_retryable(no_retries())
        .handler_failures(&failures);
    let reports = Mutex::new(Vec::new());
    let report = |seen: &Ingesting<'_>| reports.lock().unwrap().push(format!("{seen:?}"));
    let ingest = Ingest::new(&faulty, &kernel);
    let mut serve = std::pin::pin!(ingest.serve(INGESTER, stop, report));
    let mut cx = Context::from_waker(Waker::noop());

    let polled = serve.as_mut().poll(&mut cx);

    assert!(faulty.ran(At::Write), "the first feed's letter released");
    let marks = store.feed_park_marks(INGESTER).ready().unwrap();
    assert_eq!(
        marks.len(),
        1,
        "one feed parked at the second park: {marks:?}"
    );
    assert!(polled.is_pending(), "not halted: {polled:?}");
    let reports = reports.lock().unwrap();
    let halted = format!("{:?}", Ingesting::Halted);
    assert!(!reports.contains(&halted), "{reports:?}");
}

/// Every feed park mark of [`INGESTER`]'s `faulty` keeps released, its
/// letters removed, just before the write after the first that parks a
/// feed: another process releasing a feed the runtime's memory is not
/// told of.
fn released_before_the_next_park(faulty: &angzarr_ports::faulty::FaultyStore<MemoryStore>) {
    let again = faulty.clone();
    faulty.before(
        angzarr_ports::faulty::At::Write,
        move |inner: &MemoryStore| {
            let marks = inner.feed_park_marks(INGESTER).ready().unwrap();
            if marks.is_empty() {
                return released_before_the_next_park(&again);
            }
            let kept = inner.kept_letters(None, usize::MAX).ready().unwrap();
            let keys: Vec<_> = (kept.iter())
                .filter(|kept| marks.iter().any(|mark| mark.letters.contains(&kept.id)))
                .map(|kept| kept.letter.key().unwrap())
                .collect();
            assert_eq!(inner.remove_dead_letters(&keys).ready(), Ok(1));
        },
    );
}
