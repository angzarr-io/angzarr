//! An ingester whose program is the application's own: what it hands in passes the door,
//! and is sent on by the application's handlers. How facts are taken in and sent is
//! angzarr-embedded's.

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::buffer::Buffer as _;
use angzarr_embedded::angzarr_ports::faulty::FaultyStore;
use angzarr_embedded::angzarr_ports::memory::MemoryStore;
use angzarr_embedded::angzarr_proto::{BoxFuture, CodedError, Deadline};
use angzarr_embedded::angzarr_router::cpb::{self, CommandHandlerService};
use angzarr_embedded::v1::{component_descriptor::Kind, fact_page, ReferenceBook};
use angzarr_embedded::v1::{ComponentDescriptor, FactOrigin, FactPage};
use angzarr_embedded::v1::{DeliveryOutcome, FactDescriptor, IngesterDescriptor};
use angzarr_embedded::{Misconfigured, Registry, Timestamp};
use angzarr_proto_transport_distributed::v1::{
    FeedCursor, IngestRequest, IngestService, PositionRequest,
};

use super::super::app::tests::fixtures::{any, cover, decided, descriptor, MET, VERSION};
use crate::app::App;
use crate::clock::ManualClock;

const INGESTER: &str = "ingester-payments";
const SETTLED: &str = "/test.payment.v1.Settled";
/// How long a test waits for what it has set off, before it fails.
const SAFETY_NET: Duration = Duration::from_secs(20);

/// Records each fact as one event.
struct Payments;

impl CommandHandlerService for Payments {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        unreachable!("it is sent facts alone")
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        let decided = decided(MET, VERSION);
        let Some(cpb::handle_response::Answer::Accepted(accepted)) = decided.answer else {
            unreachable!("it accepts")
        };
        Box::pin(std::future::ready(Ok(cpb::RecordResponse {
            accepted: Some(accepted),
            program_version: decided.program_version,
            ..Default::default()
        })))
    }
}

fn registry() -> Registry {
    let mut payment = descriptor("payment");
    if let Some(Kind::Aggregate(aggregate)) = &mut payment.kind {
        aggregate.facts = vec![FactDescriptor {
            type_name: SETTLED.trim_start_matches('/').to_string(),
            emits: vec![MET.trim_start_matches('/').to_string()],
        }];
    }
    let mut registry = Registry::new();
    let added = registry.command_handler("payment", Payments, payment);
    added.expect("registered");
    let ingester = ComponentDescriptor {
        name: INGESTER.to_string(),
        program_version: VERSION.to_string(),
        kind: Some(Kind::Ingester(IngesterDescriptor {
            sends: vec![SETTLED.trim_start_matches('/').to_string()],
        })),
    };
    let added = registry.described_ingester(ingester);
    added.expect("registered");
    registry
}

/// The payment `n` of the feed, settled, and the feed's place from `held` on.
fn settled(n: u8, held: Option<&str>) -> IngestRequest {
    let place = |at: &str| FeedCursor {
        cursor: at.as_bytes().to_vec().into(),
    };
    let external = FactOrigin {
        external_id: format!("pi_{n}"),
        ..Default::default()
    };
    IngestRequest {
        feed: "payments-0".to_string(),
        facts: vec![ReferenceBook {
            cover: Some(cover("payment", n)),
            page: Some(FactPage {
                payload: Some(any(SETTLED)),
                provenance: Some(fact_page::Provenance::External(external)),
                ..Default::default()
            }),
        }],
        held: held.map(place),
        through: Some(place(&format!("p{n}"))),
    }
}

/// Why (ruling 784): the program hands in to the application that it is part of, whose
/// handlers send the fact on with nobody asking; and what it hands in once the application
/// stops is not saved, for nobody would send it. Its source has it still.
#[tokio::test(flavor = "multi_thread")]
async fn an_ingester_of_the_application_hands_in_through_its_door() {
    let store = Arc::new(MemoryStore::new());
    let app = App::builder(Arc::clone(&store), registry(), ManualClock::new());
    let app = app.spawn_on(crate::counted::current()).start().await;
    let app = Arc::new(app.expect("the app starts"));
    let calls = app.ingester(INGESTER).expect("an ingester");
    let taken = calls.ingest(&settled(1, None), Deadline::NONE).await;
    let taken: Vec<_> = taken.expect("taken in").outcomes().collect();
    assert_eq!(taken, [DeliveryOutcome::Applied]);
    let sent = async {
        while (app.events(&cover("payment", 1)).await.expect("read")).is_empty() {
            tokio::task::yield_now().await;
        }
    };
    let sent = tokio::time::timeout(SAFETY_NET, sent).await;
    sent.expect("it is sent on");
    assert_eq!(stands(&calls).await.expect("told"), "p1");

    app.shutdown(Duration::ZERO).await;
    let late = calls.ingest(&settled(2, Some("p1")), Deadline::NONE).await;
    let late = late.expect_err("not taken in");
    assert_eq!(late.key, "ANGZARR_REASON_COMPONENT_STOPPED");
    assert_eq!(late.args["component"], INGESTER);
    let asked = stands(&calls).await.expect_err("it has stopped");
    assert_eq!(asked.key, "ANGZARR_REASON_COMPONENT_STOPPED");
}

async fn stands(calls: &impl IngestService) -> Result<String, CodedError> {
    let feed = "payments-0".to_string();
    let asked = PositionRequest { feed };
    let answer = calls.position(&asked, Deadline::NONE).await;
    let at = answer?.position.unwrap_or_default().cursor;
    Ok(String::from_utf8(at.to_vec()).expect("text"))
}

/// `call` answered though its store never does, once `clock` has reached the call's `limit`
/// and `begun` has ended.
async fn given_up<T: std::fmt::Debug>(
    call: impl std::future::Future<Output = Result<T, CodedError>>,
    (clock, limit): (&ManualClock, Duration),
    begun: impl std::future::Future<Output = ()>,
) -> String {
    let ends = clock.elapsed() + limit;
    let time_passes = async {
        begun.await;
        while !clock.wakes().contains(&ends) {
            tokio::task::yield_now().await;
        }
        clock.advance_ending(limit);
    };
    let both = async { tokio::join!(call, time_passes) };
    let answered = tokio::time::timeout(SAFETY_NET, both).await;
    let (answer, ()) = answered.expect("it is given up");
    answer.expect_err("nobody answered").key
}

/// Why: whoever stops waiting must hear of it in one program too, for nothing stands between
/// that would give the call up: a webhook would hang with its store. The fact may be saved
/// all the same, and sent again with the same id it is known.
#[tokio::test]
async fn a_call_is_given_up_at_its_limit_and_may_be_made_again_with_the_same_id() {
    const LIMIT: Duration = Duration::from_secs(5);
    let store = Arc::new(FaultyStore::new(MemoryStore::new()));
    let clock = ManualClock::new();
    let app = App::builder(Arc::clone(&store), registry(), Arc::clone(&clock));
    let app = app.spawn_on(crate::counted::current()).start().await;
    let app = Arc::new(app.expect("the app starts"));
    let calls = app.ingester(INGESTER).expect("an ingester");
    let hangs = || {
        let (open, hangs) = tokio::sync::oneshot::channel::<()>();
        store.answer_late(async move {
            let _ = hangs.await;
        });
        open
    };
    let limit = Deadline::within(LIMIT);
    let passed = CodedError::deadline_passed(Timestamp::UNIX_EPOCH).key;

    let _asked = hangs();
    let asked = PositionRequest {
        feed: "payments-0".to_string(),
    };
    let asked = calls.position(&asked, limit);
    let asked = given_up(asked, (&clock, LIMIT), std::future::ready(())).await;
    assert_eq!(asked, passed);

    let open = hangs();
    let of_no_feed = IngestRequest {
        feed: String::new(),
        through: None,
        ..settled(1, None)
    };
    let saved = async {
        while store.inner().buffer_backlog(&[INGESTER]).await.unwrap()[0].entries == 0 {
            tokio::task::yield_now().await;
        }
    };
    let handed_in = calls.ingest(&of_no_feed, limit);
    let handed_in = given_up(handed_in, (&clock, LIMIT), saved).await;
    assert_eq!(handed_in, passed);
    drop(open);
    let again = calls.ingest(&of_no_feed, Deadline::NONE).await;
    let again: Vec<_> = again.expect("answered").outcomes().collect();
    assert_eq!(again, [DeliveryOutcome::Duplicate]);
}

/// Why: a name that no ingester has is a mistake of the host's, told as it wires the
/// program up and not at the first record.
#[tokio::test]
async fn a_name_that_no_ingester_has_is_refused_at_once() {
    let store = Arc::new(MemoryStore::new());
    let app = App::builder(store, registry(), ManualClock::new());
    let app = app.spawn_on(crate::counted::current()).start().await;
    let app = Arc::new(app.expect("the app starts"));
    for name in ["payment", "nobody"] {
        let component = name.to_string();
        let unknown = Misconfigured::UnknownComponent { component };
        assert_eq!(app.ingester(name).err(), Some(unknown));
    }
}

/// Why (ruling 785): how long an ingester keeps the ids is the host's to say, and it is the
/// host's time that passes.
#[tokio::test(flavor = "multi_thread")]
async fn a_host_says_how_long_a_record_is_known() {
    let day = Duration::from_secs(86_400);
    for (for_ever, last) in [
        (false, DeliveryOutcome::Applied),
        (true, DeliveryOutcome::Duplicate),
    ] {
        let clock = ManualClock::new();
        let app = App::builder(Arc::new(MemoryStore::new()), registry(), Arc::clone(&clock));
        let app = app.ingested_ids_within(day);
        let app = match for_ever {
            true => app.ingested_ids_for_ever(),
            false => app,
        };
        let app = app.spawn_on(crate::counted::current()).start().await;
        let app = Arc::new(app.expect("the app starts"));
        let calls = app.ingester(INGESTER).expect("an ingester");
        let mut told = Vec::new();
        // The second call is what has the first one's id forgotten, where it is.
        for (n, held) in [(1, None), (2, Some("p1")), (1, Some("p2"))] {
            let taken = calls.ingest(&settled(n, held), Deadline::NONE).await;
            told.extend(taken.expect("taken in").outcomes());
            clock.advance(day * 2);
        }
        assert_eq!(
            told,
            [DeliveryOutcome::Applied, DeliveryOutcome::Applied, last]
        );
    }
}
