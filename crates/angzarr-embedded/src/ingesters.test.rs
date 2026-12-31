//! What an ingester's program hands in: taken in, sent on to its aggregates, and gone from
//! the buffer (angzarr-project's `ingester_delivery.feature`). The aggregates here answer
//! what a test's script says. The clock is tokio's, stopped: it moves only when every task
//! waits.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_ports::buffer::Buffer as _;
use angzarr_ports::faulty::{At, Fault};
use angzarr_ports::RuntimeStore as _;
use angzarr_ports::{BoxFuture, EventStore as _, Mark, Pending, SignedDuration, StreamRef, Write};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::dead_letter_failure::Why;
use angzarr_proto::v1::DeliveryOutcome::{self, Applied, Duplicate};
use angzarr_proto::Any;
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use angzarr_proto_transport_distributed::v1::replayed_dead_letter::Outcome;
use angzarr_proto_transport_distributed::v1::{
    DiscardDeadLetterRequest, FeedCursor, IngestRequest, IngestResponse, IngestService,
    PositionRequest,
};

use super::direct_tests::{message, Does, World, HOUR, SHARED};
use super::first_time_tests::{letters, recorded, Files, Kept};
use crate::angzarr_router::Deadline;
use crate::event_handler::tests::Clock;
use crate::testing::{block_on_ready, FaultyStore, Logged};
use crate::toys::{cover, fact};
use crate::v1::{component_descriptor, AngzarrReason, ComponentDescriptor, IngesterDescriptor};
use crate::v1::{EventPage, ReferenceBook, Uuid};
use crate::{CodedError, Kernel, Registry, Settings, StoreError, Timestamp};

const INGESTER: &str = "ingester-payments";
const FEED: &str = "payments-0";
/// The fact that an aggregate named so takes.
const NOTE: &str = "test.stock.v1.Note";

/// A registry with the ingester alone, which declares the notes of both aggregates.
fn with_ingester() -> Registry {
    let mut registry = Registry::new();
    let descriptor = ComponentDescriptor {
        name: INGESTER.to_string(),
        program_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Ingester(IngesterDescriptor {
            sends: vec![
                NOTE.to_string(),
                "test.order.v1.Note".to_string(),
                SHARED.to_string(),
            ],
        })),
    };
    let added = registry.described_ingester(descriptor);
    added.expect("registered");
    registry
}

/// A world whose ingester is the only sender, each fact tried again up to twice.
fn world() -> World {
    World::over(with_ingester(), 2, [])
}

fn calls(world: &World) -> impl IngestService {
    let calls = world.kernel.ingester(&world.store, INGESTER);
    calls.expect("an ingester")
}

/// The note `value` of the record `id`, for the stock `n`.
fn paid(n: u128, value: u64, id: &str) -> ReferenceBook {
    fact(cover("stock", n), message("stock", "Note", value), id)
}

fn place(at: &str) -> Option<FeedCursor> {
    (!at.is_empty()).then(|| FeedCursor {
        cursor: at.as_bytes().to_vec().into(),
    })
}

/// The fact of `value` that any aggregate takes.
fn ring(value: u64) -> Any {
    Any {
        type_url: format!("/{SHARED}"),
        value: value.to_be_bytes().to_vec().into(),
    }
}

/// `facts` of `feed`, which stood at `from` and stands at `to` after them.
async fn of_feed(
    calls: &impl IngestService,
    (feed, from, to): (&str, &str, &str),
    facts: impl IntoIterator<Item = ReferenceBook>,
) -> Result<Vec<DeliveryOutcome>, CodedError> {
    let request = IngestRequest {
        feed: feed.to_string(),
        facts: facts.into_iter().collect(),
        held: place(from),
        through: place(to),
    };
    calls.ingest(&request, Deadline::NONE).await.map(outcomes)
}

/// `facts` of a source that keeps its own place.
async fn of_none(
    calls: &impl IngestService,
    facts: impl IntoIterator<Item = ReferenceBook>,
) -> Result<Vec<DeliveryOutcome>, CodedError> {
    of_feed(calls, ("", "", ""), facts).await
}

fn outcomes(answer: IngestResponse) -> Vec<DeliveryOutcome> {
    answer.outcomes().collect()
}

async fn stands(calls: &impl IngestService, feed: &str) -> String {
    let feed = feed.to_string();
    let asked = PositionRequest { feed };
    let answer = calls.position(&asked, Deadline::NONE).await.expect("told");
    let at = answer.position.unwrap_or_default().cursor;
    String::from_utf8(at.to_vec()).expect("text")
}

/// The dead letter `id` thrown out, as anybody would ask it.
fn one(id: i64) -> DiscardDeadLetterRequest {
    DiscardDeadLetterRequest {
        id,
        ..Default::default()
    }
}

/// [`one`], by a caller who knows that its fact is lost.
fn for_good(id: i64) -> DiscardDeadLetterRequest {
    DiscardDeadLetterRequest {
        lose_only_copy: true,
        ..one(id)
    }
}

/// How many facts wait in the buffer, whichever line they are of.
async fn waiting(world: &World) -> u64 {
    let backlog = world.store.inner().buffer_backlog(&[INGESTER]).await;
    backlog.expect("told")[0].entries
}

/// The dead letter's reason and whether the ingester went on past it, of the one there is.
#[track_caller]
fn the_letter(world: &World) -> (String, bool, u32) {
    let letter = crate::toys::one_letter(world.store.inner());
    let why = crate::toys::last_code(&letter).to_string();
    (why, letter.behind, letter.failures)
}

fn fails_for_good() -> Does {
    Does::Fails(Code::Internal, "test-broken")
}

fn over(reason: AngzarrReason) -> Does {
    Does::Fails(Code::FailedPrecondition, reason.as_str_name())
}

/// The values that reached any stock, in the order that they did.
fn reached(world: &World) -> Vec<u64> {
    let all = world.desk.all_reached().into_iter();
    all.map(|one| one.value).collect()
}

// ------------------------------------------------------------ taking in, and sending on

/// Why (C-2515, C-2516): the source forgets what was confirmed, so each fact has to reach
/// its aggregate, once and in the feed's order, whichever stream it is for; and then the
/// buffer keeps nothing of it but the feed's place.
#[tokio::test(start_paused = true)]
async fn the_facts_of_a_feed_are_recorded_in_its_order_and_leave_the_buffer() {
    let world = world();
    let calls = calls(&world);
    let live = world.started().await;
    let facts = [(7, 1), (8, 2), (9, 3), (7, 4)];
    let facts = facts.map(|(n, value)| paid(n, value, &format!("pi_{value}")));
    let taken = of_feed(&calls, (FEED, "", "p4"), facts).await;
    assert_eq!(taken.expect("taken in"), [Applied; 4]);
    live.quiet().await;
    assert_eq!(reached(&world), [1, 2, 3, 4]);
    assert_eq!(world.recorded("stock", 7), [1, 4]);
    assert_eq!(waiting(&world).await, 0);
    assert_eq!(stands(&calls, FEED).await, "p4");
    assert_eq!(world.letters(), []);
}

/// Why (C-2512): a feed that brings much of no interest would be read again from its last
/// fact at each start.
#[tokio::test(start_paused = true)]
async fn records_of_no_interest_move_the_feed_on() {
    let world = world();
    let calls = calls(&world);
    assert_eq!(stands(&calls, FEED).await, "", "nobody has read it");
    let taken = of_feed(&calls, (FEED, "", "p6"), []).await;
    assert_eq!(taken.expect("moved on"), []);
    assert_eq!(stands(&calls, FEED).await, "p6");
    assert_eq!(waiting(&world).await, 0);
}

/// Why (ingesters.md section 4): whoever reads the event has to see where it came from, and
/// a fact goes to the aggregate that takes its type, whatever its sender named. Its id is
/// the record's, so that its aggregate knows it again.
#[tokio::test(start_paused = true)]
async fn a_fact_is_stamped_with_what_its_coordinator_knows() {
    let world = world();
    let calls = calls(&world);
    let mut fact = paid(7, 1, "pi_1");
    fact.cover.as_mut().expect("a cover").aggregate.clear();
    of_none(&calls, [fact]).await.expect("taken in");
    let line = world.store.open_lines(INGESTER, None, 9).await;
    let (line, _) = line.expect("told").remove(0);
    let line = crate::StreamRef::try_from(&line).expect("a line");
    let kept = world
        .store
        .buffered_facts(line, 0, None)
        .await
        .expect("read");
    let kept = angzarr_ports::buffer::fact_of(&kept.pages[0]).expect("a fact");
    assert_eq!(kept.feed, "");
    let book = kept.fact.expect("a book");
    assert_eq!(book.cover, Some(cover("stock", 7)));
    let page = book.page.expect("a page");
    let id = angzarr_proto::ids::external_fact_id("pi_1");
    assert_eq!(page.fact_id.as_ref(), Some(&id));
    assert_eq!(
        page.correlation_id.as_ref(),
        Some(&id),
        "its own, for want of one"
    );
    let Some(crate::v1::fact_page::Provenance::External(origin)) = page.provenance else {
        panic!("from outside");
    };
    assert_eq!(
        (&*origin.external_id, &*origin.description),
        ("pi_1", INGESTER)
    );
    let live = world.started().await;
    live.quiet().await;
    let reached = world.desk.reached(&cover("stock", 7));
    assert_eq!(reached.len(), 1, "waited for the start");
    assert_eq!(reached[0].id, id);
}

/// Why (C-2510): an aggregate that is away stops no source; what waits for it is sent once
/// it is back, once, with nothing more handed in and with no dead letter.
#[tokio::test(start_paused = true)]
async fn records_are_taken_in_while_their_aggregate_is_away() {
    for feed in [FEED, ""] {
        let world = world();
        let calls = calls(&world);
        let live = world.started().await;
        let stock = cover("stock", 7);
        world
            .desk
            .answers(&stock, std::iter::repeat_n(Does::Away, 100_000));
        for (value, from, to) in [(1, "", "p1"), (2, "p1", "p2")] {
            let fact = paid(7, value, &format!("pi_{value}"));
            let taken = of_feed(&calls, (feed, from, to), [fact]).await;
            assert_eq!(taken.expect("confirmed"), [Applied], "{feed}");
        }
        tokio::time::sleep(10 * HOUR).await;
        assert_eq!((waiting(&world).await, world.letters()), (2, vec![]));
        assert_eq!(world.recorded("stock", 7), [0_u64; 0]);

        world.desk.answers(&stock, []);
        live.quiet().await;
        assert_eq!(world.recorded("stock", 7), [1, 2], "{feed}");
        assert_eq!((waiting(&world).await, world.letters()), (0, vec![]));
    }
}

// ----------------------------------------------------------------------- a record twice

/// Why (C-2590, ruling 785): an aggregate knows a record only in the stream that has it. A
/// payment that its source assigns to another account would be recorded twice.
#[tokio::test(start_paused = true)]
async fn a_record_told_again_is_confirmed_and_not_sent_whichever_stream_it_names() {
    for feed in [FEED, ""] {
        for to in [7, 8] {
            let world = world();
            let calls = calls(&world);
            let live = world.started().await;
            let first = of_feed(&calls, (feed, "", "p4"), [paid(7, 4, "pi_4")]).await;
            assert_eq!(first.expect("taken in"), [Applied]);
            live.quiet().await;
            let again = [paid(to, 4, "pi_4"), paid(9, 5, "pi_5")];
            let again = of_feed(&calls, (feed, "p4", "p5"), again).await;
            assert_eq!(again.expect("confirmed"), [Duplicate, Applied]);
            live.quiet().await;
            assert_eq!(reached(&world), [4, 5], "{feed}, {to}");
        }
    }
}

/// Why: the outcomes are in the order of the request's facts, and the facts of no feed are
/// kept by their streams.
#[tokio::test(start_paused = true)]
async fn each_fact_is_answered_in_its_place() {
    let world = world();
    let calls = calls(&world);
    of_none(&calls, [paid(7, 1, "pi_1")])
        .await
        .expect("taken in");
    let facts = [
        paid(8, 2, "pi_2"),
        paid(7, 1, "pi_1"),
        paid(8, 3, "pi_3"),
        paid(8, 2, "pi_2"),
        paid(7, 4, "pi_4"),
    ];
    let answered = of_none(&calls, facts).await.expect("taken in");
    assert_eq!(answered, [Applied, Duplicate, Applied, Duplicate, Applied]);
}

/// Why (C-2594): an aggregate knows a repeat by its id alone. Were the second of two types
/// taken in, its program would be told that it is saved, and its stream would drop it: half of
/// a transfer lost in silence. So the program hears it, for one stream as for two; under an id
/// of its own the second is recorded.
#[tokio::test(start_paused = true)]
async fn an_id_names_one_fact_whatever_its_type() {
    let fee = |n, id| fact(cover("stock", n), ring(8), id);
    for n in [7, 8] {
        for feed in [FEED, ""] {
            let world = world();
            let calls = calls(&world);
            let live = world.started().await;
            let taken = of_feed(&calls, (feed, "", "p1"), [paid(7, 9, "tr_7")]).await;
            assert_eq!(taken.expect("taken in"), [Applied]);
            let taken = of_feed(&calls, (feed, "p1", "p2"), [fee(n, "tr_7")]).await;
            assert_eq!(taken.expect("confirmed"), [Duplicate], "{n} {feed}");
            let taken = of_feed(&calls, (feed, "p2", "p3"), [fee(n, "tr_7:fee")]).await;
            assert_eq!(taken.expect("taken in"), [Applied]);
            live.quiet().await;
            assert_eq!(reached(&world), [9, 8]);
            assert_eq!(world.letters(), []);
        }
    }
}

/// Why (C-2594): two files that both number their lines from 1 are the likeliest way to give two
/// facts one id. The second one's program must hear that its line was not taken in, and with
/// the feed's name before the number both are recorded.
#[tokio::test(start_paused = true)]
async fn an_id_names_one_fact_over_all_feeds() {
    let world = world();
    let calls = calls(&world);
    let live = world.started().await;
    for (feed, id, answer) in [
        ("nl", "1", Applied),
        ("de", "1", Duplicate),
        ("be", "be:1", Applied),
    ] {
        let taken = of_feed(&calls, (feed, "", "p1"), [paid(7, 9, id)]).await;
        assert_eq!(taken.expect("confirmed"), [answer], "{feed}");
    }
    live.quiet().await;
    assert_eq!(world.recorded("stock", 7), [9, 9]);
}

/// The days that have passed.
struct Dated(Arc<Mutex<i64>>);

impl crate::Time for Dated {
    fn sleep(&self, span: Duration) -> BoxFuture<'_, ()> {
        Clock.sleep(span)
    }
    fn draw(&self) -> f64 {
        Clock.draw()
    }
    fn now(&self) -> Timestamp {
        let days = *self.0.lock().unwrap();
        Clock.now() + SignedDuration::from_hours(24 * days)
    }
    fn steady(&self) -> Duration {
        Clock.steady()
    }
}

/// Whether the ingester still knows a record after `after` days, another having come in
/// before it, where its host `set` for how long.
async fn is_known(after: i64, set: fn(Settings) -> Settings) -> bool {
    let days = Arc::new(Mutex::new(0));
    let time = Arc::new(Dated(Arc::clone(&days)));
    let world = World::set(with_ingester(), 0, [], |settings| {
        set(settings.time_with(time))
    });
    let calls = calls(&world);
    of_none(&calls, [paid(7, 4, "pi_4")])
        .await
        .expect("taken in");
    *days.lock().unwrap() = after;
    of_none(&calls, [paid(8, 5, "pi_5")])
        .await
        .expect("taken in");
    let again = of_none(&calls, [paid(7, 4, "pi_4")]).await.expect("told");
    // Its aggregate has it once all the same.
    let live = world.started().await;
    live.quiet().await;
    assert_eq!(world.recorded("stock", 7), [4]);
    again == [Duplicate]
}

/// Why (C-2592): each id is a row, so they are not kept for ever unless the host says so;
/// and what the owner was told, 30 days, has to hold where nobody says anything.
#[tokio::test(start_paused = true)]
async fn a_record_is_known_for_thirty_days_or_as_long_as_the_host_says() {
    assert!(is_known(29, |settings| settings).await);
    assert!(!is_known(31, |settings| settings).await);
    let week = |settings: Settings| settings.ingested_ids_within(Duration::from_secs(604_800));
    assert!(is_known(6, week).await);
    assert!(!is_known(8, week).await);
    assert!(is_known(100_000, Settings::ingested_ids_for_ever).await);
}

/// Why (C-2513): during a release two copies read one feed. The second learns that it was
/// late, and asks where the feed stands now.
#[tokio::test(start_paused = true)]
async fn of_two_copies_at_one_place_the_second_is_refused() {
    let world = world();
    let (one, other) = (calls(&world), calls(&world));
    let taken = of_feed(&one, (FEED, "", "p3"), [paid(7, 3, "pi_3")]).await;
    taken.expect("taken in");
    let late = of_feed(&other, (FEED, "", "p3"), [paid(7, 3, "pi_3")]).await;
    let late = late.expect_err("refused");
    assert_eq!(late.key, AngzarrReason::PositionMoved.as_str_name());
    assert_eq!(late.code, Code::FailedPrecondition);
    let args = ["component", "stream", "expected", "actual"].map(|name| &*late.args[name]);
    assert_eq!(args, [INGESTER, FEED, "", "p3"]);
    assert_eq!(waiting(&world).await, 1);
    assert_eq!(stands(&other, FEED).await, "p3");
}

// ------------------------------------------------------------------- a crash, at each step

/// Where a process ends while one fact is taken in, sent and removed.
#[derive(Clone, Copy, Debug)]
enum Ends {
    BeforeItIsSaved,
    BeforeItIsConfirmed,
    BeforeItIsSent,
    AtItsAggregate,
    BeforeItIsRemoved,
    BeforeItsRemovalIsKnown,
}

/// Why (C-1298, 744): whatever a crash leaves, the fact is recorded once and nothing of it
/// stays. Each step is ended between it and the next by a process that goes on with nothing.
#[tokio::test(start_paused = true)]
async fn a_crash_between_any_two_steps_leaves_the_fact_to_be_recorded_once() {
    use Ends::*;
    let all = [
        BeforeItIsSaved,
        BeforeItIsConfirmed,
        BeforeItIsSent,
        AtItsAggregate,
        BeforeItIsRemoved,
        BeforeItsRemovalIsKnown,
    ];
    for feed in [FEED, ""] {
        for ends in all {
            crashes(feed, ends).await;
        }
    }
}

async fn crashes(feed: &str, ends: Ends) {
    let world = world();
    let calls = calls(&world);
    let stock = cover("stock", 7);
    let fact = || [paid(7, 4, "pi_4")];
    let hand_in = |from| of_feed(&calls, (feed, from, "p4"), fact());
    let confirmed = match ends {
        Ends::BeforeItIsSaved => {
            world.store.fail([Fault::Unavailable]);
            hand_in("").await.is_ok()
        }
        Ends::BeforeItIsConfirmed => {
            world.store.fail([Fault::LandsThenFails]);
            hand_in("").await.is_ok()
        }
        Ends::BeforeItIsSent => hand_in("").await.is_ok(),
        Ends::AtItsAggregate => {
            world.desk.answers(&stock, [Does::Hangs]);
            let live = world.started().await;
            hand_in("").await.expect("confirmed");
            live.stuck().await;
            live.crash().await;
            true
        }
        // The aggregate's write, and then the removal.
        Ends::BeforeItIsRemoved | Ends::BeforeItsRemovalIsKnown => {
            hand_in("").await.expect("confirmed");
            let fault = match ends {
                Ends::BeforeItIsRemoved => Fault::Unavailable,
                _ => Fault::LandsThenFails,
            };
            let (told, ended) = tokio::sync::oneshot::channel::<()>();
            world.store.before_nth(At::Write, 3, move |_| {
                let _ = told.send(());
            });
            world.store.fail([Fault::Sound, fault, Fault::Unavailable]);
            let live = world.started().await;
            tokio::time::timeout(HOUR, ended)
                .await
                .expect("so far")
                .ok();
            live.crash().await;
            true
        }
    };
    world.store.fail([]);
    let live = world.started().await;
    if !confirmed {
        // Its source has it still: it asks where the feed stands, or sends it once more.
        let at = match feed {
            "" => String::new(),
            feed => stands(&calls, feed).await,
        };
        if at != "p4" {
            hand_in(&at).await.expect("confirmed");
        }
    }
    live.quiet().await;
    assert_eq!(world.recorded("stock", 7), [4], "{feed} {ends:?}");
    assert_eq!(waiting(&world).await, 0, "{feed} {ends:?}");
    assert_eq!(world.letters(), [], "{feed} {ends:?}");
}

/// Why (C-2511): what the store did not take was not taken in. The source keeps the record,
/// so the call has to say so.
#[tokio::test(start_paused = true)]
async fn what_the_store_does_not_take_is_not_confirmed() {
    for feed in [FEED, ""] {
        let world = world();
        let calls = calls(&world);
        let live = world.started().await;
        let full = angzarr_ports::Cause::new("test-disk-full", []);
        let full = crate::StoreError::unwritable(full);
        world.store.refuse_writes(Some(full));
        let refused = of_feed(&calls, (feed, "", "p3"), [paid(7, 3, "pi_3")]).await;
        let refused = refused.expect_err("not confirmed");
        assert_eq!(refused.key, AngzarrReason::StoreUnavailable.as_str_name());
        assert_eq!(refused.code, Code::Unavailable);
        assert_eq!(waiting(&world).await, 0);

        world.store.refuse_writes(None);
        let taken = of_feed(&calls, (feed, "", "p3"), [paid(7, 3, "pi_3")]).await;
        assert_eq!(taken.expect("confirmed"), [Applied]);
        live.quiet().await;
        assert_eq!(world.recorded("stock", 7), [3]);
    }
}

// ----------------------------------------------------------- two copies that send

/// Another copy of the program, over the store of `first`.
fn another(first: &World) -> World {
    let mut other = world();
    other.store = Arc::clone(&first.store);
    other
}

/// Why: a release leaves an aggregate out while facts wait for it. Nobody can record them then,
/// nor end the streams that they are for, and all that an operator would see is an ingester
/// that stands still. The start says it, with everything that waits counted, and nothing of
/// what waits for an aggregate elsewhere, nor what the ingester went on past.
#[tokio::test(start_paused = true)]
async fn a_start_tells_of_the_facts_that_no_aggregate_takes_any_more() {
    let logged = Logged::new();
    let _logs = tracing::dispatcher::set_default(&logged.dispatch());
    let mut world = world();
    let calls = calls(&world);
    let live = world.started().await;
    for n in [7, 11] {
        world.desk.answers(&cover("stock", n), [fails_for_good()]);
    }
    let ended = over(AngzarrReason::StreamEnded);
    world.desk.answers(&cover("stock", 9), [ended]);
    let facts = [paid(9, 9, "pi_9"), paid(11, 11, "pi_11")];
    of_none(&calls, facts).await.expect("confirmed");
    let elsewhere = fact(cover("order", 1), message("order", "Note", 3), "pi_3");
    let facts = [paid(7, 1, "pi_1"), paid(8, 2, "pi_2"), elsewhere];
    let taken = of_feed(&calls, (FEED, "", "p3"), facts).await;
    taken.expect("confirmed");
    live.quiet().await;
    live.handlers.shutdown(Duration::ZERO).await;
    // More lines than are read at once, and more facts on one than are.
    let many = (0..150).map(|n| paid(1_000 + n, 1, &format!("many_{n}")));
    of_none(&calls, many).await.expect("confirmed");
    let long = (0..250).map(|n| paid(7, 1, &format!("long_{n}")));
    of_feed(&calls, ("payments-1", "", "p1"), long)
        .await
        .expect("confirmed");
    let nobody = || {
        logged
            .of(crate::log::BUS)
            .into_iter()
            .filter(|line| line.field("waiting").is_some())
    };
    assert_eq!(nobody().count(), 0, "each has its aggregate");

    let mut registry = with_ingester();
    let order = crate::Remote::new(crate::toys::Elsewhere);
    registry.remote("order", order).expect("registered");
    let kernel = Kernel::new(Settings::new(registry));
    world.kernel = kernel;
    let live = world.started().await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let told: Vec<_> = nobody().collect();
    let [told] = &told[..] else {
        panic!("one line: {told:?}");
    };
    assert_eq!(told.level, tracing::Level::WARN);
    let fields = ["subscription", "aggregate", "waiting"].map(|name| told.field(name));
    assert_eq!(fields, [Some(INGESTER), Some("stock"), Some("403")]);
    live.handlers.shutdown(Duration::ZERO).await;
}

/// The ingester's dead letter of `event`, at which it stands on `line`, kept.
async fn leaves_a_letter(store: &impl crate::Store, line: StreamRef<'_>, event: &EventPage) {
    let why = angzarr_ports::LetterFailure {
        at: Timestamp::UNIX_EPOCH,
        why: angzarr_ports::Why::Reasons(crate::v1::DiagnosticList {
            items: vec![CodedError::panicked().diagnostic()],
        }),
    };
    let write = Write {
        pending: Pending::Buffer,
        failure: Some(angzarr_ports::FailedEvent {
            stream: line,
            position: event.plain_sequence(),
            behind: false,
            handler_kind: crate::v1::ComponentKind::Ingester,
            event,
            tries: std::num::NonZeroU32::MIN,
            first: &why,
            latest: &why,
            counts: None,
            passes: false,
        }),
        ..Write::by(INGESTER)
    };
    store.write(write).await.expect("a dead letter");
}

/// Why: one damaged row must not silence what is said of all the others. The look tells of the
/// row itself.
#[tokio::test]
async fn a_line_that_cannot_be_read_is_not_counted_and_the_others_are() {
    use angzarr_store_sqlite::sqlx::{self, Connection as _};
    const DAMAGED: [&str; 2] = [
        "UPDATE buffered_facts SET page = x'ffffff' WHERE root = (SELECT min(root) FROM buffered_facts)",
        "UPDATE dead_letters SET event = x'ffffff'",
    ];
    let logged = Logged::new();
    let _logs = tracing::dispatcher::set_default(&logged.dispatch());
    let path = test_dir::TestFile::new(
        concat!(env!("CARGO_PKG_NAME"), "-taken-by-none"),
        "state.db",
    );
    let options = Default::default();
    let open = angzarr_store_sqlite::connect::to_write(&path, &options);
    let store = angzarr_store_sqlite::SqliteStore::over(open.await.expect("open"));
    let store = Arc::new(store);
    let mut registry = with_ingester();
    let stock = crate::Remote::new(crate::toys::Elsewhere);
    registry.remote("stock", stock).expect("registered");
    let had = Kernel::new(Settings::new(registry));
    let calls = had.ingester(&store, INGESTER).expect("an ingester");
    let kernel = Kernel::new(Settings::new(with_ingester()));
    let facts = (1..=4).map(|n| paid(n, 1, &format!("pi_{n}")));
    of_none(&calls, facts).await.expect("confirmed");
    // One of them waits in its dead letter alone.
    let open = angzarr_ports::buffer::Buffer::open_lines(&*store, INGESTER, None, 9).await;
    let (line, _) = open.expect("read").pop().expect("four lines");
    let line = StreamRef::try_from(&line).expect("a line");
    let fact = store.buffered_facts(line, 0, None).await.expect("read");
    leaves_a_letter(&store, line, &fact.pages[0]).await;

    let mut waiting = Vec::new();
    for damage in [None, Some(DAMAGED[0]), Some(DAMAGED[1])] {
        if let Some(damage) = damage {
            let at = format!("sqlite://{}", path.display());
            let mut on = sqlx::SqliteConnection::connect(&at).await.expect("open");
            let hit = sqlx::query(damage).execute(&mut on).await.expect("damaged");
            assert_eq!(hit.rows_affected(), 1);
        }
        crate::taken_by_none::tell(kernel.clone(), Arc::clone(&store)).await;
        let said = logged.of(crate::log::BUS).pop().expect("a line");
        waiting.push(said.field("waiting").map(str::to_string));
    }
    assert_eq!(waiting, ["4", "3", "2"].map(|n| Some(n.to_string())));
}

/// Why (C-2514): one copy confirmed the record and is gone for good. Its source has
/// forgotten it, and a feed that brings nothing more tells nobody of it.
#[tokio::test(start_paused = true)]
async fn what_a_copy_that_is_gone_had_taken_in_is_sent_by_another() {
    for feed in [FEED, ""] {
        let world = world();
        // It runs, and hears nothing of what the other takes in.
        let live = world.started().await;
        live.quiet().await;
        let gone = calls(&another(&world));
        let taken = of_feed(&gone, (feed, "", "p4"), [paid(7, 4, "pi_4")]).await;
        taken.expect("confirmed");
        drop(gone);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(world.recorded("stock", 7), [4], "{feed}");
        assert_eq!(waiting(&world).await, 0);
    }
}

/// Why (C-2513): what another copy sent is gone from the buffer, whose rows are its events
/// here. A copy that looks for it has met no damage: nobody is to be told of any.
#[tokio::test(start_paused = true)]
async fn a_fact_that_another_copy_sent_meanwhile_is_no_damage() {
    let world = world();
    let live = world.started().await;
    let other = calls(&another(&world));
    let line = angzarr_ports::buffer::feed_line(INGESTER, FEED).expect("a line");
    // Between this copy's look at where it stands and its read of the fact, another is done
    // with it.
    let sent = line.clone();
    world.store.before(At::Read, move |store| {
        let line = crate::StreamRef::try_from(&sent).expect("a line");
        let marks = [angzarr_ports::Mark {
            stream: line,
            expected: 0,
            next: 1,
        }];
        let write = angzarr_ports::Write {
            pending: angzarr_ports::Pending::Buffer,
            ..angzarr_ports::Write::marks(INGESTER, &marks)
        };
        let done = angzarr_ports::EventStore::write(store, write);
        crate::testing::block_on_ready(done).expect("sent");
    });
    let taken = of_feed(&other, (FEED, "", "p1"), [paid(7, 1, "pi_1")]).await;
    taken.expect("confirmed");
    live.handlers.told(&line, 1);
    live.quiet().await;
    assert!(world.store.ran(At::Read));
    assert_eq!(reached(&world), [0_u64; 0], "it was the other's");
    assert_eq!(world.reports.failed(), []);
    let taken = of_feed(&other, (FEED, "p1", "p2"), [paid(7, 2, "pi_2")]).await;
    taken.expect("confirmed");
    live.handlers.told(&line, 2);
    live.quiet().await;
    assert_eq!(reached(&world), [2]);
}

// ------------------------------------------------------- a fact that is not recorded

/// Why (C-1300, 747): the order of a feed is kept, so what follows a bad fact waits; no
/// other feed does, and taking in goes on. Its aggregate mended, an operator puts it back,
/// or the feed's next record does.
#[tokio::test(start_paused = true)]
async fn a_bad_fact_holds_its_feed_and_no_other_until_its_aggregate_takes_it() {
    for replayed in [true, false] {
        let world = world();
        let calls = calls(&world);
        let live = world.started().await;
        let stock = cover("stock", 7);
        world.desk.answers(&stock, [fails_for_good(); 9]);
        let bad = [paid(7, 3, "pi_3"), paid(8, 4, "pi_4")];
        let taken = of_feed(&calls, (FEED, "", "p4"), bad).await;
        assert_eq!(taken.expect("confirmed"), [Applied; 2]);
        let other = of_feed(&calls, ("payments-1", "", "q1"), [paid(9, 5, "pi_5")]).await;
        other.expect("confirmed");
        live.quiet().await;
        assert_eq!(the_letter(&world), ("test-broken".to_string(), false, 1));
        assert_eq!(world.alerts(), 1);
        assert_eq!(world.recorded("stock", 8), [0_u64; 0], "it waits");
        assert_eq!(world.recorded("stock", 9), [5], "another feed does not");
        // Left alone it stays so: nobody tries it again by the clock.
        let tried = world.desk.reached(&stock).len();
        tokio::time::sleep(HOUR).await;
        assert_eq!(world.desk.reached(&stock).len(), tried);

        world.desk.answers(&stock, []);
        let mut last = vec![4];
        if replayed {
            let id = crate::toys::one_letter(world.store.inner()).id;
            let which = Which::Id(i64::try_from(id.0).expect("an id"));
            let mut back = (world.kernel.put_back(&*world.store, Some(which)).await).expect("put");
            back.next().await.expect("one").expect("tried");
        } else {
            let next = of_feed(&calls, (FEED, "p4", "p6"), [paid(8, 6, "pi_6")]).await;
            next.expect("confirmed");
            last.push(6);
        }
        live.quiet().await;
        assert_eq!(world.recorded("stock", 7), [3]);
        assert_eq!(world.recorded("stock", 8), last);
        assert_eq!((world.letters(), waiting(&world).await), (vec![], 0));
    }
}

/// Why (C-2517): a source that keeps its own place has no order but that of each stream, so
/// one account's bad payment stops no other account's.
#[tokio::test(start_paused = true)]
async fn without_a_feed_a_bad_fact_holds_its_own_stream_alone() {
    let world = world();
    let calls = calls(&world);
    let live = world.started().await;
    world.desk.answers(&cover("stock", 7), [fails_for_good()]);
    of_none(&calls, [paid(7, 1, "pi_1")])
        .await
        .expect("taken in");
    live.quiet().await;
    // It is tried again before the next one of its stream.
    world.desk.answers(&cover("stock", 7), [fails_for_good()]);
    let facts = [paid(7, 2, "pi_2"), paid(8, 3, "pi_3")];
    of_none(&calls, facts).await.expect("taken in");
    live.quiet().await;
    assert_eq!(world.recorded("stock", 8), [3]);
    assert_eq!(world.recorded("stock", 7), [0_u64; 0]);
    assert_eq!(the_letter(&world), ("test-broken".to_string(), false, 2));
}

/// The stream of `aggregate`'s record `n`, as a person is told of it.
fn shown(aggregate: &str, n: u128) -> String {
    crate::error::cover_text(&cover(aggregate, n))
}

/// The id of the fact of the source's record `id`, as a person is told of it.
fn known_by(id: &str) -> String {
    crate::ids::external_fact_id(id).to_string()
}

/// What the log warns of facts that were lost: each one's ingester, feed, type, stream and id.
#[track_caller]
fn lost(logged: &Logged) -> Vec<[String; 5]> {
    use crate::log;
    let lines = logged.of(log::FACT).into_iter();
    let lines = lines.filter(|line| line.field(log::OUTCOME) == Some("lost"));
    let lines = lines.map(|line| {
        assert_eq!(line.field(log::ACT), Some(log::THROW_OUT));
        assert_eq!(line.level, tracing::Level::WARN);
        let told = [
            log::COMPONENT,
            log::FEED,
            log::FACT_TYPE,
            log::STREAM,
            log::FACT_ID,
        ];
        told.map(|name| line.field(name).unwrap_or_default().to_string())
    });
    lines.collect()
}

/// Why (C-2520): the source was told that the record is done, so nobody has the fact but the
/// dead letter, and what waits behind it would never be sent.
#[tokio::test(start_paused = true)]
async fn the_only_copy_of_a_fact_cannot_be_thrown_out() {
    let world = world();
    let calls = calls(&world);
    let live = world.started().await;
    world.desk.answers(&cover("stock", 7), [fails_for_good()]);
    let taken = of_feed(&calls, (FEED, "", "p3"), [paid(7, 3, "pi_3")]).await;
    taken.expect("confirmed");
    live.quiet().await;
    let before = crate::toys::one_letter(world.store.inner());
    let id = i64::try_from(before.id.0).expect("an id");
    let refused = world
        .kernel
        .discard_dead_letter(&*world.store, &one(id))
        .await;
    let refused = refused.expect_err("refused");
    let only = AngzarrReason::DeadLetterOnlyCopy.as_str_name();
    assert_eq!(
        (&*refused.key, refused.code),
        (only, Code::FailedPrecondition)
    );
    let args = ["id", "component", "fact_type", "stream", "fact_id"];
    let args = args.map(|name| &*refused.args[name]);
    let (stream, fact) = (shown("stock", 7), known_by("pi_3"));
    assert_eq!(args, [&*id.to_string(), INGESTER, NOTE, &stream, &fact]);
    assert_eq!(crate::toys::one_letter(world.store.inner()), before);
}

/// Why (C-2595, 753): where the source keeps its own place no feed waits, so an operator may
/// give up a fact that nothing will ever record, say one that anybody posted to a webhook. It
/// must not hold up for ever what came after it for its stream, nor its own id: it goes with
/// what it was the only copy of, whether or not the ingester runs.
#[tokio::test(start_paused = true)]
async fn without_a_feed_a_fact_can_be_given_up_and_those_behind_it_go_on() {
    for runs in [true, false] {
        let world = world();
        let calls = calls(&world);
        let live = world.started().await;
        world.desk.answers(&cover("stock", 7), [fails_for_good()]);
        let facts = [paid(7, 3, "pi_3"), paid(7, 4, "pi_4")];
        of_none(&calls, facts).await.expect("confirmed");
        live.quiet().await;
        assert_eq!(world.recorded("stock", 7), [0_u64; 0]);
        let id = crate::toys::one_letter(world.store.inner()).id.0;
        let id = i64::try_from(id).expect("an id");
        if !runs {
            live.handlers.shutdown(Duration::ZERO).await;
        }
        let thrown_out = world
            .kernel
            .discard_dead_letter(&*world.store, &one(id))
            .await;
        thrown_out.expect("thrown out");
        let live = match runs {
            true => live,
            false => world.started().await,
        };
        live.quiet().await;
        assert_eq!(world.recorded("stock", 7), [4], "runs: {runs}");
        assert_eq!((world.letters(), waiting(&world).await), (vec![], 0));
        let again = of_none(&calls, [paid(7, 3, "pi_3")]).await;
        assert_eq!(again.expect("confirmed"), [Applied], "it is new again");
        live.quiet().await;
        assert_eq!(world.recorded("stock", 7), [4, 3]);
    }
}

/// The one dead letter's id, as an operator names it.
#[track_caller]
fn letter_id(world: &World) -> i64 {
    let letter = crate::toys::one_letter(world.store.inner());
    i64::try_from(letter.id.0).expect("an id")
}

/// The one dead letter put back, and what came of it.
async fn put_back(world: &World, id: i64) -> Outcome {
    let store = &*world.store;
    let back = world.kernel.put_back(store, Some(Which::Id(id))).await;
    let told = back.expect("there").next().await.expect("one");
    told.expect("handed out").outcome.expect("an outcome")
}

/// Of one that was put back: it failed again, for its dead letter is there no more.
#[track_caller]
fn assert_gone(told: &Outcome, of: &str) {
    let Outcome::FailedAgain(failure) = told else {
        panic!("{of}: {told:?}");
    };
    let Some(Why::Reasons(reasons)) = &failure.why else {
        panic!("{of}: {told:?}");
    };
    let keys: Vec<_> = reasons.items.iter().map(|one| &*one.code).collect();
    let not_found = AngzarrReason::DeadLetterNotFound.as_str_name();
    assert_eq!(keys, [not_found], "{of}");
}

/// The dead letter `id` thrown out, cut off between the two writes that it takes.
async fn cut_off(world: &World, asked: &DiscardDeadLetterRequest) {
    let away = || {
        Some(StoreError::transient(angzarr_ports::Cause::new(
            "toy-away",
            [],
        )))
    };
    let before = world.desk.all_reached();
    world.store.refuse_writes(away());
    let cut = world.kernel.discard_dead_letter(&*world.store, asked).await;
    cut.expect_err("nor does the first");
    world.store.refuse_writes(None);
    assert!(!the_letter(world).1, "the ingester stands at it");

    let store = Arc::clone(&world.store);
    world
        .store
        .before(At::Discard, move |_| store.refuse_writes(away()));
    let cut = world.kernel.discard_dead_letter(&*world.store, asked).await;
    cut.expect_err("the second write does not land");
    assert_eq!(world.desk.all_reached(), before, "it is not sent for that");
    world.store.refuse_writes(None);
    assert!(the_letter(world).1, "the ingester went on past it");
}

/// Why (C-2595): the throw-out takes two writes. Cut off between them, the dead letter is there
/// still, and an operator may as well put it back. Then its fact is recorded, and the source
/// that tells it again must hear that it is there: were its id forgotten, a corrected one
/// under it would be dropped in silence, or recorded beside the first in another stream.
#[tokio::test(start_paused = true)]
async fn a_throw_out_that_was_cut_off_and_put_back_leaves_the_fact_known() {
    let world = world();
    let calls = calls(&world);
    let live = world.started().await;
    world.desk.answers(&cover("stock", 7), [fails_for_good()]);
    let taken = of_none(&calls, [paid(7, 3, "pi_3")]).await;
    taken.expect("confirmed");
    live.quiet().await;
    let id = letter_id(&world);
    cut_off(&world, &one(id)).await;

    let handled = put_back(&world, id).await;
    assert_eq!(handled, Outcome::Handled(Default::default()));
    assert_eq!(world.recorded("stock", 7), [3]);
    assert_eq!(world.letters(), []);
    let again = of_none(&calls, [paid(8, 5, "pi_3")]).await;
    assert_eq!(again.expect("confirmed"), [Duplicate]);
    live.quiet().await;
}

/// What an operator does with a dead letter whose throw-out was cut off.
#[derive(Clone, Copy, Debug)]
enum Then {
    ThrowsOut,
    PutsBack,
}

/// Why (C-2595): cut off between its two writes, a throw-out has the ingester past the bad
/// fact and nobody told of it. The operator repeats it, or puts the dead letter back, and is
/// told that it is done: the next fact of the stream must go then, not whenever something else
/// moves the stream, for no alert says that it waits. Asked of what is quiet at once, so that
/// the look for what waits, every ten seconds, has no part in it.
async fn what_waits_behind_a_cut_off_throw_out_goes_on<S: Kept>(then: Then, store: S) {
    let world = world();
    let store = Arc::new(FaultyStore::new(store));
    let calls = world.kernel.ingester(&store, INGESTER);
    let calls = calls.expect("an ingester");
    let live = world.started_over(&store).await;
    // Its look at what a stop left is over: a late one would give the bad fact again.
    live.quiet().await;
    world.desk.answers(&cover("stock", 7), [fails_for_good()]);
    let facts = [paid(7, 3, "pi_3"), paid(7, 4, "pi_4")];
    of_none(&calls, facts).await.expect("confirmed");
    live.quiet().await;
    let letter = letters(&store).await.pop().expect("a dead letter");
    let id = i64::try_from(letter.id.0).expect("an id");
    let away = StoreError::transient(angzarr_ports::Cause::new("toy-away", []));
    let cuts = Arc::clone(&store);
    store.before(At::Discard, move |_| cuts.refuse_writes(Some(away)));
    let cut = world.kernel.discard_dead_letter(&*store, &one(id)).await;
    cut.expect_err("the second write does not land");
    store.refuse_writes(None);
    live.quiet().await;
    assert!(letters(&store).await[0].behind, "past it");
    assert_eq!(recorded(&store, 7).await, 0, "and the next one waits");

    let expected = match then {
        Then::ThrowsOut => {
            let again = world.kernel.discard_dead_letter(&*store, &one(id)).await;
            again.expect("thrown out");
            1
        }
        Then::PutsBack => {
            let back = world.kernel.put_back(&*store, Some(Which::Id(id))).await;
            let told = back.expect("there").next().await.expect("one");
            let outcome = told.expect("handed out").outcome;
            assert_eq!(outcome, Some(Outcome::Handled(Default::default())));
            2
        }
    };
    live.quiet().await;
    assert_eq!(recorded(&store, 7).await, expected, "{then:?}");
    assert_eq!(letters(&store).await, []);
}

/// Why: see [`what_waits_behind_a_cut_off_throw_out_goes_on`].
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_waits_behind_a_cut_off_throw_out_goes_on_over_sqlite() {
    let files = Files::new();
    for then in [Then::ThrowsOut, Then::PutsBack] {
        what_waits_behind_a_cut_off_throw_out_goes_on(then, files.another().await).await;
    }
}

/// Why: as over SQLite; this is the store of an ingester in a pod.
#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_waits_behind_a_cut_off_throw_out_goes_on_over_postgres() {
    for then in [Then::ThrowsOut, Then::PutsBack] {
        let store = crate::server_tests::store().await;
        what_waits_behind_a_cut_off_throw_out_goes_on(then, store).await;
    }
}

/// Why (C-2599, 821): of a payment that no release will ever let in, the whole statement
/// behind it would wait for ever. An operator who says that he knows what he loses is let go
/// on, whether or not the ingester runs: the feed's place stays, so that the source is not
/// asked for it again; the log is all that is left of it; and the call repeated, its answer
/// lost, finds nothing more to lose.
#[tokio::test(start_paused = true)]
async fn whoever_says_so_loses_the_only_copy_and_the_feed_goes_on() {
    for runs in [true, false] {
        let world = world();
        let calls = calls(&world);
        let logged = Logged::new();
        let _here = tracing::dispatcher::set_default(&logged.dispatch());
        let live = world.started().await;
        world.desk.answers(&cover("stock", 7), [fails_for_good()]);
        let facts = [paid(7, 3, "pi_3"), paid(8, 4, "pi_4")];
        let taken = of_feed(&calls, (FEED, "", "p4"), facts).await;
        taken.expect("confirmed");
        live.quiet().await;
        assert_eq!(world.recorded("stock", 8), [0_u64; 0], "it waits");
        let id = letter_id(&world);
        if !runs {
            live.handlers.shutdown(Duration::ZERO).await;
        }
        let request = for_good(id);
        let throw_out = || world.kernel.discard_dead_letter(&*world.store, &request);
        throw_out().await.expect("thrown out");
        let again = throw_out().await.expect_err("it is gone");
        let not_found = AngzarrReason::DeadLetterNotFound.as_str_name();
        assert_eq!(again.key, not_found);

        let live = match runs {
            true => live,
            false => world.started().await,
        };
        live.quiet().await;
        assert_eq!(world.recorded("stock", 7), [0_u64; 0], "runs: {runs}");
        assert_eq!(world.recorded("stock", 8), [4]);
        assert_eq!((world.letters(), waiting(&world).await), (vec![], 0));
        assert_eq!(stands(&calls, FEED).await, "p4");
        let line = [
            INGESTER.to_string(),
            FEED.to_string(),
            NOTE.to_string(),
            shown("stock", 7),
            known_by("pi_3"),
        ];
        assert_eq!(lost(&logged), [line], "runs: {runs}");

        // A source that tells it again all the same is answered as for any that was given up.
        let told = of_feed(&calls, (FEED, "p4", "p5"), [paid(7, 3, "pi_3")]).await;
        assert_eq!(told.expect("confirmed"), [Applied]);
        live.quiet().await;
        assert_eq!(world.recorded("stock", 7), [3]);
    }
}

/// Why (C-2599): the throw-out takes two writes. Cut off between them the fact is not lost
/// yet, and the log must not say so. Put back it is recorded, and stays known; thrown out
/// again, by whoever does not say it a second time, it is lost, and told of once.
#[tokio::test(start_paused = true)]
async fn the_only_copy_whose_throw_out_was_cut_off_is_not_lost_yet() {
    for then in [Then::ThrowsOut, Then::PutsBack] {
        let world = world();
        let calls = calls(&world);
        let logged = Logged::new();
        let _here = tracing::dispatcher::set_default(&logged.dispatch());
        let live = world.started().await;
        world.desk.answers(&cover("stock", 7), [fails_for_good()]);
        let facts = [paid(7, 3, "pi_3"), paid(8, 4, "pi_4")];
        let taken = of_feed(&calls, (FEED, "", "p4"), facts).await;
        taken.expect("confirmed");
        live.quiet().await;
        let id = letter_id(&world);
        cut_off(&world, &for_good(id)).await;
        assert!(lost(&logged).is_empty(), "{then:?}");

        let (recorded, known, told) = match then {
            Then::ThrowsOut => {
                let request = one(id);
                let again = world.kernel.discard_dead_letter(&*world.store, &request);
                again.await.expect("thrown out");
                (vec![], Applied, 1)
            }
            Then::PutsBack => {
                let handled = put_back(&world, id).await;
                assert_eq!(handled, Outcome::Handled(Default::default()));
                (vec![3], Duplicate, 0)
            }
        };
        live.quiet().await;
        assert_eq!(world.recorded("stock", 7), recorded, "{then:?}");
        assert_eq!(world.recorded("stock", 8), [4], "{then:?}");
        assert_eq!(world.letters(), []);
        assert_eq!(lost(&logged).len(), told, "{then:?}");
        let again = of_feed(&calls, (FEED, "p4", "p5"), [paid(9, 3, "pi_3")]).await;
        assert_eq!(again.expect("confirmed"), [known], "{then:?}");
        live.quiet().await;
    }
}

/// Why (C-2599): two copies of the ingester's coordinator run, and the call reaches the one
/// that does not have the feed, while the other tries the fact once more. If that fails it
/// must not leave the dead letter again that the operator was told is gone, nor stand still.
/// And who put the fact back must not be told that it was handled: he would look no further
/// for a payment that nobody recorded.
#[tokio::test(start_paused = true)]
async fn a_try_that_fails_in_another_copy_brings_no_lost_fact_back() {
    let world = world();
    let calls = calls(&world);
    let live = world.started().await;
    world.desk.answers(&cover("stock", 7), [fails_for_good()]);
    let facts = [paid(7, 3, "pi_3"), paid(8, 4, "pi_4")];
    let taken = of_feed(&calls, (FEED, "", "p4"), facts).await;
    taken.expect("confirmed");
    live.quiet().await;
    let id = letter_id(&world);
    let answers = [Does::Meets, fails_for_good()];
    world.desk.answers(&cover("stock", 7), answers);
    // Its kernel runs no ingester, so it sees nothing of the try.
    let other = self::world();
    let thrown_out = async {
        while world.desk.reached(&cover("stock", 7)).len() < 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let request = for_good(id);
        let gone = other.kernel.discard_dead_letter(&*world.store, &request);
        gone.await.expect("thrown out");
        world.desk.meets().await;
    };
    let (told, ()) = tokio::join!(put_back(&world, id), thrown_out);
    assert_gone(&told, "put back");
    // It looks for what waits every ten seconds.
    tokio::time::sleep(Duration::from_secs(60)).await;
    live.quiet().await;
    assert_eq!(world.letters(), []);
    assert_eq!(world.recorded("stock", 7), [0_u64; 0]);
    assert_eq!(world.recorded("stock", 8), [4]);
}

/// What has a fact given again whose dead letter is there.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Again {
    PutBack,
    /// Put back too, a throw-out before having been cut off.
    PutBackOnceCut,
    /// The next fact of its stream comes in.
    Next,
}

/// Why (C-2595): an operator throws a dead letter out while its fact is on its way to the
/// aggregate once more, put back or before its stream's next fact. If it is recorded then,
/// he must not be told that it was given up, nor the source that its id is new. If it fails
/// again it is given up as he asked. So the throw-out waits for its stream's turn. And who
/// put it back hears "handled" only of a fact that is recorded.
#[tokio::test(start_paused = true)]
async fn a_throw_out_waits_for_the_try_that_is_under_way() {
    let ways = [Again::PutBack, Again::PutBackOnceCut, Again::Next];
    let ways = ways.map(|by| [(by, false), (by, true)]);
    // Of no feed, and of one, whose caller says that he knows what he loses.
    let ways = ["", FEED].map(|feed| ways.map(|ways| ways.map(|(by, fails)| (feed, by, fails))));
    for (feed, by, fails) in ways.into_iter().flatten().flatten() {
        let of = format!("{feed:?}, {by:?}, fails: {fails}");
        let place = |at| if feed.is_empty() { "" } else { at };
        let world = world();
        let calls = calls(&world);
        let live = world.started().await;
        world.desk.answers(&cover("stock", 7), [fails_for_good()]);
        let taken = of_feed(&calls, (feed, "", place("p3")), [paid(7, 3, "pi_3")]).await;
        taken.expect("confirmed");
        live.quiet().await;
        let id = letter_id(&world);
        let request = match feed {
            "" => one(id),
            _ => for_good(id),
        };
        if by == Again::PutBackOnceCut {
            cut_off(&world, &request).await;
        }

        let then = if fails { fails_for_good() } else { Does::Takes };
        world.desk.answers(&cover("stock", 7), [Does::Meets, then]);
        let again = async {
            match by {
                Again::PutBack | Again::PutBackOnceCut => Some(put_back(&world, id).await),
                Again::Next => {
                    let next = of_feed(
                        &calls,
                        (feed, place("p3"), place("p4")),
                        [paid(7, 4, "pi_4")],
                    )
                    .await;
                    next.expect("confirmed");
                    None
                }
            }
        };
        let is_under_way = || async {
            while world.desk.reached(&cover("stock", 7)).len() < 2 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let thrown_out = async {
            is_under_way().await;
            world
                .kernel
                .discard_dead_letter(&*world.store, &request)
                .await
        };
        // The clock moves once the throw-out has gone as far as it can.
        let goes_on = async {
            is_under_way().await;
            tokio::time::sleep(Duration::from_secs(1)).await;
            world.desk.meets().await;
        };
        let (told, thrown_out, ()) = tokio::join!(again, thrown_out, goes_on);
        live.quiet().await;
        match told {
            Some(told) if fails => assert_gone(&told, &of),
            Some(told) => assert_eq!(told, Outcome::Handled(Default::default()), "{of}"),
            None => {}
        }

        let mut recorded = match fails {
            true => {
                thrown_out.expect(&of);
                vec![]
            }
            false => {
                let refused = thrown_out.expect_err(&of);
                let not_found = AngzarrReason::DeadLetterNotFound.as_str_name();
                assert_eq!(refused.key, not_found, "{of}");
                vec![3]
            }
        };
        recorded.extend((by == Again::Next).then_some(4));
        assert_eq!(world.recorded("stock", 7), recorded, "{of}");
        assert_eq!(world.letters(), [], "{of}");
        let known = of_none(&calls, [paid(8, 5, "pi_3")]).await;
        let expected = if fails { Applied } else { Duplicate };
        assert_eq!(known.expect("confirmed"), [expected], "{of}");
        live.quiet().await;
    }
}

/// The payment of [`FEED`] for stock 7, which failed for good, and one behind it for stock
/// 8: the dead letter's id.
async fn stuck(world: &World, live: &super::direct_tests::Live) -> i64 {
    world.desk.answers(&cover("stock", 7), [fails_for_good()]);
    let facts = [paid(7, 3, "pi_3"), paid(8, 4, "pi_4")];
    let taken = of_feed(&calls(world), (FEED, "", "p4"), facts).await;
    taken.expect("confirmed");
    live.quiet().await;
    letter_id(world)
}

/// Why (C-2599): one operator puts a payment back and another throws it out before its turn
/// has come. That turn throws it out and tries nothing. Told "handled", the first would
/// look no further for a payment that nobody recorded.
#[tokio::test(start_paused = true)]
async fn one_that_is_thrown_out_before_its_turn_is_not_told_as_handled() {
    let world = world();
    let live = world.started().await;
    let id = stuck(&world, &live).await;
    let request = for_good(id);
    let thrown_out = world.kernel.discard_dead_letter(&*world.store, &request);
    let (told, thrown_out) = tokio::join!(put_back(&world, id), thrown_out);
    thrown_out.expect("thrown out");
    live.quiet().await;
    assert_gone(&told, "put back");
    assert_eq!(world.recorded("stock", 7), [0_u64; 0]);
    assert_eq!(world.recorded("stock", 8), [4]);
}

/// Why (C-2599): the try has failed, and another copy throws the payment out while the
/// answer for who put it back is made up, from the dead letter and then from the ingester's
/// position. Wherever it comes in between, he must not hear "handled".
#[tokio::test(start_paused = true)]
async fn one_that_is_thrown_out_while_its_answer_is_made_up_is_not_told_as_handled() {
    let reads = [At::Letters, At::Position].map(|at| (1..=7).map(move |nth| (at, nth)));
    let mut after_the_try = vec![];
    for (at, nth) in reads.into_iter().flatten() {
        let world = world();
        let live = world.started().await;
        let id = stuck(&world, &live).await;
        world.desk.answers(&cover("stock", 7), [fails_for_good()]);
        let other = self::world();
        let tries = Arc::new(Mutex::new(None));
        let (tried, desk) = (Arc::clone(&tries), Arc::clone(&world.desk));
        world.store.before_nth(at, nth, move |store| {
            let request = for_good(id);
            let gone = block_on_ready(other.kernel.discard_dead_letter(store, &request));
            gone.expect("thrown out");
            *tried.lock().expect("a count") = Some(desk.reached(&cover("stock", 7)).len());
        });
        let store = &*world.store;
        let back = world.kernel.put_back(store, Some(Which::Id(id))).await;
        // Thrown out before it was looked up, there is none to put back.
        let Ok(mut back) = back else { continue };
        let told = back.next().await.expect("one").expect("handed out");
        let tries = *tries.lock().expect("a count");
        live.quiet().await;
        if tries.is_some() {
            assert_gone(&told.outcome.expect("an outcome"), &format!("{at:?} {nth}"));
        }
        after_the_try.extend((tries == Some(2)).then_some(at));
    }
    let each = [At::Letters, At::Position].map(|at| after_the_try.contains(&at));
    assert_eq!(each, [true; 2], "after the try: {after_the_try:?}");
}

/// Why (C-2593): put back, the fact meets a stream that is over, so the feed goes on and its
/// dead letter stays; another operator throws that out at once. The fact was recorded
/// nowhere, and who put it back must not hear "handled".
#[tokio::test(start_paused = true)]
async fn one_that_met_a_stream_that_is_over_and_is_thrown_out_is_not_told_as_handled() {
    let world = world();
    let live = world.started().await;
    let id = stuck(&world, &live).await;
    let ended = over(AngzarrReason::StreamEnded);
    world.desk.answers(&cover("stock", 7), [ended]);
    let went = super::over_tests::thrown_out_once_left_behind(&world.store);
    let told = put_back(&world, id).await;
    live.quiet().await;
    assert!(went.load(std::sync::atomic::Ordering::SeqCst));
    assert_gone(&told, "put back");
    assert_eq!(world.recorded("stock", 7), [0_u64; 0]);
}

/// Why: 128 bad facts suspend the ingester, and an operator throws them out before he resumes
/// it. Nothing is handed out then, and the throw-out must do without.
#[tokio::test(start_paused = true)]
async fn of_a_suspended_ingester_a_fact_can_be_given_up() {
    let world = world();
    let calls = calls(&world);
    let live = world.started().await;
    world.desk.answers(&cover("stock", 7), [fails_for_good()]);
    let facts = [paid(7, 3, "pi_3"), paid(7, 4, "pi_4")];
    of_none(&calls, facts).await.expect("confirmed");
    live.quiet().await;
    let suspended = angzarr_ports::Suspended {
        suspension: angzarr_ports::Suspension::of_handler(INGESTER),
        since: Timestamp::UNIX_EPOCH,
    };
    let put = world.store.inner().suspend(&suspended).await;
    put.expect("suspended");
    let id = letter_id(&world);
    let thrown_out = world
        .kernel
        .discard_dead_letter(&*world.store, &one(id))
        .await;
    thrown_out.expect("thrown out");
    live.quiet().await;
    assert_eq!(world.letters(), []);
    assert_eq!(world.recorded("stock", 7), [0_u64; 0]);
    let again = of_none(&calls, [paid(8, 5, "pi_3")]).await;
    assert_eq!(again.expect("confirmed"), [Applied], "it is new again");
    let lift = world.store.inner().resume_suspension(&suspended.suspension);
    lift.await.expect("resumed");
    drop(live);
    let live = world.started().await;
    live.quiet().await;
    assert_eq!(world.recorded("stock", 7), [4]);
}

/// Why: another copy of the ingester may have the fact recorded while an operator throws its
/// dead letter out. He must not be told that he gave up what was recorded.
#[tokio::test(start_paused = true)]
async fn a_fact_that_another_copy_has_recorded_meanwhile_is_not_thrown_out() {
    let world = world();
    let calls = calls(&world);
    let live = world.started().await;
    world.desk.answers(&cover("stock", 7), [fails_for_good()]);
    let taken = of_none(&calls, [paid(7, 3, "pi_3")]).await;
    taken.expect("confirmed");
    live.quiet().await;
    let letter = crate::toys::one_letter(world.store.inner());
    let id = i64::try_from(letter.id.0).expect("an id");
    world.store.before(At::Write, move |store| {
        let line = StreamRef::try_from(&letter.stream).expect("a line");
        let marks = [Mark {
            stream: line,
            expected: 0,
            next: 1,
        }];
        let sent = Write {
            pending: Pending::Buffer,
            ..Write::marks(INGESTER, &marks)
        };
        block_on_ready(store.write(sent)).expect("sent by the other");
    });
    let gone = world
        .kernel
        .discard_dead_letter(&*world.store, &one(id))
        .await;
    let not_found = AngzarrReason::DeadLetterNotFound.as_str_name();
    assert_eq!(gone.expect_err("too late").key, not_found);
}

/// Why (C-2509, C-2593, 748, 750): no wait brings a stream back that is over, so the feed
/// goes on past its fact, and a person reads what it was. Once that is thrown out, the
/// source may tell the record again, corrected.
#[tokio::test(start_paused = true)]
async fn a_fact_for_a_stream_that_is_over_leaves_a_dead_letter_and_the_feed_goes_on() {
    for reason in [AngzarrReason::StreamEnded, AngzarrReason::StreamDeleted] {
        let world = world();
        let calls = calls(&world);
        let live = world.started().await;
        world.desk.answers(&cover("stock", 7), [over(reason); 9]);
        let facts = [paid(7, 3, "pi_3"), paid(8, 4, "pi_4")];
        let taken = of_feed(&calls, (FEED, "", "p4"), facts).await;
        taken.expect("confirmed");
        live.quiet().await;
        assert_eq!(world.recorded("stock", 8), [4], "at once");
        assert_eq!(
            the_letter(&world),
            (reason.as_str_name().to_string(), true, 1)
        );
        assert_eq!(waiting(&world).await, 0, "it is in its dead letter alone");
        let listed = crate::list_dead_letters(&*world.store, &Default::default()).await;
        let listed = listed.expect("listed").dead_letters.remove(0);
        let rejected = listed.rejected_fact.expect("the fact");
        assert_eq!(rejected.feed, FEED);
        let book = rejected.fact.expect("a book");
        assert_eq!(book.cover, Some(cover("stock", 7)));
        assert_eq!(listed.rejected_events, None);

        // As long as it is there the record is known.
        let again = of_feed(&calls, (FEED, "p4", "p5"), [paid(9, 3, "pi_3")]).await;
        assert_eq!(again.expect("confirmed"), [Duplicate]);
        let one = one(listed.id);
        let thrown_out = world.kernel.discard_dead_letter(&*world.store, &one);
        thrown_out.await.expect("thrown out");
        let again = of_feed(&calls, (FEED, "p5", "p6"), [paid(9, 3, "pi_3")]).await;
        assert_eq!(again.expect("confirmed"), [Applied]);
        live.quiet().await;
        assert_eq!(world.recorded("stock", 9), [3]);
        assert_eq!(world.letters(), []);
    }
}

// ----------------------------------------------------------------- what cannot be sent

/// Why (C-2518): what can be known to be wrong is told while the source has the record, and
/// what came beside it is not taken in either: the program sends all of it again.
#[tokio::test(start_paused = true)]
async fn what_cannot_be_sent_is_refused_as_it_is_handed_in() {
    let undeclared = fact(cover("stock", 7), message("stock", "Do", 1), "pi_9");
    let mut rootless = paid(7, 1, "pi_9");
    rootless.cover.as_mut().expect("a cover").root = None;
    let nameless = paid(7, 1, "");
    let mut another_id = paid(7, 1, "pi_9");
    let page = another_id.page.as_mut().expect("a page");
    page.fact_id = Some(Uuid::from_bytes([1; 16]));
    let mut from_nobody = paid(7, 1, "pi_9");
    from_nobody.page.as_mut().expect("a page").provenance = None;
    let wrong = [
        (undeclared, Code::Internal),
        (rootless, Code::InvalidArgument),
        (nameless, Code::InvalidArgument),
        (another_id, Code::InvalidArgument),
        (from_nobody, Code::InvalidArgument),
    ];
    for feed in [FEED, ""] {
        for (wrong, status) in wrong.clone() {
            let world = world();
            let calls = calls(&world);
            let said = format!("{wrong:?}");
            let refused = of_feed(&calls, (feed, "", "p1"), [paid(7, 1, "pi_1"), wrong]).await;
            let refused = refused.expect_err("refused");
            assert_eq!(refused.code, status, "{said}");
            if status == Code::Internal {
                let reason = AngzarrReason::UndeclaredOutput.as_str_name();
                assert_eq!(refused.key, reason);
                assert_eq!(refused.args["component"], INGESTER);
            }
            assert_eq!(waiting(&world).await, 0);
            if !feed.is_empty() {
                assert_eq!(stands(&calls, feed).await, "");
            }
        }
    }
}

/// Why (ingesters.md section 4): without the place after it, a feed would bring the same
/// facts again for ever; and a place of no feed is nobody's.
#[tokio::test(start_paused = true)]
async fn a_feed_without_its_place_is_refused() {
    let world = world();
    let calls = calls(&world);
    let refused = of_feed(&calls, (FEED, "", ""), [paid(7, 1, "pi_1")]).await;
    assert_eq!(refused.expect_err("refused").code, Code::InvalidArgument);
    let of_none = PositionRequest::default();
    let asked = calls.position(&of_none, Deadline::NONE);
    assert_eq!(
        asked.await.expect_err("refused").code,
        Code::InvalidArgument
    );
    assert_eq!(waiting(&world).await, 0);
}

/// Why (C-2518, 14.189): a fact that its store never takes is the ingester's bug, which no
/// further try mends, and nobody is to look for a store that is ill.
#[tokio::test(start_paused = true)]
async fn a_fact_larger_than_the_store_takes_is_the_ingesters_bug() {
    let world = world();
    let calls = calls(&world);
    let cause = angzarr_ports::Cause::new("test-too-large", []);
    let large = crate::StoreError::TooLarge { cause };
    world.store.fail([Fault::Error(large)]);
    let refused = of_feed(&calls, (FEED, "", "p1"), [paid(7, 1, "pi_1")]).await;
    let refused = refused.expect_err("refused");
    let reason = AngzarrReason::WriteTooLarge.as_str_name();
    assert_eq!((&*refused.key, refused.code), (reason, Code::Internal));
    assert_eq!(refused.args["component"], INGESTER);
}

/// Why: a name that no ingester has is a mistake of the host's, told before a source reads.
#[test]
fn only_an_ingester_takes_in() {
    let world = world();
    for name in ["nobody", "stock"] {
        let refused = world.kernel.ingester(&world.store, name).err();
        let component = name.to_string();
        let unknown = crate::Misconfigured::UnknownComponent { component };
        assert_eq!(refused, Some(unknown));
    }
}

// ----------------------------------------------------- what is kept, and what is told

/// Why (C-2516, 747): a lasting record of what came in is what the owner will not have: not
/// in the store, once it was sent, and not in the log.
#[tokio::test(start_paused = true)]
async fn nothing_of_a_fact_is_kept_or_logged() {
    use crate::testing::Logged;
    let secret = u64::from_be_bytes(*b"AdaLovel");
    let world = world();
    let calls = calls(&world);
    let logged = Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    let live = world.started().await;
    // It is taken in, fails, is sent again, and is repeated.
    world.desk.answers(&cover("stock", 7), [Does::Away]);
    let taken = of_feed(&calls, (FEED, "", "p1"), [paid(7, secret, "pi_ada")]).await;
    taken.expect("confirmed");
    live.quiet().await;
    let again = of_feed(&calls, (FEED, "p1", "p2"), [paid(7, secret, "pi_ada")]).await;
    again.expect("confirmed");
    live.quiet().await;
    use crate::log;
    let targets = [
        log::BUS,
        log::COMMAND,
        log::FACT,
        log::HANDLER,
        log::STORE,
        log::ACTS,
    ];
    let lines: Vec<_> = targets.iter().flat_map(|to| logged.of(to)).collect();
    assert!(!lines.is_empty());
    let lines = format!("{lines:?}");
    for told in ["AdaLovel", "pi_ada", &secret.to_string()] {
        assert!(!lines.contains(told), "{told}: {lines}");
    }
    let rows = angzarr_ports::Export::export(world.store.inner()).await;
    let rows = rows.expect("exported");
    let ours = |row: &angzarr_ports::ExportRow| {
        use angzarr_ports::ExportRow::{Fact, Feed, SeenFact};
        matches!(row, Fact { .. } | Feed { .. } | SeenFact(_))
    };
    let ours: Vec<_> = rows.into_iter().filter(ours).collect();
    assert_eq!(ours.len(), 2, "its place and its id: {ours:?}");
    let kept = format!("{ours:?}");
    assert!(
        !kept.contains("AdaLovel") && !kept.contains("pi_ada"),
        "{kept}"
    );
}

/// Why (rulings 749 and 774): a line is named as a stream is, and is none. No operator's
/// call takes it for one: it would be read, deleted or caught up on as if it had events.
#[tokio::test(start_paused = true)]
async fn a_line_is_no_stream_to_an_operator() {
    use crate::toys::Scope;
    let world = world();
    let calls = calls(&world);
    let taken = of_feed(&calls, (FEED, "", "p1"), [paid(7, 1, "pi_1")]).await;
    taken.expect("confirmed");
    let line = angzarr_ports::buffer::feed_line(INGESTER, FEED).expect("a line");
    let covers = angzarr_ports::EventStore::covers(&*world.store, INGESTER).await;
    assert_eq!(covers.expect("told"), []);
    let scope = Scope::Stream(line.clone());
    let refused = world.kernel.catch_up(&*world.store, INGESTER, scope).await;
    let refused = refused.err().expect("refused");
    assert_eq!(refused.status(), Code::FailedPrecondition);
    let all = angzarr_proto_transport_distributed::v1::CatchUpBehind::default();
    let all = world
        .kernel
        .catch_up(&*world.store, INGESTER, Scope::Behind(all));
    let all = crate::testing::to_end(all).await.expect("answered");
    assert_eq!(all, [], "a backfill of all finds no line");
    let request = angzarr_proto_transport_distributed::v1::EndStreamRequest {
        stream: Some(line.clone()),
        ..Default::default()
    };
    let ended = world.kernel.end_stream(&*world.store, &request).await;
    assert!(ended.is_err(), "{ended:?}");
    let request = crate::v1::DeleteStreamRequest {
        stream: Some(line),
        request_id: Some(Uuid::from_bytes([1; 16])),
        ..Default::default()
    };
    let deleted = world.kernel.delete_stream(&*world.store, &request).await;
    let deleted = deleted.expect_err("refused");
    assert_eq!(deleted.key, "angzarr-embedded-malformed-unknown-aggregate");
    assert_eq!(waiting(&world).await, 1);
}

/// Why (ruling 774): an ingester may have the name of an aggregate that was given up, whose
/// streams an operator may still delete. The delete takes the stream, and nothing that the
/// ingester took in.
#[cfg(feature = "delete")]
#[tokio::test(start_paused = true)]
async fn a_stream_of_a_given_up_aggregate_of_the_ingesters_name_is_deleted_alone() {
    use angzarr_ports::contract::{append, main_stream, page};
    let world = world();
    let taken = of_feed(&calls(&world), (FEED, "", "p1"), [paid(7, 1, "pi_1")]).await;
    taken.expect("confirmed");
    let old = main_stream(INGESTER, 9);
    let there = append(world.store.inner(), old, 0, &[page(0, 1)]).await;
    there.expect("appended");
    let request = crate::v1::DeleteStreamRequest {
        stream: Some(old.to_cover()),
        request_id: Some(Uuid::from_bytes([1; 16])),
        ..Default::default()
    };
    let deleted = world.kernel.delete_stream(&*world.store, &request).await;
    use angzarr_proto_transport_distributed::v1::delete_stream_response::Outcome;
    let outcome = deleted.expect("deleted").outcome;
    assert!(matches!(outcome, Some(Outcome::Deleted(_))), "{outcome:?}");
    assert_eq!(waiting(&world).await, 1);
}

/// Why (MANAGE-MEASURE-001): a buffer that grows fills the disk, and its age is the one sign
/// that a target is away or too slow.
#[tokio::test(start_paused = true)]
async fn what_waits_to_be_sent_is_measured_under_the_ingesters_name() {
    let recorder = Arc::new(angzarr_ports::metrics::Recorder::new());
    let metrics = Arc::clone(&recorder);
    let world = World::set(with_ingester(), 0, [], |settings| settings.metrics(metrics));
    let calls = calls(&world);
    world.desk.answers(&cover("stock", 7), [fails_for_good()]);
    let facts = [paid(7, 1, "pi_1"), paid(7, 2, "pi_2"), paid(7, 3, "pi_3")];
    of_none(&calls, facts).await.expect("confirmed");
    let live = world.started().await;
    live.quiet().await;
    recorder.waits();
    tokio::time::sleep(Duration::from_nanos(1)).await;
    let told = recorder.waits();
    let told: Vec<_> = (told.iter())
        .map(|one| (&*one.handler, one.entries, one.dead_letters))
        .collect();
    assert_eq!(told, [(INGESTER, 2, 1)]);
}
