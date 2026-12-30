//! What a generated ingester hands to the coordinator it is given, and what it makes of
//! the answer. The types here stand in for what angzarr-codegen generates of an
//! ingester's protos; what it generates is angzarr-build-surface-app's
//! default_payments_feed.test.rs.

use std::sync::{Arc, Mutex};

use angzarr_proto::v1::{fact_page, AngzarrReason, Uuid};
use angzarr_proto::{BoxFuture, CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::{
    IngestRequest, IngestResponse, IngestService, PositionRequest, PositionResponse,
};
use coded_diagnostic::Diagnostic as _;

use super::{Fact, Facts, Feeds, IngestClient, IngestError, IntoFact as _};
use crate::markup::{
    marked_fact_id, natural_root, AggregateRoot, DomainMessage, RootError, Rooted, Sendable, Sends,
    SharedFact, Unrooted,
};
use crate::testing::{block_on_ready, Intake};
use crate::{KernelError, SignedDuration, WireError};

/// A message of one string.
macro_rules! message {
    ($name:ident, $wire:ident, $parts:expr) => {
        #[derive(Clone, PartialEq, ::prost::Message)]
        struct $wire {
            #[prost(string, tag = "1")]
            text: String,
        }

        impl ::prost::Name for $wire {
            const NAME: &'static str = stringify!($name);
            const PACKAGE: &'static str = "toy.payments.v1";
        }

        #[derive(Clone, Debug, PartialEq)]
        struct $name(&'static str);

        impl DomainMessage for $name {
            type Wire = $wire;

            fn to_wire(&self) -> $wire {
                $wire {
                    text: self.0.to_string(),
                }
            }

            fn from_wire(wire: $wire) -> Result<Self, WireError> {
                Ok($name(wire.text.leak()))
            }

            fn id_parts() -> &'static [u32] {
                $parts
            }
        }
    };
}

// A fact that names no stream; one that names its own; one known by its text; and one
// that any aggregate may take.
message!(Settled, SettledWire, &[]);
message!(Opened, OpenedWire, &[]);
message!(Noted, NotedWire, &[1]);
message!(Alarm, AlarmWire, &[]);

#[derive(Clone, Debug, PartialEq)]
struct PaymentRoot(Uuid);

impl AggregateRoot for PaymentRoot {
    type Event = std::convert::Infallible;
    const AGGREGATE: &'static str = "payment";

    fn of(uuid: Uuid) -> PaymentRoot {
        PaymentRoot(uuid)
    }

    fn uuid(&self) -> &Uuid {
        &self.0
    }
}

macro_rules! of_payment {
    ($($fact:ty),*) => {$(
        impl Sendable for $fact {
            const AGGREGATE: &'static str = "payment";
            const FACT: bool = true;
        }
    )*};
}
of_payment!(Settled, Opened, Noted);

impl Unrooted for Settled {
    type Root = PaymentRoot;
}
impl Unrooted for Noted {
    type Root = PaymentRoot;
}
impl Rooted for Opened {
    fn root(&self) -> Result<Uuid, RootError> {
        natural_root::<Opened>("payment", "text", self.0)
    }
}
impl SharedFact for Alarm {}

/// What the ingester under test sends.
enum Marker {}
impl Sends<Settled> for Marker {}
impl Sends<Opened> for Marker {}
impl Sends<Noted> for Marker {}
impl Sends<Alarm> for Marker {}

fn payment() -> PaymentRoot {
    PaymentRoot::natural("p1").expect("a root")
}

fn settled(id: &str) -> Fact<Settled> {
    Settled("12.50").to(payment()).id(id)
}

/// The reason a call failed with.
fn why(failed: Result<(), KernelError>) -> String {
    failed.expect_err("it fails").code().to_string()
}

/// Why (C-1297): the ingester keeps no place of its own, so what it is told is all that
/// keeps a record from being read twice, or passed over.
#[test]
fn an_ingester_reads_on_where_its_feed_stands() {
    let intake = Intake::new().standing_at("account-1", 41_u64);
    let feeds: Feeds<Marker> = intake.feeds();
    let mut feed = block_on_ready(feeds.feed("account-1")).unwrap();
    assert_eq!(feed.position(), Some(41_u64));
    block_on_ready(feed.hand_in(settled("pi_1"), 42)).unwrap();
    block_on_ready(feed.hand_in(settled("pi_2"), 43)).unwrap();
    assert_eq!(feed.position(), Some(43));

    let again = block_on_ready(feeds.feed::<u64>("account-1")).unwrap();
    assert_eq!(again.position(), Some(43));
    let other = block_on_ready(feeds.feed::<u64>("account-2")).unwrap();
    assert_eq!(other.position(), None, "nothing of it was read");
    assert_eq!(intake.facts(), [settled("pi_1"), settled("pi_2")]);
}

/// Why (C-2512): a feed that brings much of no interest would be read again from the
/// last fact, however long ago that was.
#[test]
fn what_held_nothing_of_interest_moves_the_feed_on() {
    let intake = Intake::new();
    let mut feed = block_on_ready(intake.feeds::<Marker>().feed("account-1")).unwrap();
    block_on_ready(feed.skip_to(7_i64)).unwrap();
    assert_eq!(intake.position("account-1"), Some(7_i64));
    assert_eq!(intake.facts::<Settled>(), []);
}

/// Why (C-2513): two copies read one feed during a release. Were the second one's call
/// taken, the feed would go back, or on past what nobody handed in.
#[test]
fn a_copy_that_was_overtaken_is_refused_and_goes_on_once_it_asks_again() {
    let intake = Intake::new().standing_at("account-1", 1_u64);
    let feeds: Feeds<Marker> = intake.feeds();
    let mut first = block_on_ready(feeds.feed("account-1")).unwrap();
    let mut second = block_on_ready(feeds.feed("account-1")).unwrap();
    block_on_ready(first.hand_in(settled("pi_2"), 2_u64)).unwrap();

    let refused = block_on_ready(second.hand_in(settled("pi_2"), 2_u64));
    assert_eq!(why(refused), AngzarrReason::PositionMoved.as_str_name());
    assert_eq!(second.position(), Some(1), "it knows of nothing saved");
    assert_eq!(intake.facts(), [settled("pi_2")]);

    let mut second = block_on_ready(feeds.feed("account-1")).unwrap();
    assert_eq!(second.position(), Some(2_u64));
    block_on_ready(second.hand_in(settled("pi_3"), 3)).unwrap();
}

/// Why (C-1299, C-2511): a coordinator that cannot say where a feed stands, or cannot
/// save, must never look like a feed that was never read, or like a record that is done.
#[test]
fn nothing_is_read_or_confirmed_while_the_coordinator_is_away() {
    let intake = Intake::new();
    let feeds: Feeds<Marker> = intake.feeds();
    let mut feed = block_on_ready(feeds.feed("account-1")).unwrap();
    intake.away(true);
    let unasked = block_on_ready(feeds.feed::<u64>("account-1"));
    let reason = AngzarrReason::StoreUnavailable.as_str_name();
    assert_eq!(why(unasked.map(drop)), reason);
    assert_eq!(
        why(block_on_ready(feed.hand_in(settled("pi_1"), 1_u64))),
        reason
    );
    assert_eq!(why(block_on_ready(feeds.hand_in(settled("pi_1")))), reason);

    intake.away(false);
    block_on_ready(feed.hand_in(settled("pi_1"), 1)).unwrap();
    assert_eq!(intake.facts(), [settled("pi_1")]);
}

/// Why: a release that counts a feed's places by another type would read the place that
/// is kept as something else, or begin the feed anew.
#[test]
fn a_place_that_is_none_of_the_ingesters_is_no_beginning() {
    let intake = Intake::new().standing_at("account-1", "page-7".to_string());
    let feeds: Feeds<Marker> = intake.feeds();
    let failed = block_on_ready(feeds.feed::<u64>("account-1")).map(drop);
    assert_eq!(why(failed), "angzarr-embedded-feed-position-unreadable");
    let text = block_on_ready(feeds.feed::<String>("account-1")).unwrap();
    assert_eq!(text.position().as_deref(), Some("page-7"));
    let raw = block_on_ready(feeds.feed::<Vec<u8>>("account-1")).unwrap();
    assert_eq!(raw.position().as_deref(), Some(&b"page-7"[..]));

    let nameless = block_on_ready(feeds.feed::<u64>("")).map(drop);
    assert_eq!(why(nameless), "angzarr-embedded-wire-missing");
}

/// Why (C-2518): what cannot be sent is the ingester's own mistake. Told here, the
/// source still has the record; and a burst of which part was saved could not be handed
/// in again.
#[test]
fn a_fact_that_nothing_identifies_or_of_no_stream_takes_the_whole_call_with_it() {
    let intake = Intake::new();
    let feeds: Feeds<Marker> = intake.feeds();
    let mut feed = block_on_ready(feeds.feed("account-1")).unwrap();
    let unknown = "angzarr-embedded-malformed-empty-external-id";
    for nameless in [Settled("12.50").to(payment()), settled("")] {
        let facts = Facts::new().and(settled("pi_1")).and(nameless);
        assert_eq!(why(block_on_ready(feed.hand_in_all(facts, 1_u64))), unknown);
    }
    let rootless = block_on_ready(feeds.hand_in(Opened("").id("pi_1")));
    assert_eq!(why(rootless), AngzarrReason::RootFieldEmpty.as_str_name());
    assert_eq!(intake.facts::<Settled>(), []);
    assert_eq!(intake.position::<u64>("account-1"), None);
}

/// Why: a stream is said once. A message whose `(root)` field names it is given none,
/// and one that any aggregate may take says whose by its root.
#[test]
fn each_fact_goes_to_the_stream_that_its_type_lets_it_name() {
    let asked = handed(|feeds| async move {
        let alarm = Alarm("fire").to_any(payment()).id("b");
        let facts = Facts::new().and(Opened("p1").id("a")).and(alarm);
        feeds.hand_in_all(facts).await
    });
    let stream = Some(payment().stream());
    let named: Vec<_> = asked.facts.into_iter().map(|fact| fact.cover).collect();
    assert_eq!(named, [stream.clone(), stream]);
    assert_eq!((asked.feed.as_str(), asked.held), ("", None));
    assert_eq!(asked.through, None, "the source keeps its own place");
}

/// Why: a fact whose type marks the parts of its id is known by them alone, so its
/// author need say none; and the id must be the one that any other sender of it makes.
#[test]
fn a_fact_whose_type_marks_the_parts_of_its_id_needs_no_other() {
    let asked = handed(|feeds| async move { feeds.hand_in(Noted("n1").to(payment())).await });
    let page = asked.facts[0].page.clone().expect("a page");
    let made = marked_fact_id(&payment().stream(), &Noted("n1"));
    assert!(made.is_some());
    assert_eq!(page.fact_id, made);

    let asked =
        handed(|feeds| async move { feeds.hand_in(Noted("n1").to(payment()).id("pi_1")).await });
    let page = asked.facts[0].page.clone().expect("a page");
    let Some(fact_page::Provenance::External(origin)) = page.provenance else {
        panic!("not from outside: {page:?}");
    };
    assert_eq!((origin.external_id.as_str(), page.fact_id), ("pi_1", None));
}

/// Why: a coordinator that hangs must not hold a source for good, and a host whose
/// store is slow says a longer limit once.
#[test]
fn each_call_is_given_up_after_the_clients_limit() {
    let (client, calls) = recorder();
    let hand_in = |client: IngestClient| {
        let feeds = Feeds::<Marker>::from(client);
        block_on_ready(feeds.hand_in(settled("pi_1"))).unwrap();
        block_on_ready(feeds.feed::<u64>("account-1")).unwrap();
        std::mem::take(&mut *calls.limits.lock().unwrap())
    };
    let seconds = |n| Deadline::within(SignedDuration::from_secs(n));
    assert_eq!(hand_in(client.clone()), [seconds(30), seconds(30)]);
    let longer = client.within(SignedDuration::from_secs(90));
    assert_eq!(hand_in(longer), [seconds(90), seconds(90)]);
}

/// Why: an ingester's author hands on what the source, angzarr and their own code fail
/// with, by `?` alone, and whoever runs it says which it was.
#[test]
fn an_ingester_fails_with_whatever_its_author_hands_on() {
    fn drain(own: bool) -> Result<(), IngestError> {
        if own {
            Err("the bank is closed")?;
        }
        Err(std::io::Error::other("the line broke"))?
    }
    let failed = drain(true).unwrap_err();
    assert_eq!(failed.to_string(), "the bank is closed");
    assert_eq!(format!("{failed:?}"), "\"the bank is closed\"");
    let failed = drain(false).unwrap_err();
    assert!(failed.cause().downcast_ref::<std::io::Error>().is_some());
}

/// Why: a source that nobody reads must not look like one that brings nothing.
#[test]
fn an_ingester_whose_drain_is_unwritten_says_where() {
    let failed = <IngestError as crate::Unwritten>::unwritten("src/feed.rs:12");
    let code = "angzarr-embedded-answer-unwritten";
    assert_eq!(failed.to_string(), format!("{code} at=src/feed.rs:12"));
}

/// A coordinator that writes down what it is asked, and takes everything.
#[derive(Default)]
struct Recorder {
    asked: Mutex<Vec<IngestRequest>>,
    limits: Mutex<Vec<Deadline>>,
}

impl IngestService for Recorder {
    fn position<'a>(
        &'a self,
        _request: &'a PositionRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<PositionResponse, CodedError>> {
        self.limits.lock().unwrap().push(deadline);
        Box::pin(async { Ok(PositionResponse::default()) })
    }

    fn ingest<'a>(
        &'a self,
        request: &'a IngestRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<IngestResponse, CodedError>> {
        self.limits.lock().unwrap().push(deadline);
        self.asked.lock().unwrap().push(request.clone());
        Box::pin(async { Ok(IngestResponse::default()) })
    }
}

fn recorder() -> (IngestClient, Arc<Recorder>) {
    let calls = Arc::new(Recorder::default());
    (IngestClient::new(Arc::clone(&calls)), calls)
}

/// The one call that `hand_in` makes.
fn handed<F>(hand_in: impl FnOnce(Feeds<Marker>) -> F) -> IngestRequest
where
    F: std::future::Future<Output = Result<(), KernelError>>,
{
    let (client, calls) = recorder();
    block_on_ready(hand_in(Feeds::from(client))).unwrap();
    let mut asked = calls.asked.lock().unwrap();
    assert_eq!(asked.len(), 1);
    asked.remove(0)
}
