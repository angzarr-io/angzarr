//! What a generated client of an ingester hands to the coordinator it is given, and what
//! it makes of the answer. The types here stand in for what angzarr-codegen generates of
//! an ingester's protos; what it generates is angzarr-build-surface-app's
//! bank_feed.test.rs.

use std::future::Future;
use std::sync::{Arc, Mutex};

use angzarr_proto::v1::{fact_page, AngzarrReason, DeliveryOutcome, Uuid};
use angzarr_proto::{BoxFuture, CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::{
    IngestRequest, IngestResponse, IngestService, PositionRequest, PositionResponse,
};
use coded_diagnostic::Diagnostic as _;

use super::{HandIn, IngestClient, IngesterClient};
use crate::markup::{
    marked_fact_id, natural_root, AggregateRoot, DomainMessage, RootError, Rooted, Sendable,
};
use crate::testing::{block_on_ready, Intake, TakenIn};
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

// A fact whose stream its sender names; one that names its own; and one known by its text.
message!(Settled, SettledWire, &[]);
message!(Opened, OpenedWire, &[]);
message!(Noted, NotedWire, &[1]);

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

impl Sendable for Opened {
    const AGGREGATE: &'static str = "payment";
    const FACT: bool = true;
}
impl Rooted for Opened {
    fn root(&self) -> Result<Uuid, RootError> {
        natural_root::<Opened>("payment", "text", self.0)
    }
}

/// The generated client.
struct Payments;
struct At<'f>(HandIn<'f>);

impl IngesterClient for Payments {
    type At<'f> = At<'f>;
}

impl<'f> From<HandIn<'f>> for At<'f> {
    fn from(hand_in: HandIn<'f>) -> At<'f> {
        At(hand_in)
    }
}

type Feed<P> = super::Feed<Payments, P>;

impl At<'_> {
    /// The fact of the record `id`.
    async fn settled(self, id: &str) -> Result<DeliveryOutcome, KernelError> {
        self.0.to(payment()).fact(Settled("12.50"), id).await
    }
}

fn client(intake: &Intake) -> IngestClient {
    IngestClient::new(intake.clone())
}

fn feed<P: super::FeedPosition>(intake: &Intake, name: &str) -> Result<Feed<P>, KernelError> {
    block_on_ready(client(intake).feed(name))
}

fn payment() -> PaymentRoot {
    PaymentRoot::natural("p1").expect("a root")
}

/// What [`At::settled`] has a coordinator take in.
fn settled(id: &str) -> TakenIn<Settled> {
    TakenIn {
        id: Some(id.to_string()),
        stream: payment().stream(),
        fact: Settled("12.50"),
    }
}

/// The reason a call failed with.
fn why<T>(failed: Result<T, KernelError>) -> String {
    let failed = failed.map(drop).expect_err("it fails");
    failed.code().to_string()
}

/// Why (C-1297): the program keeps no place of its own, so what it is told is all that
/// keeps a record from being read twice, or passed over.
#[test]
fn a_feed_is_read_on_where_it_stands() {
    let intake = Intake::new().standing_at("account-1", 41_u64);
    let mut account = feed(&intake, "account-1").unwrap();
    assert_eq!(account.position(), Some(41_u64));
    block_on_ready(account.at(42).settled("pi_1")).unwrap();
    block_on_ready(account.at(43).settled("pi_2")).unwrap();
    assert_eq!(account.position(), Some(43));

    let again: Feed<u64> = feed(&intake, "account-1").unwrap();
    assert_eq!(again.position(), Some(43));
    let other: Feed<u64> = feed(&intake, "account-2").unwrap();
    assert_eq!(other.position(), None, "nothing of it was read");
    assert_eq!(intake.facts(), [settled("pi_1"), settled("pi_2")]);
}

/// Why (C-2512): a feed that brings much of no interest would be read again from the
/// last fact, however long ago that was.
#[test]
fn what_held_nothing_of_interest_moves_the_feed_on() {
    let intake = Intake::new();
    let mut account = feed(&intake, "account-1").unwrap();
    block_on_ready(account.skip_to(7_i64)).unwrap();
    assert_eq!(account.position(), Some(7));
    assert_eq!(intake.position("account-1"), Some(7_i64));
    assert_eq!(intake.facts::<Settled>(), []);
}

/// Why (C-2513): two copies read one feed during a release, or two tasks by mistake.
/// Were the second one's call taken, the feed would go back, or on past what nobody
/// handed in.
#[test]
fn of_two_that_have_one_feed_the_second_is_refused_and_goes_on_once_it_asks_again() {
    let intake = Intake::new().standing_at("account-1", 1_u64);
    let mut first = feed(&intake, "account-1").unwrap();
    let mut second = feed(&intake, "account-1").unwrap();
    block_on_ready(first.at(2_u64).settled("pi_2")).unwrap();

    let moved = AngzarrReason::PositionMoved.as_str_name();
    let refused = block_on_ready(second.at(2_u64).settled("pi_2"));
    assert_eq!(why(refused), moved);
    assert_eq!(why(block_on_ready(second.skip_to(9))), moved);
    assert_eq!(second.position(), Some(1), "it knows of nothing saved");
    assert_eq!(intake.facts(), [settled("pi_2")]);

    let mut second = feed(&intake, "account-1").unwrap();
    assert_eq!(second.position(), Some(2_u64));
    block_on_ready(second.at(3).settled("pi_3")).unwrap();
}

/// Why (C-1299, C-2511): a coordinator that cannot say where a feed stands, or cannot
/// save, must never look like a feed that was never read, or like a record that is done.
#[test]
fn nothing_is_read_or_confirmed_while_the_coordinator_is_away() {
    let intake = Intake::new();
    let mut account = feed(&intake, "account-1").unwrap();
    let alone = || At(client(&intake).hand_in());
    intake.away(true);
    let reason = AngzarrReason::StoreUnavailable.as_str_name();
    assert_eq!(why(feed::<u64>(&intake, "account-1")), reason);
    let unsaved = block_on_ready(account.at(1_u64).settled("pi_1"));
    assert_eq!(why(unsaved), reason);
    assert_eq!(why(block_on_ready(alone().settled("pi_1"))), reason);

    intake.away(false);
    block_on_ready(account.at(1).settled("pi_1")).unwrap();
    assert_eq!(intake.facts(), [settled("pi_1")]);
}

/// Why (C-2590, C-2594; ruling 785): a source may tell a record again for another stream,
/// where its aggregate cannot know it, and the author must be able to hear of it: it is
/// Ok, for the source may forget the record, and the feed must get past it. Another type
/// makes it no other fact: an aggregate would drop the second, and nobody would hear of it.
#[test]
fn a_repeat_is_said_to_be_one_whichever_stream_it_names_and_moves_the_feed_on() {
    let intake = Intake::new();
    let mut account = feed(&intake, "account-1").unwrap();
    let first = block_on_ready(account.at(1_u64).settled("pi_1"));
    assert_eq!(first.unwrap(), DeliveryOutcome::Applied);

    let other = PaymentRoot::natural("p2").expect("a root");
    let again = account.at(2).0.to(other).fact(Settled("12.50"), "pi_1");
    let again = block_on_ready(again).unwrap();
    assert_eq!(again, DeliveryOutcome::Duplicate);
    assert_eq!(account.position(), Some(2));
    assert_eq!(intake.position("account-1"), Some(2_u64));
    assert_eq!(intake.facts(), [settled("pi_1")]);

    let hand_in = client(&intake).hand_in().to(payment());
    let another = block_on_ready(hand_in.fact(Opened("p1"), "pi_1"));
    assert_eq!(another.unwrap(), DeliveryOutcome::Duplicate);
    let hand_in = client(&intake).hand_in().to(payment());
    let another = block_on_ready(hand_in.fact(Opened("p1"), "pi_1:opened"));
    assert_eq!(another.unwrap(), DeliveryOutcome::Applied);
}

/// Why: a fact that is known by its marked parts is a repeat only of one for the same
/// stream: were it one for any, the second of two streams would never hear of it.
#[test]
fn a_fact_known_by_its_parts_is_a_repeat_in_its_own_stream_alone() {
    let intake = Intake::new();
    let noted = |stream: &str| {
        let root = PaymentRoot::natural(stream).expect("a root");
        let note = client(&intake).hand_in().to(root);
        block_on_ready(note.fact(Noted("n1"), None)).unwrap()
    };
    let outcomes = ["p1", "p2", "p1"].map(noted);
    let (applied, duplicate) = (DeliveryOutcome::Applied, DeliveryOutcome::Duplicate);
    assert_eq!(outcomes, [applied, applied, duplicate]);
}

/// Why: an answer that does not say what became of the fact is no confirmation. Were it
/// Ok, the source would forget a record that nobody may have.
#[test]
fn an_answer_that_does_not_say_what_became_of_each_fact_confirms_nothing() {
    let applied = DeliveryOutcome::Applied;
    for told in [
        vec![],
        vec![applied, applied],
        vec![DeliveryOutcome::Unspecified],
    ] {
        let client = IngestClient::new(Telling(told));
        let mut account: Feed<u64> = block_on_ready(client.feed("account-1")).unwrap();
        let untold = block_on_ready(account.at(1).settled("pi_1"));
        assert_eq!(why(untold), "angzarr-embedded-ingest-outcomes-untold");
        assert_eq!(account.position(), None);
    }
    let client = IngestClient::new(Telling(vec![applied]));
    let mut account: Feed<u64> = block_on_ready(client.feed("account-1")).unwrap();
    let untold = block_on_ready(account.skip_to(1));
    assert_eq!(why(untold), "angzarr-embedded-ingest-outcomes-untold");
}

/// Why: a release that counts a feed's places by another type would read the place that
/// is kept as something else, or begin the feed anew.
#[test]
fn a_place_that_is_none_of_the_programs_is_no_beginning() {
    let intake = Intake::new().standing_at("account-1", "page-7".to_string());
    let failed = feed::<u64>(&intake, "account-1");
    assert_eq!(why(failed), "angzarr-embedded-feed-position-unreadable");
    let text = feed::<String>(&intake, "account-1").unwrap();
    assert_eq!(text.position().as_deref(), Some("page-7"));
    let raw = feed::<Vec<u8>>(&intake, "account-1").unwrap();
    assert_eq!(raw.position().as_deref(), Some(&b"page-7"[..]));

    assert_eq!(
        why(feed::<u64>(&intake, "")),
        "angzarr-embedded-wire-missing"
    );
}

/// Why (C-2518): what cannot be sent is the program's own mistake. Told here, the source
/// still has the record, and the feed must not have moved past it.
#[test]
fn a_fact_that_nothing_identifies_or_of_no_stream_is_not_handed_in() {
    let intake = Intake::new();
    let mut account = feed(&intake, "account-1").unwrap();
    let unknown = "angzarr-embedded-malformed-empty-external-id";
    let nameless = block_on_ready(account.at(1_u64).settled(""));
    assert_eq!(why(nameless), unknown);
    let unmarked = account.at(1).0.to(payment()).fact(Noted(""), None);
    assert_eq!(why(block_on_ready(unmarked)), unknown);
    let rootless = account.at(1).0.naming(&Opened(""));
    assert_eq!(why(rootless), AngzarrReason::RootFieldEmpty.as_str_name());
    assert_eq!(account.position(), None);
    assert_eq!(intake.position::<u64>("account-1"), None);
}

/// Why: a message whose `(root)` field names its stream is given none, and must reach the
/// one that every other sender of it does. A source that keeps its own place says none.
#[test]
fn a_fact_goes_to_the_stream_that_its_root_field_names() {
    let asked = handed(|client| async move {
        let named = client.hand_in().naming(&Opened("p1"))?;
        named.fact(Opened("p1"), "a").await
    });
    assert_eq!(asked.facts[0].cover, Some(payment().stream()));
    assert_eq!((asked.feed.as_str(), asked.held), ("", None));
    assert_eq!(asked.through, None);
}

/// Why (decision 308): a fact whose type marks the parts of its id is known by them
/// alone, so its author need say none; and the id must be the one that any other sender
/// of it makes. An id that is said goes before it.
#[test]
fn a_fact_whose_type_marks_the_parts_of_its_id_needs_no_other() {
    let noted = |id: Option<&'static str>| {
        let asked = handed(|client| async move {
            let note = client.hand_in().to(payment());
            note.fact(Noted("n1"), id).await
        });
        asked.facts[0].page.clone().expect("a page")
    };
    let made = marked_fact_id(&payment().stream(), &Noted("n1"));
    assert!(made.is_some());
    assert_eq!(noted(None).fact_id, made);

    let page = noted(Some("pi_1"));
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
        block_on_ready(At(client.hand_in()).settled("pi_1")).unwrap();
        let _: Feed<u64> = block_on_ready(client.feed("account-1")).unwrap();
        std::mem::take(&mut *calls.limits.lock().unwrap())
    };
    let seconds = |n| Deadline::within(SignedDuration::from_secs(n));
    assert_eq!(hand_in(client.clone()), [seconds(30), seconds(30)]);
    let longer = client.within(SignedDuration::from_secs(90));
    assert_eq!(hand_in(longer), [seconds(90), seconds(90)]);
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
        let outcomes = request
            .facts
            .iter()
            .map(|_| DeliveryOutcome::Applied.into());
        let outcomes = outcomes.collect();
        Box::pin(async { Ok(IngestResponse { outcomes }) })
    }
}

/// A coordinator that answers every call with these outcomes.
struct Telling(Vec<DeliveryOutcome>);

impl IngestService for Telling {
    fn position<'a>(
        &'a self,
        _request: &'a PositionRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<PositionResponse, CodedError>> {
        Box::pin(async { Ok(PositionResponse::default()) })
    }

    fn ingest<'a>(
        &'a self,
        _request: &'a IngestRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<IngestResponse, CodedError>> {
        let outcomes = self.0.iter().map(|one| (*one).into()).collect();
        Box::pin(async { Ok(IngestResponse { outcomes }) })
    }
}

fn recorder() -> (IngestClient, Arc<Recorder>) {
    let calls = Arc::new(Recorder::default());
    (IngestClient::new(Arc::clone(&calls)), calls)
}

/// The one call that `hand_in` makes.
fn handed<F>(hand_in: impl FnOnce(IngestClient) -> F) -> IngestRequest
where
    F: Future<Output = Result<DeliveryOutcome, KernelError>>,
{
    let (client, calls) = recorder();
    block_on_ready(hand_in(client)).unwrap();
    let mut asked = calls.asked.lock().unwrap();
    assert_eq!(asked.len(), 1);
    asked.remove(0)
}
