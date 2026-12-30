//! What a generated client hands to the coordinator it is given, and what it
//! makes of the answer. The types here stand in for what angzarr-codegen
//! generates of an aggregate's protos; what it generates, over an application of
//! this program and of another, is angzarr-build-surface-app's client.test.rs.

use angzarr_proto::time::SignedDuration;
use std::sync::{Arc, Mutex};

use angzarr_ports::BoxFuture;
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{
    command_page, event_page, fact_page, meta_event, CommandBook, Cover, DeliveryOutcome,
    EventBook, EventPage, HandlerResult, MetaEvent, ReferenceBook, Sequence, StreamEnded, Uuid,
};
use angzarr_proto::{Any, CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::{
    self as distributed, command_result, command_sync_result, AcceptedSync,
    CommandHandlerCoordinatorService, CommandResult, CommandSyncResult, HandleSyncRequest,
    RecordSyncRequest,
};
use coded_diagnostic::Diagnostic as _;

use super::{required, Accepted, Client, Refusals as _, SendOptions};
use crate::markup::{
    natural_root, pack_message, AggregateRoot, DomainMessage, RootError, Rooted, Sendable,
    Unrefusable,
};
use crate::testing::block_on_ready;
use crate::{Answer, KernelError, Payload, PayloadError, Recovery, WireError};

const LIMIT: SignedDuration = SignedDuration::from_secs(5);

/// A message holding one string, which no valid one leaves empty.
macro_rules! message {
    ($name:ident, $wire:ident) => {
        #[derive(Clone, PartialEq, ::prost::Message)]
        struct $wire {
            #[prost(string, tag = "1")]
            sku: String,
        }

        impl ::prost::Name for $wire {
            const NAME: &'static str = stringify!($name);
            const PACKAGE: &'static str = "toy.shop.v1";
        }

        #[derive(Clone, Debug, PartialEq)]
        struct $name(String);

        impl DomainMessage for $name {
            type Wire = $wire;

            fn to_wire(&self) -> $wire {
                $wire {
                    sku: self.0.clone(),
                }
            }

            fn from_wire(wire: $wire) -> Result<Self, WireError> {
                match wire.sku.is_empty() {
                    true => Err(WireError::Missing {
                        message: stringify!($name),
                        field: "sku",
                    }),
                    false => Ok($name(wire.sku)),
                }
            }
        }
    };
}

message!(Buy, BuyWire);
message!(Bought, BoughtWire);
message!(SoldOut, SoldOutWire);

impl Sendable for Buy {
    const AGGREGATE: &'static str = "shop";
    const FACT: bool = false;
}

impl Rooted for Buy {
    fn root(&self) -> Result<Uuid, RootError> {
        natural_root::<Self>("shop", "sku", &self.0)
    }
}

/// The shop's event.
impl Payload for Bought {
    fn into_any(self) -> Any {
        pack_message(self)
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        Bought::read(any)?.ok_or_else(|| PayloadError::UnknownType {
            type_url: any.type_url.clone(),
        })
    }

    fn type_urls() -> Vec<String> {
        Vec::new()
    }
}

struct ShopRoot(Uuid);

impl AggregateRoot for ShopRoot {
    type Event = crate::toys::AccountEvent;

    const AGGREGATE: &'static str = "shop";

    fn of(uuid: Uuid) -> Self {
        ShopRoot(uuid)
    }

    fn uuid(&self) -> &Uuid {
        &self.0
    }
}

/// One call as a coordinator was given it.
#[derive(Clone, Debug, PartialEq)]
enum Given {
    Command(CommandBook, Vec<String>),
    Fact(ReferenceBook, Vec<String>),
}

/// What a coordinator answers: accepted, with that, refused, or neither.
type Reply = Result<Option<command_sync_result::Answer>, CodedError>;

/// A coordinator that keeps what it is given, and answers `reply`.
struct Coordinator {
    given: Mutex<Vec<(Given, Deadline)>>,
    reply: Option<Reply>,
}

impl Coordinator {
    fn keep(&self, given: Given, deadline: Deadline) -> Reply {
        self.given.lock().unwrap().push((given, deadline));
        self.reply.clone().expect("a call that is answered")
    }

    fn accept(&self, given: Given, deadline: Deadline) -> Result<AcceptedSync, CodedError> {
        self.keep(given, deadline).map(|answer| match answer {
            Some(command_sync_result::Answer::Accepted(accepted)) => accepted,
            _ => panic!("a fact is accepted"),
        })
    }
}

fn plain(accepted: AcceptedSync) -> distributed::Accepted {
    distributed::Accepted {
        events: accepted.events,
        delivery: accepted.delivery,
    }
}

impl CommandHandlerCoordinatorService for Coordinator {
    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        let answer = self.keep(Given::Command(book.clone(), Vec::new()), deadline);
        let as_handle = |answer| match answer {
            command_sync_result::Answer::Accepted(accepted) => {
                command_result::Answer::Accepted(plain(accepted))
            }
            command_sync_result::Answer::Refused(refusal) => {
                command_result::Answer::Refused(refusal)
            }
        };
        let result = answer.map(|answer| CommandResult {
            answer: answer.map(as_handle),
            serialization: None,
        });
        Box::pin(std::future::ready(result))
    }

    fn handle_sync<'a>(
        &'a self,
        request: &'a HandleSyncRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        let book = request.command.clone().expect("a command");
        let answer = self.keep(Given::Command(book, request.handlers.clone()), deadline);
        let result = answer.map(|answer| CommandSyncResult {
            answer,
            serialization: None,
        });
        Box::pin(std::future::ready(result))
    }

    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<distributed::Accepted, CodedError>> {
        let accepted = self.accept(Given::Fact(book.clone(), Vec::new()), deadline);
        Box::pin(std::future::ready(accepted.map(plain)))
    }

    fn record_sync<'a>(
        &'a self,
        request: &'a RecordSyncRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        let book = request.fact.clone().expect("a fact");
        let accepted = self.accept(Given::Fact(book, request.handlers.clone()), deadline);
        Box::pin(std::future::ready(accepted))
    }
}

/// A client of a coordinator that answers `reply`, and the coordinator.
fn client(reply: impl Into<Option<Reply>>) -> (Client, Arc<Coordinator>) {
    let coordinator = Arc::new(Coordinator {
        given: Mutex::default(),
        reply: reply.into(),
    });
    (Client::new(Arc::clone(&coordinator)), coordinator)
}

fn id(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

/// A command sent under the id `n`, of which nothing more is said.
fn named(n: u8) -> SendOptions<Uuid> {
    SendOptions::new(id(n)).within(LIMIT)
}

/// The answer accepted with `bodies`.
fn accepted(bodies: Vec<event_page::Body>) -> AcceptedSync {
    let page = |(n, body)| EventPage {
        sequence: Some(Sequence::at(n)),
        body: Some(body),
        ..EventPage::default()
    };
    AcceptedSync {
        events: Some(EventBook {
            cover: Some(Cover {
                aggregate: "shop".to_string(),
                ..Cover::default()
            }),
            pages: (4..).zip(bodies).map(page).collect(),
        }),
        delivery: DeliveryOutcome::Applied.into(),
        results: vec![result()],
    }
}

fn result() -> HandlerResult {
    HandlerResult {
        handler: "stock".to_string(),
        ..HandlerResult::default()
    }
}

fn did(bodies: Vec<event_page::Body>) -> Option<Reply> {
    Some(Ok(Some(command_sync_result::Answer::Accepted(accepted(
        bodies,
    )))))
}

fn event(message: impl DomainMessage) -> event_page::Body {
    event_page::Body::Event(pack_message(message))
}

fn buy() -> Buy {
    Buy("lamp".to_string())
}

/// What the coordinator was given, once.
fn given(coordinator: &Coordinator) -> (Given, Deadline) {
    let given = coordinator.given.lock().unwrap();
    assert_eq!(given.len(), 1, "one call is one call");
    given[0].clone()
}

/// Why: the stream comes from the message, the id and the limit from the caller;
/// and what the caller did not say is not made up, a sequence above all: with
/// one, the coordinator would refuse a command that its caller never bound to
/// what it had read.
#[test]
fn a_command_says_what_its_caller_said_and_no_more() {
    let (shop, coordinator) = client(did(vec![event(Bought("lamp".to_string()))]));
    let call = shop.call().naming(&buy()).expect("a sku");
    let answer = block_on_ready(call.command::<_, Bought, SoldOut>(buy(), named(1)));
    let accepted = answer.expect("answered").accepted().expect("accepted");
    assert_eq!(accepted.events().unwrap(), [Bought("lamp".to_string())]);
    assert_eq!(accepted.delivery(), DeliveryOutcome::Applied);
    assert!(accepted.results().is_empty(), "nobody was waited for");

    let (Given::Command(book, handlers), deadline) = given(&coordinator) else {
        panic!("a command")
    };
    assert_eq!(handlers, Vec::<String>::new());
    assert_eq!(deadline.span(), Some(LIMIT));
    let stream = Cover {
        aggregate: "shop".to_string(),
        root: Some(buy().root().unwrap()),
        edition: None,
    };
    assert_eq!(book.cover, Some(stream));
    let page = book.page.expect("a page");
    assert_eq!(page.command_id, Some(id(1)));
    assert_eq!(page.correlation_id, None);
    assert_eq!(page.payload, Some(pack_message(buy())));
    let Some(command_page::Provenance::Client(client)) = page.provenance else {
        panic!("a client's")
    };
    assert_eq!(client.handling, None);
}

/// Why: what a caller says besides reaches the coordinator, and a handler that
/// is waited for is answered for.
#[test]
fn a_command_carries_what_its_caller_says_besides() {
    let (shop, coordinator) = client(did(Vec::new()));
    let call = shop.call().to(ShopRoot::of(id(9)));
    let options = named(1).expected_sequence(3).correlation_id(id(7));
    let options = options.wait_for(["stock"]);
    let accepted = block_on_ready(call.unrefusable::<_, Bought>(buy(), options));
    assert_eq!(accepted.expect("accepted").results(), [result()]);

    let (Given::Command(book, handlers), deadline) = given(&coordinator) else {
        panic!("a command")
    };
    assert_eq!(
        (handlers, deadline.span()),
        (vec!["stock".to_string()], Some(LIMIT))
    );
    assert_eq!(book.cover.unwrap().root, Some(id(9)));
    let page = book.page.expect("a page");
    assert_eq!(
        (page.command_id, page.correlation_id),
        (Some(id(1)), Some(id(7)))
    );
    let Some(command_page::Provenance::Client(client)) = page.provenance else {
        panic!("a client's")
    };
    let handling = client.handling.expect("what it expects");
    assert_eq!(handling.expected_sequence, Some(Sequence::at(3)));
}

/// Why: a fact is known by its sender's name for it; without one the coordinator
/// knows it by its marked parts, so none is made up here.
#[test]
fn a_fact_goes_under_its_senders_name_for_it_or_none() {
    for name in [Some("sale-1"), None] {
        let (shop, coordinator) = client(did(Vec::new()));
        let call = shop.call().to(ShopRoot::of(id(9)));
        let options = SendOptions::new(name).within(LIMIT).correlation_id(id(7));
        let accepted = block_on_ready(call.fact::<_, Bought>(buy(), options)).expect("recorded");
        assert!(accepted.results().is_empty(), "nobody was waited for");
        let (Given::Fact(book, handlers), deadline) = given(&coordinator) else {
            panic!("a fact")
        };
        assert_eq!(
            (handlers, deadline.span()),
            (Vec::<String>::new(), Some(LIMIT))
        );
        assert_eq!(book.cover.unwrap().root, Some(id(9)));
        let page = book.page.expect("a page");
        assert_eq!((page.fact_id, page.correlation_id), (None, Some(id(7))));
        assert_eq!(page.payload, Some(pack_message(buy())));
        let Some(fact_page::Provenance::External(origin)) = page.provenance else {
            panic!("from outside")
        };
        assert_eq!(origin.external_id, name.unwrap_or_default());
    }
}

/// Why: an empty name is one that its sender forgot to fill in. Read as none, a
/// fact would be known by its marked parts, and its sender not told that the name
/// was lost.
#[test]
fn a_fact_under_an_empty_name_is_refused_before_anything_is_sent() {
    let (shop, coordinator) = client(None);
    let call = shop.call().to(ShopRoot::of(id(9)));
    let empty = block_on_ready(call.fact::<_, Bought>(buy(), SendOptions::new("").within(LIMIT)));
    let (code, key, args, recovery) = told(&empty.unwrap_err());
    assert_eq!(
        (code, &*key),
        (
            Code::InvalidArgument,
            "angzarr-embedded-malformed-empty-external-id"
        )
    );
    assert_eq!((args, recovery), (Vec::new(), Recovery::Business));
    assert!(coordinator.given.lock().unwrap().is_empty());
}

/// Why: as for a command, a fact's sender may wait for a handler.
#[test]
fn a_fact_waits_for_the_handlers_named() {
    let (shop, coordinator) = client(did(Vec::new()));
    let call = shop.call().to(ShopRoot::of(id(9)));
    let options = SendOptions::new("sale-1").within(LIMIT).wait_for(["stock"]);
    let accepted = block_on_ready(call.fact::<_, Bought>(buy(), options));
    assert_eq!(accepted.expect("recorded").results(), [result()]);
    let (Given::Fact(_, handlers), deadline) = given(&coordinator) else {
        panic!("a fact")
    };
    assert_eq!(
        (handlers, deadline.span()),
        (vec!["stock".to_string()], Some(LIMIT))
    );
}

/// What the command comes to where its coordinator refuses with `refusal`,
/// waited for or not.
fn refused_with(refusal: Any) -> [Result<Answer<Accepted<Bought>, SoldOut>, KernelError>; 2] {
    [&[][..], &["stock"][..]].map(|handlers: &[&str]| {
        let reply = command_sync_result::Answer::Refused(refusal.clone());
        let (shop, _) = client(Some(Ok(Some(reply))));
        let call = shop.call().to(ShopRoot::of(id(9)));
        block_on_ready(call.command(buy(), named(1).wait_for(handlers.to_vec())))
    })
}

/// Why: a declared refusal is an answer to act on, as its own type.
#[test]
fn a_declared_refusal_is_read_as_its_type() {
    for answer in refused_with(pack_message(SoldOut("lamp".to_string()))) {
        let answer = answer.expect("an answer");
        assert_eq!(answer.refused(), Some(&SoldOut("lamp".to_string())));
        assert!(answer.accepted().is_none());
    }
}

/// The key, the args and what to do about `error`.
fn told(error: &KernelError) -> (Code, String, Vec<(String, String)>, Recovery) {
    let recovery = error.recovery();
    let KernelError::Router(error) = error else {
        panic!("a call's failure: {error:?}")
    };
    let args = error.args.clone().into_iter().collect();
    (error.code, error.key.clone(), args, recovery)
}

/// Why (test 9): the other program may be newer. A refusal that this one does
/// not know is an error that names it, and no crash: a command that declares
/// none meets the same.
#[test]
fn a_refusal_of_an_unknown_type_is_an_error_naming_it() {
    let args = vec![("refusal_type".to_string(), "toy.shop.v1.Bought".to_string())];
    let newer = pack_message(Bought("lamp".to_string()));
    let mut errors: Vec<_> = refused_with(newer.clone()).map(|a| a.unwrap_err()).into();
    let (shop, _) = client(Some(Ok(Some(command_sync_result::Answer::Refused(newer)))));
    let call = shop.call().to(ShopRoot::of(id(9)));
    errors.push(block_on_ready(call.unrefusable::<_, Bought>(buy(), named(1))).unwrap_err());
    for error in errors {
        let (_, key, named, recovery) = told(&error);
        assert_eq!(key, "ANGZARR_REASON_UNDECLARED_REFUSAL");
        assert_eq!((named, recovery), (args.clone(), Recovery::Bug));
    }
}

/// Why: a refusal of a known type that cannot be read is no refusal to act on,
/// and sending again would not mend it.
#[test]
fn a_refusal_that_cannot_be_read_is_an_error_naming_it() {
    let empty = Any {
        type_url: "/toy.shop.v1.SoldOut".to_string(),
        value: Vec::new().into(),
    };
    for answer in refused_with(empty) {
        let (code, key, args, _) = told(&answer.unwrap_err());
        assert_eq!(
            (code, &*key),
            (Code::Internal, "angzarr-embedded-payload-invalid")
        );
        assert!(args.contains(&("type_url".to_string(), "/toy.shop.v1.SoldOut".to_string())));
    }
}

/// Why (test 7): a message that its aggregate could not take is not sent: the
/// error names the field, and says whose it is to mend.
#[test]
fn a_field_that_nobody_gave_is_named() {
    assert_eq!(required("toy.shop.v1.Buy", "sku", Some(1)).unwrap(), 1);
    let missing = required::<i64>("toy.shop.v1.Buy", "sku", None).unwrap_err();
    let missing = KernelError::from(missing);
    let (code, key, args, _) = told(&missing);
    assert_eq!(
        (code, &*key),
        (Code::InvalidArgument, "angzarr-embedded-wire-missing")
    );
    let named = [("field", "sku"), ("message", "toy.shop.v1.Buy")];
    assert_eq!(
        args,
        named.map(|(name, value)| (name.to_string(), value.to_string()))
    );
}

/// Why (C-2145): an empty field that names the stream would put every such
/// message on one stream.
#[test]
fn an_empty_stream_field_is_refused_before_anything_is_sent() {
    let (shop, coordinator) = client(None);
    let empty = shop.call().naming(&Buy(String::new()));
    let (code, key, args, _) = told(&empty.err().expect("it names no stream"));
    assert_eq!(
        (code, &*key),
        (Code::InvalidArgument, "ANGZARR_REASON_ROOT_FIELD_EMPTY")
    );
    let named = [("field", "sku"), ("message", "toy.shop.v1.Buy")];
    assert_eq!(
        args,
        named.map(|(name, value)| (name.to_string(), value.to_string()))
    );
    assert!(coordinator.given.lock().unwrap().is_empty());
}

/// Why (test 8): a call's failure is the caller's to judge, whole, with whether
/// to send again; the client sends nothing again by itself.
#[test]
fn a_failure_of_the_call_is_its_callers_to_judge() {
    let away = CodedError::spec(
        angzarr_proto::v1::AngzarrReason::HandlerUnavailable,
        [("component".to_string(), "shop".to_string())],
    );
    for handlers in [&[][..], &["stock"][..]] {
        let (shop, coordinator) = client(Some(Err(away.clone())));
        let call = || shop.call().to(ShopRoot::of(id(9)));
        let options = named(1).wait_for(handlers.to_vec());
        let command = block_on_ready(call().unrefusable::<_, Bought>(buy(), options));
        let options = SendOptions::new(None)
            .within(LIMIT)
            .wait_for(handlers.to_vec());
        let fact = block_on_ready(call().fact::<_, Bought>(buy(), options));
        for error in [command.unwrap_err(), fact.unwrap_err()] {
            assert_eq!(error.recovery(), Recovery::Retry);
            assert!(matches!(error, KernelError::Router(error) if error == away));
        }
        assert_eq!(coordinator.given.lock().unwrap().len(), 2, "each sent once");
    }
}

/// Why: the end of a stream is no event of the aggregate's, and its caller's
/// types have no place for it; an event that its caller does not know is told by
/// its type and place, not left out.
#[test]
fn the_events_are_the_aggregates_own() {
    let ended = event_page::Body::MetaEvent(MetaEvent {
        kind: Some(meta_event::Kind::Ended(StreamEnded::default())),
    });
    let shop = || Cover {
        aggregate: "shop".to_string(),
        ..Cover::default()
    };
    let bought = || event(Bought("lamp".to_string()));
    let own: Accepted<Bought> = Accepted::of(shop(), accepted(vec![bought(), ended]));
    assert_eq!(own.events().unwrap(), [Bought("lamp".to_string())]);
    let newer: Accepted<Bought> = Accepted::of(
        shop(),
        accepted(vec![bought(), event(SoldOut("x".to_string()))]),
    );
    let Err(KernelError::Unreadable {
        stream,
        sequence,
        reason,
    }) = newer.events()
    else {
        panic!("it is told")
    };
    assert_eq!((&*stream.aggregate, sequence), ("shop", 5));
    assert!(
        reason.to_string().contains("toy.shop.v1.SoldOut"),
        "{reason}"
    );
    let shown = format!("{newer:?}");
    assert!(
        shown.contains("Applied") && shown.contains("stock"),
        "{shown}"
    );
}

/// Why (ruling 533): a transport that cannot carry the events leaves them out,
/// absent. Read as none, the caller would act as if nothing had been recorded. He
/// is told that it was, and on which stream; the rest of the answer stands. One
/// that recorded nothing says so with an empty book.
#[test]
fn events_that_were_not_sent_back_are_an_error_and_none_recorded_is_none() {
    for handlers in [&[][..], &["stock"][..]] {
        let answered = |events: Option<EventBook>| {
            let answer = AcceptedSync {
                events,
                ..accepted(Vec::new())
            };
            let answer = command_sync_result::Answer::Accepted(answer);
            let (shop, _) = client(Some(Ok(Some(answer))));
            let call = || shop.call().to(ShopRoot::of(id(9)));
            let options = named(1).wait_for(handlers.to_vec());
            let command = block_on_ready(call().unrefusable::<_, Bought>(buy(), options));
            let options = SendOptions::new("sale-1")
                .within(LIMIT)
                .wait_for(handlers.to_vec());
            let fact = block_on_ready(call().fact::<_, Bought>(buy(), options));
            [command.expect("accepted"), fact.expect("recorded")]
        };
        for left_out in answered(None) {
            assert_eq!(left_out.delivery(), DeliveryOutcome::Applied);
            assert_eq!(left_out.results().len(), handlers.len());
            let error = left_out.events().unwrap_err();
            let stream = Cover {
                aggregate: "shop".to_string(),
                root: Some(id(9)),
                edition: None,
            };
            let stream = Box::new(stream);
            assert_eq!(error, KernelError::EventsNotSentBack { stream });
            assert_eq!(error.code(), "angzarr-embedded-events-not-sent-back");
            assert_eq!(error.recovery(), Recovery::Bug, "again, it is no shorter");
        }
        for nothing in answered(Some(EventBook::default())) {
            assert_eq!(nothing.events().unwrap(), []);
        }
    }
}

/// Why: a command that declares no refusal has none to read, whatever comes.
#[test]
fn nothing_reads_as_the_refusal_of_a_command_that_declares_none() {
    let read = Unrefusable::read(&pack_message(SoldOut("lamp".to_string())));
    assert!(matches!(read, Ok(None)));
}

/// Why: a coordinator that answers neither accepted nor refused did what it was
/// asked, and says nothing of it.
#[test]
fn an_answer_with_neither_arm_is_accepted_with_nothing() {
    let (shop, _) = client(Some(Ok(None)));
    let call = shop.call().to(ShopRoot::of(id(9)));
    let accepted = block_on_ready(call.unrefusable::<_, Bought>(buy(), named(1))).unwrap();
    assert_eq!(accepted.events().unwrap(), []);
    assert_eq!(accepted.delivery(), DeliveryOutcome::Unspecified);
}

/// Why (ruling 630): a call with no limit waits for ever, and one whose caller must say
/// one asks a question that most answer alike. So a call is given up after 30 seconds;
/// an application says otherwise once, for its client, and a call for itself.
#[test]
fn a_call_is_given_up_after_30_seconds_unless_its_client_or_it_says_otherwise() {
    let limits = |said: fn(Client) -> Client| {
        [None, Some(LIMIT)].map(|own| {
            let (shop, coordinator) = client(Ok(None));
            let options = SendOptions::new(id(1));
            let options = match own {
                Some(limit) => options.within(limit),
                None => options,
            };
            let call = said(shop).call().to(ShopRoot(id(9)));
            drop(block_on_ready(
                call.command::<_, Bought, SoldOut>(buy(), options),
            ));
            given(&coordinator).1.span()
        })
    };
    let half = Some(SignedDuration::from_secs(30));
    assert_eq!(limits(|client| client), [half, Some(LIMIT)]);
    let minute = Some(SignedDuration::from_secs(60));
    let said = limits(|client| client.within(SignedDuration::from_secs(60)));
    assert_eq!(said, [minute, Some(LIMIT)]);
}
