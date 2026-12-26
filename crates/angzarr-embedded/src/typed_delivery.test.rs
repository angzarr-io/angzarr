//! Typed delivery. A command goes from its sender to its handler as the object
//! it is, whatever the way. An event read back from the store is decoded once a
//! reading, and never encoded again: [`Attended`](crate::testing::Attended)
//! tells its handlers of a commit by the stream's head alone, so here they read
//! every event. That the event's object itself is handed on is C-2110, on an
//! App.
//!
//! Why: a second decode of what was read is work that the in-process path never
//! needs (the owner's rulings on typed delivery). Each test proves its claim
//! twice: the event's domain value carries a field its wire message does not,
//! so a handler sees whether it was handed the value made or a decoded copy; and
//! the message counts what is done to it.

use crate::Settings;
use std::cell::{Cell, RefCell};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use angzarr_ports::memory::MemoryStore;
use angzarr_ports::BoxFuture;
use angzarr_proto::v1::{
    command_page, component_descriptor, AggregateDescriptor, ClientProvenance, CommandBook,
    CommandDescriptor, CommandPage, ComponentDescriptor, Cover, PolicyDescriptor,
    ProjectorDescriptor, RootField, RootKind, Uuid,
};
use angzarr_proto::Any;
use angzarr_proto_transport_distributed::v1::{
    self as distributed, CommandHandlerCoordinatorService,
};
use angzarr_router::aggregate::AggregateDispatch;
use angzarr_router::cpb::{self, CommandHandlerService};
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;
use prost_types::Timestamp;

use crate::markup::{
    self, AsyncProjector, Bug, Commands, Context, Decides, DomainMessage, Failed, Policy,
    PolicyContext, Projecting, ProjectionContext, Received, Refused, Routed, TypeName,
    TypedRefusal,
};
use crate::{
    Aggregate, Answer, Failure, Handled, Kernel, KernelError, Payload, PayloadError, Registry,
    Sampled, State, Upcaster, WireError,
};

mod wire {
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Tally {
        #[prost(int64, tag = "1")]
        pub by: i64,
        #[prost(message, optional, tag = "2")]
        pub root: Option<crate::v1::Uuid>,
    }

    /// A `Tally` as it was once written.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct OldTally {
        #[prost(message, optional, tag = "1")]
        pub root: Option<crate::v1::Uuid>,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Full {}

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Tallied {
        #[prost(int64, tag = "1")]
        pub by: i64,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct TallyState {}

    impl ::prost::Name for Tally {
        const NAME: &'static str = "Tally";
        const PACKAGE: &'static str = "toy.typed.v1";
    }

    impl ::prost::Name for OldTally {
        const NAME: &'static str = "OldTally";
        const PACKAGE: &'static str = "toy.typed.v1";
    }

    impl ::prost::Name for Full {
        const NAME: &'static str = "Full";
        const PACKAGE: &'static str = "toy.typed.v1";
    }

    impl ::prost::Name for Tallied {
        const NAME: &'static str = "Tallied";
        const PACKAGE: &'static str = "toy.typed.v1";
    }

    impl ::prost::Name for TallyState {
        const NAME: &'static str = "TallyState";
        const PACKAGE: &'static str = "toy.typed.v1";
    }
}

/// Where a message its reader holds came from: whoever made it (the value it
/// made) or a decode. Not on the wire, so a decoded one
/// can only say [`Made::Decoded`].
#[derive(Clone, Copy, Debug, PartialEq)]
enum Made {
    BySender,
    Decoded,
}

/// A command that says which stream it is for: its root field.
#[derive(Debug, PartialEq)]
struct Tally {
    by: i64,
    root: Uuid,
    made: Made,
}

impl Clone for Tally {
    fn clone(&self) -> Self {
        SENT.with_borrow_mut(|sent| sent.copied += 1);
        let (by, root, made) = (self.by, self.root.clone(), self.made);
        Tally { by, root, made }
    }
}

/// What a tally refuses [`TOO_MANY`] with.
#[derive(Debug, PartialEq)]
struct Full {
    made: Made,
}

impl Clone for Full {
    fn clone(&self) -> Self {
        SENT.with_borrow_mut(|sent| sent.copied += 1);
        Full { made: self.made }
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Tallied {
    by: i64,
    made: Made,
}

/// The amount of a `Tallied` whose encoding panics.
const NOT_WRITTEN: i64 = 13;

/// The amount that a tally refuses.
const TOO_MANY: i64 = 100;

/// The amount of a `Tally` whose encoding panics.
const NOT_SENT: i64 = 14;

/// What was done to the messages that are sent: the commands and the refusals.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Sent {
    encoded: usize,
    decoded: usize,
    copied: usize,
}

/// Neither encoded, nor decoded, nor copied.
const HANDED_OVER: Sent = Sent {
    encoded: 0,
    decoded: 0,
    copied: 0,
};

thread_local! {
    /// How often a `Tallied` was encoded, and decoded, by the test on this
    /// thread: its runtime has no other.
    static ENCODED: Cell<usize> = const { Cell::new(0) };
    static DECODED: Cell<usize> = const { Cell::new(0) };
    static SENT: RefCell<Sent> = const { RefCell::new(HANDED_OVER) };
    /// The commands that a tally was given, in order.
    static GIVEN: RefCell<Vec<(i64, Made)>> = const { RefCell::new(Vec::new()) };
    /// What happens while a tally first decides.
    static MEANWHILE: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

/// How often a `Tallied` was encoded, and decoded, since this was last asked.
fn counted() -> (usize, usize) {
    (ENCODED.take(), DECODED.take())
}

impl DomainMessage for Tally {
    type Wire = wire::Tally;

    fn to_wire(&self) -> wire::Tally {
        assert_ne!(self.by, NOT_SENT, "it cannot be encoded");
        SENT.with_borrow_mut(|sent| sent.encoded += 1);
        let root = Some(self.root.clone());
        wire::Tally { by: self.by, root }
    }

    fn from_wire(wire: wire::Tally) -> Result<Self, WireError> {
        SENT.with_borrow_mut(|sent| sent.decoded += 1);
        Ok(Tally {
            by: wire.by,
            root: wire.root.unwrap_or_default(),
            made: Made::Decoded,
        })
    }

    fn its_root(&self) -> Option<(&'static str, Uuid)> {
        Some((Tallies::NAME, self.root.clone()))
    }
}

impl DomainMessage for Full {
    type Wire = wire::Full;

    fn to_wire(&self) -> wire::Full {
        SENT.with_borrow_mut(|sent| sent.encoded += 1);
        wire::Full {}
    }

    fn from_wire(_: wire::Full) -> Result<Self, WireError> {
        SENT.with_borrow_mut(|sent| sent.decoded += 1);
        let made = Made::Decoded;
        Ok(Full { made })
    }
}

impl DomainMessage for Tallied {
    type Wire = wire::Tallied;

    fn to_wire(&self) -> wire::Tallied {
        assert_ne!(self.by, NOT_WRITTEN, "it cannot be encoded");
        ENCODED.set(ENCODED.get() + 1);
        wire::Tallied { by: self.by }
    }

    fn from_wire(wire: wire::Tallied) -> Result<Self, WireError> {
        DECODED.set(DECODED.get() + 1);
        Ok(Tallied {
            by: wire.by,
            made: Made::Decoded,
        })
    }
}

#[derive(Clone, Debug)]
enum TallyCommand {
    Tally(Tally),
}

impl Payload for TallyCommand {
    fn into_any(self) -> Any {
        let TallyCommand::Tally(command) = self;
        markup::pack_message(command)
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        match markup::decode_message::<Tally>(any)? {
            Some(command) => Ok(TallyCommand::Tally(Arc::unwrap_or_clone(command))),
            None => Err(PayloadError::UnknownType {
                type_url: any.type_url.clone(),
            }),
        }
    }

    fn type_urls() -> Vec<String> {
        vec![markup::type_url_of::<Tally>()]
    }
}

#[derive(Clone, Debug)]
enum TallyEvent {
    Tallied(Tallied),
}

impl From<Tallied> for TallyEvent {
    fn from(event: Tallied) -> Self {
        TallyEvent::Tallied(event)
    }
}

impl Payload for TallyEvent {
    fn into_any(self) -> Any {
        let TallyEvent::Tallied(event) = self;
        markup::pack_message(event)
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        match markup::decode_message::<Tallied>(any)? {
            Some(event) => Ok(TallyEvent::Tallied(Arc::unwrap_or_clone(event))),
            None => Err(PayloadError::UnknownType {
                type_url: any.type_url.clone(),
            }),
        }
    }

    fn type_urls() -> Vec<String> {
        vec![markup::type_url_of::<Tallied>()]
    }
}

/// A running tally: each `Tally` answered with one `Tallied`, made here.
#[derive(Clone, Debug, Default)]
struct Tallies;

impl Tallies {
    fn tally(&self, command: &Tally, _: &Context) -> Result<Tallied, Failed<TypedRefusal>> {
        GIVEN.with_borrow_mut(|given| given.push((command.by, command.made)));
        if let Some(meanwhile) = MEANWHILE.take() {
            meanwhile();
        }
        if command.by == TOO_MANY {
            let made = Made::BySender;
            return Err(Failed::rejected(TypedRefusal::of(Full { made })));
        }
        Ok(Tallied {
            by: command.by,
            made: Made::BySender,
        })
    }

    fn descriptor() -> ComponentDescriptor {
        ComponentDescriptor {
            name: Tallies::NAME.to_string(),
            rules_version: "v1".to_string(),
            kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
                aggregate: Tallies::NAME.to_string(),
                state: Some(markup::state_descriptor::<wire::TallyState>()),
                commands: vec![CommandDescriptor {
                    type_name: TypeName::of::<wire::Tally>().full_name(),
                    emits: vec![TypeName::of::<wire::Tallied>().full_name()],
                    refuses: vec![TypeName::of::<wire::Full>().full_name()],
                    root: Some(RootField {
                        number: 2,
                        kind: RootKind::Uuid.into(),
                    }),
                    ..CommandDescriptor::default()
                }],
                ..AggregateDescriptor::default()
            })),
        }
    }
}

impl State for Tallies {
    type Anchor = wire::TallyState;
}

impl Aggregate for Tallies {
    type State = Self;
    type Command = TallyCommand;
    type Fact = Infallible;
    type Event = TallyEvent;
    type Rejection = markup::TypedRefusal;

    const NAME: &'static str = "tally";

    fn apply(_: &mut Self, _: &TallyEvent, _: &crate::PageContext<'_>) {}
}

impl Routed for Tallies {
    fn route(table: AggregateDispatch<Tallies>) -> AggregateDispatch<Tallies> {
        table.on_command(
            &TypeName::of::<wire::Tally>().full_name(),
            |any, state, cctx| {
                markup::run_command::<Tallies, Tally, _, _>(any, state, cctx, Tallies::tally)
            },
        )
    }
}

impl Decides<Tally> for Tallies {}

/// What a handler was handed: each `Tallied`'s amount, and where its value
/// came from.
type Seen = Arc<Mutex<Vec<(i64, Made)>>>;

fn note(seen: &Seen, event: &Received<'_>) -> Result<(), Bug> {
    let read = event.read::<Tallied>().map_err(|e| {
        use crate::markup::IntoBug as _;
        coded_diagnostic::Report::of(&e).into_bug()
    })?;
    if let Some(tallied) = read {
        seen.lock().unwrap().push((tallied.by, tallied.made));
    }
    Ok(())
}

/// A policy that notes every event it is handed, and sends nothing.
struct Noting(Seen);

impl Policy for Noting {
    type Sources = Tallies;
    fn on_event(
        &self,
        event: &Received<'_>,
        _: &PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, Bug> {
        note(&self.0, event)?;
        Ok(None)
    }
}

/// A projector that notes every event it is handed.
struct Watching(Seen);

impl AsyncProjector for Watching {
    fn project<'a>(
        &'a mut self,
        event: &'a Received<'a>,
        _: &'a ProjectionContext,
    ) -> Option<Projecting<'a>> {
        let noted = note(&self.0, event);
        Some(Box::pin(std::future::ready(noted)))
    }
}

fn policy_descriptor(name: &str) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        rules_version: "v1".to_string(),
        kind: Some(component_descriptor::Kind::Policy(PolicyDescriptor {
            input_aggregates: vec![Tallies::NAME.to_string()],
            sends: Vec::new(),
            shared_facts: Vec::new(),
        })),
    }
}

fn projector_descriptor(name: &str) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        rules_version: "v1".to_string(),
        kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
            input_aggregates: vec![Tallies::NAME.to_string()],
            state: None,
        })),
    }
}

/// `Tally { by }` for the tally at `root`, made by its sender.
fn command(by: i64, root: Uuid) -> Tally {
    let made = Made::BySender;
    Tally { by, root, made }
}

/// The one root.
fn root() -> Uuid {
    Uuid::from_bytes([0x5a; 16])
}

/// The tally at the one root, `Tally { by }` sent to it as command `n`.
fn tally(by: i64, n: u8) -> (CommandBook, Sampled) {
    let payload = markup::pack_message(command(by, root()));
    sent(Tallies::NAME, payload, n)
}

/// `payload` sent to the `aggregate` at the one root as command `n`.
fn sent(aggregate: &str, payload: Any, n: u8) -> (CommandBook, Sampled) {
    let book = CommandBook {
        cover: Some(Cover {
            aggregate: aggregate.to_string(),
            root: Some(root()),
            edition: None,
        }),
        page: Some(CommandPage {
            payload: Some(payload),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            ..CommandPage::default()
        }),
    };
    let sampled = Sampled {
        now: Timestamp {
            seconds: i64::from(n),
            nanos: 0,
        },
        command_id: Uuid::from_bytes([n; 16]),
    };
    (book, sampled)
}

/// `book` handled by `registry`'s kernel over `store`, accepted.
fn handle(registry: &Arc<Registry>, store: &MemoryStore, (book, sampled): (CommandBook, Sampled)) {
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let handled = runtime.block_on(kernel.handle::<Tallies, _>(store, book, &sampled));
    assert!(
        matches!(handled, Ok(Answer::Accepted(Handled::Applied(_)))),
        "{handled:?}"
    );
}

/// The tally alone: nothing handed its events.
fn tally_alone() -> Registry {
    let mut registry = Registry::new();
    registry
        .aggregate(Tallies::descriptor(), Tallies::default)
        .expect("the tally registers");
    registry
}

/// The tally, a policy and a projector on its events, each noting
/// what it is handed into its own list.
fn tally_handled(seen: [&Seen; 2]) -> Registry {
    let mut registry = tally_alone();
    registry
        .policy(policy_descriptor("tally-one"), Noting(Arc::clone(seen[0])))
        .expect("the policy registers");
    registry
        .projector(
            projector_descriptor("tally-view"),
            Watching(Arc::clone(seen[1])),
        )
        .expect("the projector registers");
    registry
}

/// A projector that notes its events, and whose first call fails, as
/// one that may pass.
struct FailsOnce(Watching, bool);

impl AsyncProjector for FailsOnce {
    fn project<'a>(
        &'a mut self,
        event: &'a Received<'a>,
        ctx: &'a ProjectionContext,
    ) -> Option<Projecting<'a>> {
        let noted = self.0.project(event, ctx);
        if std::mem::replace(&mut self.1, true) {
            return noted;
        }
        let away = Bug::retryable(markup::RetryableStatus::Unavailable, "AWAY", []);
        Some(Box::pin(std::future::ready(Err(away))))
    }
}

/// Why: an event that fails is tried again from what was read of it, so a retry
/// costs no decode. Three handlers that each read it decode it three times:
/// nothing keeps an object for the next reading.
#[test]
fn an_event_is_decoded_once_a_reading_however_often_it_is_tried() {
    let seen: [Seen; 3] = Default::default();
    let mut registry = tally_handled([&seen[0], &seen[1]]);
    let fails = FailsOnce(Watching(Arc::clone(&seen[2])), false);
    registry
        .projector(projector_descriptor("tally-fails"), fails)
        .expect("the projector registers");
    let store = MemoryStore::default();
    handle(&Arc::new(registry), &store, tally(3, 1));
    let once = [(3, Made::Decoded)];
    let twice = [(3, Made::Decoded), (3, Made::Decoded)];
    assert_eq!(*seen[0].lock().unwrap(), once);
    assert_eq!(*seen[1].lock().unwrap(), once);
    assert_eq!(*seen[2].lock().unwrap(), twice, "tried again");
    assert_eq!(counted(), (1, 3), "encoded for the store");
}

/// A SIMPLE call's resend is a DUPLICATE whose named projector, still
/// behind the command's events (the first call was not SIMPLE, and no
/// handler ran), is handed them read back from the store, as any event it
/// missed is, decoded once.
#[test]
fn a_resends_named_projector_behind_the_events_is_handed_them_from_the_store() {
    let store = MemoryStore::default();
    let seen = Seen::default();
    let mut registry = tally_alone();
    registry
        .projector(
            projector_descriptor("tally-view"),
            Watching(Arc::clone(&seen)),
        )
        .expect("the projector registers");
    let registry = Arc::new(registry);
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let attended = crate::testing::Attended::new(kernel.clone());
    let names = ["tally-view".to_string()];
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let sampled_at = |n: i64| {
        let (book, sampled) = tally(3, 1);
        let now = Timestamp {
            seconds: n,
            nanos: 0,
        };
        (book, Sampled { now, ..sampled })
    };
    let (book, sampled) = sampled_at(1);
    let handled = runtime.block_on(kernel.handle_any(&store, book, &sampled));
    assert!(matches!(handled, Ok(Answer::Accepted(_))), "{handled:?}");
    assert_eq!(
        *seen.lock().unwrap(),
        [] as [(i64, Made); 0],
        "no projector run by the call"
    );
    let (book, sampled) = sampled_at(2);
    let handled = runtime.block_on(attended.handle_sync(&store, book, &names, &sampled));
    assert!(matches!(handled, Ok(Answer::Accepted(_))), "{handled:?}");
    assert_eq!(
        *seen.lock().unwrap(),
        [(3, Made::Decoded)],
        "handed as read back"
    );
    assert_eq!(counted(), (1, 1));
}

/// The tally written by hand on its service, with no router: it answers every
/// command with one `Tallied`, made here, that cannot be encoded.
struct ByHand;

impl CommandHandlerService for ByHand {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        let event = markup::pack_message(Tallied {
            by: NOT_WRITTEN,
            made: Made::BySender,
        });
        let accepted = cpb::Accepted {
            events: vec![event],
            state: None,
        };
        Box::pin(std::future::ready(Ok(cpb::HandleResponse {
            answer: Some(cpb::handle_response::Answer::Accepted(accepted)),
            rules_version: "v1".to_string(),
        })))
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        unreachable!("a tally takes no fact")
    }
}

/// Why: an event is encoded when its bytes are first read, which is the store's
/// write. A panic there is the handler's crash all the same, answered as one,
/// with nothing stored, and never unwinds into the store.
#[test]
fn an_event_that_cannot_be_encoded_is_its_handlers_crash() {
    let mut by_hand = Registry::new();
    by_hand
        .command_handler(Tallies::NAME, ByHand, Tallies::descriptor())
        .expect("the tally registers");
    for registry in [tally_alone(), by_hand] {
        let store = MemoryStore::default();
        let kernel = Kernel::new(Settings::new(Arc::new(registry)));
        let (book, sampled) = tally(NOT_WRITTEN, 1);
        let stream = book.cover.clone().expect("a stream");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime");
        let failed = runtime.block_on(kernel.handle_any(&store, book, &sampled));
        let failed = failed.expect_err("crashed");
        let Failure::Kernel(KernelError::Router(crash)) = failed else {
            panic!("the handler's: {failed:?}");
        };
        assert_eq!(crash.args["cause"], "ANGZARR_REASON_HANDLER_PANICKED");
        assert_eq!(crate::toys::pages(&store, &stream), []);
    }
}

// ------------------------------------------------- what is sent, handed over

/// What was done to the messages sent, and what the tallies were given, since
/// this was last asked.
fn sent_and_given() -> (Sent, Vec<(i64, Made)>) {
    (SENT.take(), GIVEN.take())
}

/// What `registry`'s kernel answers `book`, over `store`.
fn answered(
    registry: Registry,
    store: &MemoryStore,
    (book, sampled): (CommandBook, Sampled),
) -> Result<Answer, Failure<Infallible>> {
    let kernel = Kernel::new(Settings::new(Arc::new(registry)));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    runtime.block_on(kernel.handle_any(store, book, &sampled))
}

/// Why: a program that sends its own aggregate a command pays for no bytes: the
/// check that the command is on the stream which its root field names reads the
/// object.
#[test]
fn a_command_from_the_program_itself_is_handed_over() {
    let answer = answered(tally_alone(), &MemoryStore::default(), tally(3, 1));
    assert!(matches!(answer, Ok(Answer::Accepted(_))), "{answer:?}");
    assert_eq!(sent_and_given(), (HANDED_OVER, vec![(3, Made::BySender)]));
}

/// Why: a command for one stream that is sent to another is refused in the same
/// words whether it came as an object or as bytes.
#[test]
fn an_object_on_another_stream_than_its_own_is_refused_as_its_bytes_are() {
    let object = markup::pack_message(command(3, Uuid::from_bytes([0x5b; 16])));
    let bytes = Any {
        type_url: object.type_url.clone(),
        value: object.value.to_vec().into(),
    };
    let refused = [object, bytes].map(|payload| {
        let book = sent(Tallies::NAME, payload, 1);
        match answered(tally_alone(), &MemoryStore::default(), book) {
            Err(Failure::Kernel(KernelError::Router(refused))) => refused,
            other => panic!("not refused: {other:?}"),
        }
    });
    assert_eq!(refused[0].key, "ANGZARR_REASON_NOT_ITS_STREAM");
    assert_eq!(refused[0], refused[1]);
    assert_eq!(GIVEN.take(), []);
}

/// Why: a decision that lost the race for its stream is made again, of the
/// command as it was sent. The other write lands while the first decision is
/// being made.
#[test]
fn a_command_decided_again_after_a_lost_race_is_the_same_object() {
    let store = MemoryStore::default();
    let other = store.clone();
    MEANWHILE.set(Some(Box::new(move || {
        let kernel = Kernel::new(Settings::new(Arc::new(tally_alone())));
        let (book, sampled) = tally(4, 2);
        let mut other = std::pin::pin!(kernel.handle_any(&other, book, &sampled));
        let mut now = std::task::Context::from_waker(std::task::Waker::noop());
        let won = std::future::Future::poll(other.as_mut(), &mut now);
        assert!(won.is_ready(), "a memory store never waits");
    })));
    let answer = answered(tally_alone(), &store, tally(3, 1));
    assert!(matches!(answer, Ok(Answer::Accepted(_))), "{answer:?}");
    let again = [3, 4, 3].map(|by| (by, Made::BySender)).to_vec();
    assert_eq!(sent_and_given(), (HANDED_OVER, again));
}

/// Why: a caller in the program is given the refusal that the aggregate made.
#[test]
fn a_refusal_reaches_a_caller_in_the_program_as_the_object_it_is() {
    let answer = answered(tally_alone(), &MemoryStore::default(), tally(TOO_MANY, 1));
    let Ok(Answer::Refused(refused)) = answer else {
        panic!("refused: {answer:?}");
    };
    let full = refused.refusal::<Full>().expect("a Full");
    assert_eq!(full.made, Made::BySender);
    assert_eq!(SENT.take(), HANDED_OVER);
}

/// Why: a hand-written aggregate gives its own value beside the refusal that it
/// travels as, and nothing checks that the two say the same. What travels is
/// the refusal, so every reader of it is given what its bytes say, in this
/// process as in another; the value is for whoever asks for it by name.
#[test]
fn a_refusal_paired_with_another_value_reads_as_its_own_bytes() {
    let (value, travels) = (command(3, root()), command(4, root()));
    let refused = crate::rejection(value.clone(), markup::pack_message(travels));
    let angzarr_router::error::HandlerError::Refused(refusal) = refused else {
        panic!("a refusal: {refused:?}");
    };
    let refused = crate::Rejected::of(refusal.into_packed());
    let read = refused.refusal::<Tally>().expect("a Tally");
    assert_eq!((read.by, read.made), (4, Made::Decoded));
    assert_eq!(refused.rejection::<Tally>(), Some(&value));
}

/// The stream that a policy sends its command to.
fn next_root() -> Uuid {
    Uuid::from_bytes([0x5b; 16])
}

/// A policy that answers the one root's event with [`TOO_MANY`] for the next
/// one, and notes the command and the refusal that come back.
struct Sending(Seen);

impl Policy for Sending {
    type Sources = Tallies;

    fn on_event(
        &self,
        _: &Received<'_>,
        _: &PolicyContext,
    ) -> Result<Option<Vec<cpb::Output>>, Bug> {
        let command = command(TOO_MANY, next_root());
        let sent = Commands::<Tallies>::none().to(next_root(), command);
        Ok(Some(sent.into_outputs()))
    }

    fn on_refused(&self, refused: &Refused) -> Result<Option<Any>, Bug> {
        let command = refused.command::<Tally>().expect("the command");
        let full = refused.refusal::<Full>().expect("the refusal");
        let mut seen = self.0.lock().unwrap();
        seen.extend([(command.by, command.made), (0, full.made)]);
        Ok(None)
    }
}

fn sending(registry: &mut Registry, seen: &Seen) {
    let mut descriptor = policy_descriptor("tally-next");
    if let Some(component_descriptor::Kind::Policy(policy)) = &mut descriptor.kind {
        policy.sends = vec![TypeName::of::<wire::Tally>().full_name()];
    }
    registry
        .policy(descriptor, Sending(Arc::clone(seen)))
        .expect("the policy registers");
}

/// Why: a policy is told of a refusal with the command that it sent and the
/// refusal that the aggregate made, both as they are.
#[test]
fn a_refused_command_comes_back_to_its_policy_as_the_object_it_is() {
    let seen = Seen::default();
    let mut registry = tally_alone();
    sending(&mut registry, &seen);
    handle(&Arc::new(registry), &MemoryStore::default(), tally(3, 1));
    let back = [(TOO_MANY, Made::BySender), (0, Made::BySender)];
    assert_eq!(*seen.lock().unwrap(), back);
    let given = [3, TOO_MANY].map(|by| (by, Made::BySender)).to_vec();
    assert_eq!(sent_and_given(), (HANDED_OVER, given));
}

/// The coordinator of an aggregate in another process, reached as the generated
/// client reaches it: each command is encoded inside the call. It reads the
/// command there, and accepts it with no event. A connection's own part in this
/// is tested over one, in angzarr-embedded-host.
#[derive(Clone, Default)]
struct Far(Seen);

impl CommandHandlerCoordinatorService for Far {
    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<distributed::CommandResult, CodedError>> {
        let written = prost::Message::encode_to_vec(book);
        let read: CommandBook = prost::Message::decode(&written[..]).expect("it decodes");
        let payload = read.page.and_then(|page| page.payload).expect("a payload");
        let tally = markup::decode_message::<Tally>(&payload).expect("it decodes");
        let tally = tally.expect("a Tally");
        assert_eq!(tally.root, root());
        self.0.lock().unwrap().push((tally.by, tally.made));
        Box::pin(std::future::ready(Ok(Default::default())))
    }

    crate::toys::never_called! {
        record(crate::v1::ReferenceBook) -> distributed::Accepted,
        handle_sync(distributed::HandleSyncRequest) -> distributed::CommandSyncResult,
        record_sync(distributed::RecordSyncRequest) -> distributed::AcceptedSync,
    }
}

/// `registry` with its `far` aggregate at `far`.
fn with_far(mut registry: Registry, far: &Far) -> Registry {
    registry
        .remote("far", far.clone(), crate::toys::Elsewhere)
        .expect("it is routed");
    registry
}

/// Why: a sender does not know where its command is handled. In another process
/// it is written once, and says there what it says here.
#[test]
fn a_command_for_another_process_is_encoded_once() {
    let far = Far::default();
    let payload = markup::pack_message(command(3, root()));
    let registry = with_far(tally_alone(), &far);
    let answer = answered(registry, &MemoryStore::default(), sent("far", payload, 1));
    assert!(matches!(answer, Ok(Answer::Accepted(_))), "{answer:?}");
    assert_eq!(*far.0.lock().unwrap(), [(3, Made::Decoded)]);
    let once = Sent {
        encoded: 1,
        decoded: 1,
        copied: 0,
    };
    assert_eq!(SENT.take(), once);
}

/// Why: a command for another process is encoded as it leaves. One that cannot
/// be is answered as a crash of the call, and unwinds into no caller.
#[test]
fn a_command_for_another_process_that_cannot_be_encoded_is_a_crash() {
    let far = Far::default();
    let payload = markup::pack_message(command(NOT_SENT, root()));
    let registry = with_far(tally_alone(), &far);
    let failed = answered(registry, &MemoryStore::default(), sent("far", payload, 1));
    let failed = failed.expect_err("crashed");
    let Failure::Kernel(KernelError::Router(crash)) = failed else {
        panic!("the call's: {failed:?}");
    };
    assert_eq!(crash.args["cause"], "ANGZARR_REASON_HANDLER_PANICKED");
    assert_eq!(*far.0.lock().unwrap(), []);
}

/// Why: a command of a type that is no longer handled is upcast before it is
/// decided, one that never was bytes too.
#[test]
fn an_old_command_from_the_program_itself_is_handed_over_as_the_new_one() {
    let mut registry = tally_alone();
    let (old, new) = (
        TypeName::of::<wire::OldTally>().full_name(),
        TypeName::of::<wire::Tally>().full_name(),
    );
    let upcaster = Upcaster::new("tally-upcaster", Tallies::NAME).on_event(&old, &new, |any| {
        let old: wire::OldTally = prost::Message::decode(any.value.clone()).expect("an OldTally");
        let root = old.root.unwrap_or_default();
        Ok(markup::pack_message(command(3, root)))
    });
    registry
        .upcast_with(Tallies::NAME, upcaster)
        .expect("it registers");
    let old = wire::OldTally { root: Some(root()) };
    let payload = Any::from_msg(&old).expect("it encodes");
    let answer = answered(
        registry,
        &MemoryStore::default(),
        sent(Tallies::NAME, payload, 1),
    );
    assert!(matches!(answer, Ok(Answer::Accepted(_))), "{answer:?}");
    assert_eq!(sent_and_given(), (HANDED_OVER, vec![(3, Made::BySender)]));
}
