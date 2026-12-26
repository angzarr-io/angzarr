//! Typed delivery of events read back from the store: what one reading brings
//! is decoded once, and never encoded again.
//! [`Attended`](crate::testing::Attended) tells its handlers of a commit by the
//! stream's head alone, so here they read every event. That the object itself
//! is handed on is C-2110, on an App.
//!
//! Why: a second decode of what was read is work that the in-process path never
//! needs (the owner's rulings on typed delivery). Each test proves its claim
//! twice: the event's domain value carries a field its wire message does not,
//! so a handler sees whether it was handed the value made or a decoded copy; and
//! the message counts what is done to it.

use crate::Settings;
use std::cell::Cell;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use angzarr_ports::memory::MemoryStore;
use angzarr_ports::BoxFuture;
use angzarr_proto::v1::{
    command_page, component_descriptor, AggregateDescriptor, ClientProvenance, CommandBook,
    CommandDescriptor, CommandPage, ComponentDescriptor, Cover, PolicyDescriptor,
    ProjectorDescriptor, Uuid,
};
use angzarr_proto::Any;
use angzarr_router::aggregate::AggregateDispatch;
use angzarr_router::cpb::{self, CommandHandlerService};
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;
use prost_types::Timestamp;

use crate::markup::{
    self, AsyncProjector, Bug, Context, Decides, DomainMessage, Failed, Policy, PolicyContext,
    Projecting, ProjectionContext, Received, Routed, TypeName, Unrefusable,
};
use crate::{
    Aggregate, Answer, Failure, Handled, Kernel, KernelError, Payload, PayloadError, Registry,
    Sampled, State, WireError,
};

mod wire {
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Tally {
        #[prost(int64, tag = "1")]
        pub by: i64,
    }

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

    impl ::prost::Name for Tallied {
        const NAME: &'static str = "Tallied";
        const PACKAGE: &'static str = "toy.typed.v1";
    }

    impl ::prost::Name for TallyState {
        const NAME: &'static str = "TallyState";
        const PACKAGE: &'static str = "toy.typed.v1";
    }
}

/// Where a `Tallied` a handler holds came from: the aggregate's handler
/// (the value it made) or a decode. Not on the wire, so a decoded one
/// can only say [`Made::Decoded`].
#[derive(Clone, Copy, Debug, PartialEq)]
enum Made {
    ByItsHandler,
    Decoded,
}

#[derive(Clone, Debug, PartialEq)]
struct Tally {
    by: i64,
}

#[derive(Clone, Debug, PartialEq)]
struct Tallied {
    by: i64,
    made: Made,
}

/// The amount of a `Tallied` whose encoding panics.
const NOT_WRITTEN: i64 = 13;

thread_local! {
    /// How often a `Tallied` was encoded, and decoded, by the test on this
    /// thread: its runtime has no other.
    static ENCODED: Cell<usize> = const { Cell::new(0) };
    static DECODED: Cell<usize> = const { Cell::new(0) };
}

/// How often a `Tallied` was encoded, and decoded, since this was last asked.
fn counted() -> (usize, usize) {
    (ENCODED.take(), DECODED.take())
}

impl DomainMessage for Tally {
    type Wire = wire::Tally;

    fn to_wire(&self) -> wire::Tally {
        wire::Tally { by: self.by }
    }

    fn from_wire(wire: wire::Tally) -> Result<Self, WireError> {
        Ok(Tally { by: wire.by })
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
    fn tally(&self, command: Tally, _: &Context) -> Result<Tallied, Failed<Unrefusable>> {
        Ok(Tallied {
            by: command.by,
            made: Made::ByItsHandler,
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

/// The tally at the one root, `Tally { by }` sent to it as command `n`.
fn tally(by: i64, n: u8) -> (CommandBook, Sampled) {
    let book = CommandBook {
        cover: Some(Cover {
            aggregate: Tallies::NAME.to_string(),
            root: Some(Uuid::from_bytes([0x5a; 16])),
            edition: None,
        }),
        page: Some(CommandPage {
            payload: Some(markup::pack_message(Tally { by })),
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
            made: Made::ByItsHandler,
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
