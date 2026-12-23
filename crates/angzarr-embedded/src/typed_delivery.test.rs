//! Typed delivery: an event reaches the handlers in this process typed.
//! Every handler is fed by the bus (decision 14.171), which reads what a
//! call committed back from the store: each event is decoded once,
//! through the application's codec, however many handlers it reaches, and
//! never encoded again.
//!
//! Why: decoding every event once per handler is work the in-process
//! path never needs (owner's rulings on typed delivery). Each test proves
//! its claim twice: the event's domain value carries a field its wire
//! message does not, so a handler sees whether it was handed the value
//! made or a decoded copy; and the application's codec is counted.

use crate::Settings;
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{Codec, CodecError, Message};
use angzarr_proto::v1::{
    command_page, component_descriptor, AggregateDescriptor, ClientProvenance, CommandBook,
    CommandDescriptor, CommandPage, ComponentDescriptor, Cover, PolicyDescriptor,
    ProjectorDescriptor, Uuid,
};
use angzarr_proto::Any;
use angzarr_router::aggregate::AggregateDispatch;
use prost_types::Timestamp;

use crate::markup::{
    self, AsyncProjector, Bug, Context, Decides, DomainMessage, Failed, Policy, PolicyContext,
    Projecting, ProjectionContext, Received, Routed, TypeName, Unrefusable,
};
use crate::{
    Aggregate, Answer, Handled, Kernel, MessageCodec, Payload, PayloadError, Registry, Sampled,
    State, WireError,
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
        wire::Tallied { by: self.by }
    }

    fn from_wire(wire: wire::Tallied) -> Result<Self, WireError> {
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
    fn to_any(&self) -> Any {
        let TallyCommand::Tally(command) = self;
        markup::pack_message(command)
    }

    fn to_message(&self) -> Message {
        let TallyCommand::Tally(command) = self;
        markup::message_of(command)
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        match markup::decode_message::<Tally>(any)? {
            Some(command) => Ok(TallyCommand::Tally(command)),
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
    fn to_any(&self) -> Any {
        let TallyEvent::Tallied(event) = self;
        markup::pack_message(event)
    }

    fn to_message(&self) -> Message {
        let TallyEvent::Tallied(event) = self;
        markup::message_of(event)
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        match markup::decode_message::<Tallied>(any)? {
            Some(event) => Ok(TallyEvent::Tallied(event)),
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

/// What a handler was handed: each `Tallied`'s amount, where its value
/// came from, and whether it came typed (no decode in the handler).
type Seen = Arc<Mutex<Vec<(i64, Made, bool)>>>;

fn note(seen: &Seen, event: &Received<'_>) -> Result<(), Bug> {
    let typed = event.message().is_some();
    let read = event.read::<Tallied>().map_err(|e| {
        use crate::markup::IntoBug as _;
        coded_diagnostic::Report::of(&e).into_bug()
    })?;
    if let Some(tallied) = read {
        seen.lock().unwrap().push((tallied.by, tallied.made, typed));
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
            per_call: 0,
            sends: Vec::new(),
        })),
    }
}

fn projector_descriptor(name: &str) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        rules_version: "v1".to_string(),
        kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
            input_aggregates: vec![Tallies::NAME.to_string()],
            accepts_resequenced: false,
            keeps_position: false,
            per_call: 0,
        })),
    }
}

/// The application's codec, counting what goes through it.
#[derive(Clone, Default)]
struct Counted {
    decodes: Arc<AtomicUsize>,
    encodes: Arc<AtomicUsize>,
}

impl Counted {
    fn codec() -> MessageCodec {
        MessageCodec::new().message::<Tally>().message::<Tallied>()
    }

    fn decodes(&self) -> usize {
        self.decodes.load(Ordering::SeqCst)
    }

    fn encodes(&self) -> usize {
        self.encodes.load(Ordering::SeqCst)
    }
}

impl Codec for Counted {
    fn decode(&self, any: &Any) -> Result<Message, CodecError> {
        self.decodes.fetch_add(1, Ordering::SeqCst);
        Counted::codec().decode(any)
    }

    fn encode(&self, message: &Message) -> Result<Any, CodecError> {
        self.encodes.fetch_add(1, Ordering::SeqCst);
        Counted::codec().encode(message)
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
            payload: Some(markup::pack_message(&Tally { by })),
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

/// The tally, two policies and a projector on its events, each noting
/// what it is handed into its own list, read back through `codec`.
fn tally_handled(codec: &Counted, seen: [&Seen; 3]) -> Registry {
    let mut registry = tally_alone();
    registry
        .policy(policy_descriptor("tally-one"), Noting(Arc::clone(seen[0])))
        .expect("the first policy registers");
    registry
        .policy(policy_descriptor("tally-two"), Noting(Arc::clone(seen[1])))
        .expect("the second policy registers");
    registry
        .projector(
            projector_descriptor("tally-view"),
            Watching(Arc::clone(seen[2])),
        )
        .expect("the projector registers");
    registry.codec(codec.clone());
    registry
}

/// An event a call commits reaches every handler in this process typed,
/// read back by the bus: decoded once through the codec, whatever number
/// of handlers it reaches, and never encoded again.
#[test]
fn a_committed_event_reaches_the_handlers_typed_decoded_once() {
    let codec = Counted::default();
    let seen: [Seen; 3] = Default::default();
    let registry = Arc::new(tally_handled(&codec, [&seen[0], &seen[1], &seen[2]]));
    let store = MemoryStore::default();
    handle(&registry, &store, tally(3, 1));
    for (handler, seen) in ["tally-one", "tally-two", "tally-view"].iter().zip(&seen) {
        assert_eq!(
            *seen.lock().unwrap(),
            [(3, Made::Decoded, true)],
            "{handler} is handed the value, typed"
        );
    }
    assert_eq!((codec.decodes(), codec.encodes()), (1, 0));
}

/// Events read back from the store (committed before the handlers were
/// there, and the call's own) are decoded through the codec once each,
/// however many handlers they reach, and handed to each typed.
#[test]
fn events_read_back_from_the_store_are_decoded_once_each_not_once_per_handler() {
    let store = MemoryStore::default();
    let alone = Arc::new(tally_alone());
    handle(&alone, &store, tally(1, 1));
    handle(&alone, &store, tally(2, 2));

    let codec = Counted::default();
    let seen: [Seen; 3] = Default::default();
    let registry = Arc::new(tally_handled(&codec, [&seen[0], &seen[1], &seen[2]]));
    handle(&registry, &store, tally(3, 3));

    let expected = [
        (1, Made::Decoded, true),
        (2, Made::Decoded, true),
        (3, Made::Decoded, true),
    ];
    for (handler, seen) in ["tally-one", "tally-two", "tally-view"].iter().zip(&seen) {
        assert_eq!(*seen.lock().unwrap(), expected, "{handler}");
    }
    assert_eq!(
        codec.decodes(),
        3,
        "once per event read back, not per handler"
    );
    assert_eq!(codec.encodes(), 0);
}

/// Without a codec, an event read back is handed as bytes, and the
/// handler that reads it decodes it: what a registry the host gave no
/// codec does.
#[test]
fn without_a_codec_an_event_read_back_is_handed_as_bytes_the_handler_decodes() {
    let store = MemoryStore::default();
    handle(&Arc::new(tally_alone()), &store, tally(1, 1));

    let seen: Seen = Seen::default();
    let mut registry = tally_alone();
    registry
        .policy(policy_descriptor("tally-one"), Noting(Arc::clone(&seen)))
        .expect("the policy registers");
    let registry = Arc::new(registry);
    handle(&registry, &store, tally(2, 2));
    assert_eq!(
        *seen.lock().unwrap(),
        [(1, Made::Decoded, false), (2, Made::Decoded, false)]
    );
}

/// A timer that fires as soon as the runtime has run everything else:
/// the bus's own waits end at once.
struct Soon;

impl crate::Time for Soon {
    fn sleep(
        &self,
        _: std::time::Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(tokio::task::yield_now())
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::EPOCH
    }
}

/// Events the bus hands its subscriptions from the store are decoded once
/// each through the application's codec, inside the store's reader,
/// whatever number of subscriptions reads them, and each subscription's
/// handler is handed the value: none decodes it.
#[test]
fn events_the_bus_hands_every_subscription_are_decoded_once_and_handed_typed() {
    use angzarr_bus::Bus as _;

    let store = MemoryStore::default();
    let alone = Arc::new(tally_alone());
    handle(&alone, &store, tally(1, 1));
    handle(&alone, &store, tally(2, 2));
    let codec = Counted::default();
    let mut registry = tally_alone();
    registry.codec(codec.clone());
    let registry = Arc::new(registry);
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let seen: [Seen; 2] = Default::default();
    let names = ["tally-one-view", "tally-two-view"];
    let scope = angzarr_bus::Scope::aggregate(Tallies::NAME);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        let host = crate::Host::new(
            &store,
            &kernel,
            &Soon,
            std::time::Duration::from_secs(3600),
            angzarr_bus::Following::FullScan,
        );
        let mut bus = crate::Bus::new(host.pushed_by(&store));
        for (name, seen) in names.iter().zip(&seen) {
            let watching = markup::Projected::new(Watching(Arc::clone(seen)));
            let projector = crate::Projector::new(*name, watching);
            let credit = angzarr_bus::Credit::new(std::num::NonZeroUsize::MIN);
            bus.subscribe(angzarr_bus::Subscription::projector(
                scope.clone(),
                credit,
                projector,
            ))
            .expect("subscribed");
        }
        let subscriptions: Vec<(&str, &angzarr_bus::Scope)> =
            names.iter().map(|name| (*name, &scope)).collect();
        let standing = bus.standing();
        let drained = angzarr_bus::contract::drain_to_heads(&store, &standing, &subscriptions);
        let (stop, mut watching) = drained.await.expect("the heads");
        let served = bus.serve(stop, move |report| watching(report));
        tokio::time::timeout(std::time::Duration::from_secs(20), served)
            .await
            .expect("drained in time")
            .expect("served");
    });
    for (name, seen) in names.iter().zip(&seen) {
        assert_eq!(
            *seen.lock().unwrap(),
            [(1, Made::Decoded, true), (2, Made::Decoded, true)],
            "{name} is handed each value, typed"
        );
    }
    assert_eq!(codec.decodes(), 2, "once per event, not per subscription");
    assert_eq!(
        codec.encodes(),
        0,
        "the bytes each subscription's request holds are the ones read, never encoded again"
    );
}

/// A SIMPLE call's resend is a DUPLICATE whose named projector, still
/// behind the command's events (the first call was not SIMPLE, and no
/// handler ran), is handed them read back from the store: decoded once
/// through the codec and handed typed, as any event read back is, never
/// left to the projector to decode.
#[test]
fn a_resends_named_projector_behind_the_events_is_handed_them_typed() {
    let store = MemoryStore::default();
    let codec = Counted::default();
    let seen = Seen::default();
    let mut registry = tally_alone();
    registry
        .projector(
            projector_descriptor("tally-view"),
            Watching(Arc::clone(&seen)),
        )
        .expect("the projector registers");
    registry.codec(codec.clone());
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
        [] as [(i64, Made, bool); 0],
        "no projector run by the call"
    );
    let (book, sampled) = sampled_at(2);
    let handled = runtime.block_on(attended.handle_sync(&store, book, &names, &sampled));
    assert!(matches!(handled, Ok(Answer::Accepted(_))), "{handled:?}");
    assert_eq!(
        *seen.lock().unwrap(),
        [(3, Made::Decoded, true)],
        "handed as read back, typed"
    );
    assert_eq!(codec.decodes(), 1);
}
