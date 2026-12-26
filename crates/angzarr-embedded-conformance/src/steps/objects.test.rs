//! application.feature's objects handed over inside one program (C-2109 to
//! C-2111), on an App over a file, its components written in Rust.
//!
//! What a message goes through is counted by the messages of this module
//! themselves: every encode of one goes through its `to_wire`, every decode
//! through its `from_wire`, every copy through its `Clone`. And each carries a
//! mark that is not on the wire, so a handler that is given a message rebuilt
//! from bytes is given none.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_router::aggregate::AggregateDispatch;
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::coded_diagnostic::Report;
use angzarr_embedded::markup::{
    self, AsyncProjector, Bug, Commands, Context, Decides, DomainMessage, FactEmit, Failed,
    Ingests, IntoBug as _, Policy, PolicyContext, Projecting, ProjectionContext, ReactorContext,
    Received, Routed, TypedRefusal,
};
use angzarr_embedded::v1::{
    component_descriptor::Kind, AggregateDescriptor, CommandDescriptor, ComponentDescriptor,
    FactDescriptor, PolicyDescriptor, ProjectorDescriptor, ReactorDescriptor,
};
use angzarr_embedded::{
    Aggregate, Answer, Any, CommandBookExt as _, Deadline, PageContext, Payload, PayloadError,
    Registry, State, WireError,
};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::policy::locked;
use crate::tests::world::{root, Coordinator};

/// What every message here is on the wire: whose scenario it is of, and which
/// one of its kind.
#[derive(Clone, PartialEq, ::prost::Message)]
pub(crate) struct Numbered {
    #[prost(uint64, tag = "1")]
    scenario: u64,
    #[prost(uint64, tag = "2")]
    number: u64,
}

/// How often one message was encoded, decoded and copied.
#[derive(Clone, Copy, Default, Debug, PartialEq)]
struct Counts {
    encoded: usize,
    decoded: usize,
    copied: usize,
}

/// A message by its scenario, its type's name and its number.
type Which = (u64, &'static str, u64);

/// Every count: a message rebuilt from bytes knows no scenario but by the
/// number that it carries.
static COUNTS: Mutex<BTreeMap<Which, Counts>> = Mutex::new(BTreeMap::new());

fn count(which: Which, one: fn(&mut Counts)) {
    one(locked(&COUNTS).entry(which).or_default());
}

/// A message type `$name` of the package `$package`: its wire form a
/// [`Numbered`], every encode, decode and copy counted.
macro_rules! message {
    ($name:ident, $package:literal) => {
        #[derive(Debug, PartialEq)]
        pub(crate) struct $name {
            of: Numbered,
            /// None for one rebuilt from bytes.
            made: Option<Mark>,
        }

        const _: () = {
            #[derive(Clone, PartialEq, ::prost::Message)]
            pub(crate) struct Wire {
                #[prost(message, optional, tag = "1")]
                of: Option<Numbered>,
            }

            impl ::prost::Name for Wire {
                const NAME: &'static str = stringify!($name);
                const PACKAGE: &'static str = $package;
            }

            impl $name {
                fn new(scenario: u64, number: u64) -> Self {
                    let made = Some(Mark::next());
                    let of = Numbered { scenario, number };
                    $name { of, made }
                }

                fn which(of: &Numbered) -> Which {
                    (of.scenario, stringify!($name), of.number)
                }

                fn full_name() -> String {
                    <Wire as ::prost::Name>::full_name()
                }
            }

            impl Clone for $name {
                fn clone(&self) -> Self {
                    count(Self::which(&self.of), |counts| counts.copied += 1);
                    let (of, made) = (self.of.clone(), self.made);
                    $name { of, made }
                }
            }

            impl DomainMessage for $name {
                type Wire = Wire;

                fn to_wire(&self) -> Wire {
                    count(Self::which(&self.of), |counts| counts.encoded += 1);
                    let of = Some(self.of.clone());
                    Wire { of }
                }

                fn from_wire(wire: Wire) -> Result<Self, WireError> {
                    let of = wire.of.unwrap_or_default();
                    count(Self::which(&of), |counts| counts.decoded += 1);
                    Ok($name { of, made: None })
                }
            }
        };
    };
}

/// Which object it is, of all that were made.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Mark(u64);

impl Mark {
    fn next() -> Mark {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Mark(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

message!(PlaceOrder, "orders.v1");
message!(AddItem, "orders.v1");
message!(OrderPlaced, "orders.v1");
message!(OrderClosed, "orders.v1");
message!(ReserveStock, "inventory.v1");
message!(RecordStockHoldRequest, "inventory.v1");
message!(StockReserved, "inventory.v1");

/// An aggregate's payload of one type.
macro_rules! payload {
    ($name:ident of $($message:ident),+) => {
        #[derive(Clone, Debug)]
        pub(crate) enum $name {
            $($message($message)),+
        }

        $(impl From<$message> for $name {
            fn from(message: $message) -> Self {
                $name::$message(message)
            }
        })+

        impl Payload for $name {
            fn into_any(self) -> Any {
                match self {
                    $($name::$message(message) => markup::pack_message(message)),+
                }
            }

            fn from_any(any: &Any) -> Result<Self, PayloadError> {
                $(if let Some(message) = markup::decode_message::<$message>(any)? {
                    return Ok($name::$message(Arc::unwrap_or_clone(message)));
                })+
                let type_url = any.type_url.clone();
                Err(PayloadError::UnknownType { type_url })
            }

            fn type_urls() -> Vec<String> {
                vec![$(markup::type_url_of::<$message>()),+]
            }
        }
    };
}

payload!(OrderCommand of PlaceOrder, AddItem);
payload!(OrderEvent of OrderPlaced);
payload!(StockCommand of ReserveStock);
payload!(StockFact of RecordStockHoldRequest);
payload!(StockEvent of StockReserved);

/// What each component was given and what it made, in order, by its name.
type Seen = Arc<Mutex<BTreeMap<String, Vec<Option<Mark>>>>>;

fn see(seen: &Seen, who: &str, mark: Option<Mark>) {
    locked(seen).entry(who.to_string()).or_default().push(mark);
}

/// The order aggregate: it places orders, and adds nothing to one.
#[derive(Clone, Default)]
pub(crate) struct Order {
    events: Vec<Option<Mark>>,
    seen: Seen,
}

/// An aggregate that offers no snapshot, so that each load replays it.
#[derive(Clone, PartialEq, ::prost::Message)]
pub(crate) struct NotKept {}

impl ::prost::Name for NotKept {
    const NAME: &'static str = "NotKept";
    const PACKAGE: &'static str = "objects.v1";
}

impl State for Order {
    type Anchor = NotKept;
}

impl Aggregate for Order {
    type State = Self;
    type Command = OrderCommand;
    type Fact = std::convert::Infallible;
    type Event = OrderEvent;
    type Rejection = TypedRefusal;
    const NAME: &'static str = "order";

    fn apply(state: &mut Self, OrderEvent::OrderPlaced(event): &OrderEvent, _: &PageContext<'_>) {
        state.events.push(event.made);
    }
}

impl Order {
    fn place(
        &self,
        command: &PlaceOrder,
        _: &Context,
    ) -> Result<OrderPlaced, Failed<TypedRefusal>> {
        let placed = OrderPlaced::new(command.of.scenario, command.of.number);
        see(&self.seen, "recorded", placed.made);
        Ok(placed)
    }

    /// Refused, on what it was built from.
    fn add(&self, command: &AddItem, _: &Context) -> Result<OrderPlaced, Failed<TypedRefusal>> {
        see(&self.seen, "asked to add", command.made);
        for event in &self.events {
            see(&self.seen, "folded", *event);
        }
        let closed = OrderClosed::new(command.of.scenario, command.of.number);
        Err(Failed::rejected(TypedRefusal::of(closed)))
    }
}

impl Routed for Order {
    fn route(table: AggregateDispatch<Order>) -> AggregateDispatch<Order> {
        table
            .on_command(&PlaceOrder::full_name(), |any, state, ctx| {
                markup::run_command::<Order, PlaceOrder, _, _>(any, state, ctx, Order::place)
            })
            .on_command(&AddItem::full_name(), |any, state, ctx| {
                markup::run_command::<Order, AddItem, _, _>(any, state, ctx, Order::add)
            })
    }
}

/// The inventory aggregate: it takes each order's stock as it is told.
#[derive(Clone, Default)]
pub(crate) struct Inventory(Seen);

impl State for Inventory {
    type Anchor = NotKept;
}

impl Aggregate for Inventory {
    type State = Self;
    type Command = StockCommand;
    type Fact = StockFact;
    type Event = StockEvent;
    type Rejection = TypedRefusal;
    const NAME: &'static str = "inventory";

    fn apply(_: &mut Self, _: &StockEvent, _: &PageContext<'_>) {}
}

impl Routed for Inventory {
    fn route(table: AggregateDispatch<Inventory>) -> AggregateDispatch<Inventory> {
        let reserve = |state: &Inventory, command: &ReserveStock, _: &Context| {
            see(&state.0, "inventory", command.made);
            let reserved = StockReserved::new(command.of.scenario, command.of.number);
            Ok::<_, Failed<TypedRefusal>>(reserved)
        };
        let request = |state: &Inventory, fact: &RecordStockHoldRequest, _: &Context| {
            see(&state.0, "inventory", fact.made);
            let reserved = StockReserved::new(fact.of.scenario, fact.of.number);
            Ok(FactEmit::of([markup::pack_message(reserved)]))
        };
        table
            .on_command(&ReserveStock::full_name(), move |any, state, ctx| {
                markup::run_command::<Inventory, ReserveStock, _, _>(any, state, ctx, reserve)
            })
            .on_fact(
                &RecordStockHoldRequest::full_name(),
                move |any, state, ctx| {
                    markup::run_fact::<Inventory, RecordStockHoldRequest>(any, state, ctx, request)
                },
            )
    }
}

impl Decides<ReserveStock> for Inventory {}
impl Ingests<RecordStockHoldRequest> for Inventory {}

/// What a policy or a reactor answers the order's event with.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Sends {
    Command,
    Fact,
    Nothing,
}

/// A policy or a reactor of a scenario.
#[derive(Clone)]
struct Sender {
    name: String,
    sends: Sends,
    scenario: u64,
    seen: Seen,
}

impl Sender {
    /// What it answers `event` with.
    fn answered(&self, event: &Received<'_>) -> Result<Commands<Inventory>, Bug> {
        let read = event.read::<OrderPlaced>();
        if let (true, Some(placed)) = (
            self.sends == Sends::Nothing,
            read.map_err(|error| Report::of(&error).into_bug())?,
        ) {
            see(&self.seen, &self.name, placed.made);
        }
        let (none, to) = (Commands::none(), root("stock"));
        Ok(match self.sends {
            Sends::Nothing => none,
            Sends::Command => {
                let reserve = ReserveStock::new(self.scenario, 1);
                see(&self.seen, "sent", reserve.made);
                none.to(to, reserve)
            }
            Sends::Fact => {
                let request = RecordStockHoldRequest::new(self.scenario, 1);
                see(&self.seen, "sent", request.made);
                none.fact(to, request)
            }
        })
    }

    fn sent(&self) -> Vec<String> {
        match self.sends {
            Sends::Command => vec![ReserveStock::full_name()],
            Sends::Fact => vec![RecordStockHoldRequest::full_name()],
            Sends::Nothing => Vec::new(),
        }
    }
}

impl Policy for Sender {
    type Sources = Order;

    fn on_event(
        &self,
        event: &Received<'_>,
        _: &PolicyContext,
    ) -> Result<Option<Vec<cpb::Output>>, Bug> {
        Ok(Some(self.answered(event)?.into_outputs()))
    }
}

/// [`Sender`], as a reactor.
struct Acting(Sender);

impl cpb::ReactorService for Acting {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactorTrigger,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        let answered = self.0.answered(&Received::from(request));
        let cause = ReactorContext::from(request).trigger().sequence;
        let outputs = answered.map(|sent| {
            let outputs = sent.into_outputs().into_iter();
            let of = |output| cpb::Output { cause, ..output };
            outputs.map(of).collect()
        });
        let answer = outputs.map(|outputs| cpb::ReactorResponse {
            outputs,
            state: None,
        });
        let answer = answer.map_err(|_| CodedError::panicked());
        Box::pin(std::future::ready(answer))
    }
}

/// A projector, noting each order placed.
struct Summary(String, Seen);

impl AsyncProjector for Summary {
    fn project<'a>(
        &'a mut self,
        event: &'a Received<'a>,
        _: &'a ProjectionContext,
    ) -> Option<Projecting<'a>> {
        let read = event.read::<OrderPlaced>().map(|placed| {
            if let Some(placed) = placed {
                see(&self.1, &self.0, placed.made);
            }
        });
        let read = read.map_err(|error| Report::of(&error));
        Some(markup::projecting(std::future::ready(read)))
    }
}

/// The Rust components of a scenario, and what they saw.
#[derive(Default)]
pub(crate) struct Objects {
    scenario: u64,
    order: bool,
    inventory: bool,
    policies: Vec<(String, Sends)>,
    reactors: Vec<(String, Sends)>,
    projectors: Vec<String>,
    seen: Seen,
}

fn component(name: &str, kind: Kind) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        rules_version: "v1".to_string(),
        kind: Some(kind),
    }
}

impl Objects {
    fn begin(w: &mut Coordinator) -> &mut Objects {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let objects = &mut w.apps.objects;
        objects.scenario = NEXT.fetch_add(1, Ordering::Relaxed);
        objects
    }

    /// Its components, in `registry`.
    pub(crate) fn register(&self, registry: &mut Registry) {
        if self.order {
            self.register_order(registry);
        }
        if self.inventory {
            self.register_inventory(registry);
        }
        let input_aggregates = vec!["order".to_string()];
        for (name, sends) in &self.policies {
            let sender = self.sender(name, *sends);
            let kind = Kind::Policy(PolicyDescriptor {
                input_aggregates: input_aggregates.clone(),
                sends: sender.sent(),
                shared_facts: Vec::new(),
            });
            let registered = registry.policy(component(name, kind), sender);
            registered.expect("the policy registers");
        }
        for (name, sends) in &self.reactors {
            let sender = self.sender(name, *sends);
            let kind = Kind::Reactor(ReactorDescriptor {
                input_aggregates: input_aggregates.clone(),
                sends: sender.sent(),
                idempotent: true,
                ..ReactorDescriptor::default()
            });
            let registered = registry.idempotent_reactor(component(name, kind), Acting(sender));
            registered.expect("the reactor registers");
        }
        for name in &self.projectors {
            let kind = Kind::Projector(ProjectorDescriptor {
                input_aggregates: input_aggregates.clone(),
                state: None,
            });
            let summary = Summary(name.clone(), Arc::clone(&self.seen));
            let registered = registry.projector(component(name, kind), summary);
            registered.expect("the projector registers");
        }
    }

    fn sender(&self, name: &str, sends: Sends) -> Sender {
        Sender {
            name: name.to_string(),
            sends,
            scenario: self.scenario,
            seen: Arc::clone(&self.seen),
        }
    }

    fn register_order(&self, registry: &mut Registry) {
        let command = |type_name, refuses| CommandDescriptor {
            type_name,
            refuses,
            emits: vec![OrderPlaced::full_name()],
            ..CommandDescriptor::default()
        };
        let kind = Kind::Aggregate(AggregateDescriptor {
            aggregate: Order::NAME.to_string(),
            commands: vec![
                command(PlaceOrder::full_name(), Vec::new()),
                command(AddItem::full_name(), vec![OrderClosed::full_name()]),
            ],
            ..AggregateDescriptor::default()
        });
        let seen = Arc::clone(&self.seen);
        let order = move || Order {
            events: Vec::new(),
            seen: Arc::clone(&seen),
        };
        let registered = registry.aggregate(component(Order::NAME, kind), order);
        registered.expect("the order aggregate registers");
    }

    fn register_inventory(&self, registry: &mut Registry) {
        let emits = vec![StockReserved::full_name()];
        let kind = Kind::Aggregate(AggregateDescriptor {
            aggregate: Inventory::NAME.to_string(),
            commands: vec![CommandDescriptor {
                type_name: ReserveStock::full_name(),
                emits: emits.clone(),
                ..CommandDescriptor::default()
            }],
            facts: vec![FactDescriptor {
                type_name: RecordStockHoldRequest::full_name(),
                emits,
                ..FactDescriptor::default()
            }],
            ..AggregateDescriptor::default()
        });
        let seen = Arc::clone(&self.seen);
        let inventory = move || Inventory(Arc::clone(&seen));
        let registered = registry.aggregate(component(Inventory::NAME, kind), inventory);
        registered.expect("the inventory aggregate registers");
    }

    /// Whether the order aggregate is the one of this module.
    pub(crate) fn has_the_order(&self) -> bool {
        self.order
    }

    /// How often its business logic was asked to add an item.
    pub(crate) fn asked_to_add(&self) -> usize {
        self.seen("asked to add").len()
    }

    /// The marks that `who` saw, in order.
    fn seen(&self, who: &str) -> Vec<Option<Mark>> {
        locked(&self.seen).get(who).cloned().unwrap_or_default()
    }

    /// The counts of this scenario's messages of the type `name`, by number.
    fn counts(&self, name: &str) -> Vec<Counts> {
        let counts = locked(&COUNTS);
        let of = counts
            .iter()
            .filter(|((scenario, of, _), _)| *scenario == self.scenario && *of == name);
        of.map(|(_, counts)| *counts).collect()
    }
}

/// The order aggregate is the one of this module, in place of the scripted one.
pub(crate) fn order_in_rust(w: &mut Coordinator) {
    w.absent.insert("order".to_string());
    Objects::begin(w).order = true;
}

/// `command` sent to order `order` of the Rust aggregate.
fn sent<'w, C: DomainMessage>(w: &'w mut Coordinator, order: &str, command: C) -> &'w Answer {
    let cover = w.cover("order", order);
    let (_, id) = w.next_sample();
    let book = angzarr_embedded::v1::CommandBook::command(cover, markup::pack_message(command))
        .with_id(id);
    w.sent_to_app(book.into());
    let (_, answer) = w.handled.last().expect("sent");
    answer.as_ref().expect("answered")
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^Rust components in one program: a (policy|reactor) "(\w+)" that answers with a (?:ReserveStock|RecordStockHoldRequest) (command|fact), and an "inventory" aggregate$"#,
        |w, c| {
            let objects = Objects::begin(w);
            objects.inventory = true;
            let sends = match c.text(2) {
                "fact" => Sends::Fact,
                _ => Sends::Command,
            };
            let senders = match c.text(0) {
                "policy" => &mut objects.policies,
                _ => &mut objects.reactors,
            };
            senders.push((c.arg(1), sends));
            done()
        },
    ),
    then(
        r#"^the business logic of "inventory" is given the very object that a (?:policy|reactor) "\w+" .+ answered with$"#,
        |w, _| {
            let objects = &w.apps.objects;
            let given = objects.seen("inventory");
            assert!(matches!(given[..], [Some(_)]), "{given:?}");
            assert_eq!(given, objects.seen("sent"));
            done()
        },
    ),
    then(
        r"^that (command|fact) was neither encoded nor decoded on its way$",
        |w, c| {
            let of = match c.text(0) {
                "fact" => "RecordStockHoldRequest",
                _ => "ReserveStock",
            };
            // Nor copied: none of the three was ever counted.
            assert_eq!(w.apps.objects.counts(of), []);
            done()
        },
    ),
    given(
        r#"^Rust components in one program: an "order" aggregate, a projector "(\w+)", a policy "(\w+)" and a reactor "(\w+)" that follow it$"#,
        |w, c| {
            w.absent.insert("order".to_string());
            let objects = Objects::begin(w);
            objects.order = true;
            objects.projectors.push(c.arg(0));
            objects.policies.push((c.arg(1), Sends::Nothing));
            objects.reactors.push((c.arg(2), Sends::Nothing));
            done()
        },
    ),
    when(
        r#"^the business logic of "order" answers a command with an OrderPlaced event$"#,
        |w, _| {
            let place = PlaceOrder::new(w.apps.objects.scenario, 1);
            let answer = sent(w, "order-1", place);
            assert!(matches!(answer, Answer::Accepted(_)), "{answer:?}");
            done()
        },
    ),
    then(
        r"^each of the three handlers is given that very OrderPlaced object$",
        |w, _| {
            let objects = &w.apps.objects;
            let recorded = objects.seen("recorded");
            assert!(matches!(recorded[..], [Some(_)]), "{recorded:?}");
            let reacting = objects.policies.iter().chain(&objects.reactors);
            let names = reacting.map(|(name, _)| name).chain(&objects.projectors);
            for name in names {
                assert_eq!(objects.seen(name), recorded, "{name}");
            }
            done()
        },
    ),
    then(
        r"^the event was encoded once, for the store, and never decoded$",
        |w, _| {
            let counts = w.apps.objects.counts("OrderPlaced");
            let went = |counts: &Counts| (counts.encoded, counts.decoded);
            assert_eq!(counts.iter().map(went).collect::<Vec<_>>(), [(1, 0)]);
            done()
        },
    ),
    given(
        r#"^a program of Rust components, started again after order "([\w-]+)" recorded three events$"#,
        |w, c| {
            order_in_rust(w);
            for number in 1..=3 {
                let place = PlaceOrder::new(w.apps.objects.scenario, number);
                let answer = sent(w, c.text(0), place);
                assert!(matches!(answer, Answer::Accepted(_)), "{answer:?}");
            }
            w.hosted().crash();
            let scenario = w.apps.objects.scenario;
            locked(&COUNTS).retain(|(of, _, _), _| *of != scenario);
            done()
        },
    ),
    when(
        r#"^a client sends order "([\w-]+)" an AddItem command, which its business logic refuses after being given all three$"#,
        |w, c| {
            let add = AddItem::new(w.apps.objects.scenario, 4);
            let answer = sent(w, c.text(0), add);
            assert!(matches!(answer, Answer::Refused(_)), "{answer:?}");
            assert_eq!(w.apps.objects.seen("folded").len(), 3);
            done()
        },
    ),
    when(
        r#"^a projector "(\w+)" that had handled none of them is given all three$"#,
        |w, c| {
            w.apps.objects.projectors.push(c.arg(0));
            w.started().caught_up(c.text(0));
            assert_eq!(w.apps.objects.seen(c.text(0)).len(), 3);
            done()
        },
    ),
    then(
        r"^each of the three events was decoded once, and none was encoded$",
        |w, _| {
            let counts = w.apps.objects.counts("OrderPlaced");
            let went = |counts: &Counts| (counts.encoded, counts.decoded);
            assert_eq!(counts.iter().map(went).collect::<Vec<_>>(), [(0, 1); 3]);
            done()
        },
    ),
];
