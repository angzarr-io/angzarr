//! An input whose type marks a `(root)` field lands on the stream that
//! field names, whoever sent it (angzarr-project decision 14.150;
//! `features/coordinator-contract/fact_flow.feature`): the component library,
//! which reads the message, derives the root (a string field's
//! `compute_root(the aggregate, the key)`, a UUID field's value), and
//! refuses an input addressed elsewhere INVALID_ARGUMENT
//! `ANGZARR_REASON_NOT_ITS_STREAM` before its author's code: one entity's
//! events recorded on another's stream are never undone. The kernel, which
//! reads no business message, passes the refusal on as it is answered.

use std::cell::Cell;
use std::convert::Infallible;
use std::sync::Arc;

use angzarr_proto::ids::compute_root;
use angzarr_router::aggregate::AggregateDispatch;
use angzarr_router::error::Code;

use crate::markup::{self, Bug, Context, DomainMessage, FactEmit, Failed, Named, Routed};
use crate::markup::{TypeName, TypedRefusal};
use crate::toys::prelude::*;
use crate::toys::{at, coded, command, fact, Edit as _};
use crate::v1::{
    component_descriptor, reason_args, AggregateDescriptor, AngzarrReason, CommandDescriptor,
    ComponentDescriptor, Cover, FactDescriptor, StateDescriptor, Uuid,
};
use crate::{Aggregate, Any, Failure, Kernel, Registry, Settings, State, WireError};

mod wire {
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct ReserveStock {
        #[prost(string, tag = "1")]
        pub sku: String,
        #[prost(int32, tag = "2")]
        pub quantity: i32,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct StockCounted {
        #[prost(int32, tag = "1")]
        pub count: i32,
        #[prost(message, optional, tag = "3")]
        pub bin: Option<crate::v1::Uuid>,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct State {}

    impl ::prost::Name for ReserveStock {
        const NAME: &'static str = "ReserveStock";
        const PACKAGE: &'static str = "toy.inventory.v1";
    }

    impl ::prost::Name for StockCounted {
        const NAME: &'static str = "StockCounted";
        const PACKAGE: &'static str = "toy.inventory.v1";
    }

    impl ::prost::Name for State {
        const NAME: &'static str = "State";
        const PACKAGE: &'static str = "toy.inventory.v1";
    }
}

const RESERVE_STOCK: &str = "toy.inventory.v1.ReserveStock";
const STOCK_COUNTED: &str = "toy.inventory.v1.StockCounted";

/// As angzarr-build generates it of `string sku = 1 [(root) = true]`.
#[derive(Clone, Debug)]
struct ReserveStock(wire::ReserveStock);

impl DomainMessage for ReserveStock {
    type Wire = wire::ReserveStock;

    fn to_wire(&self) -> wire::ReserveStock {
        self.0.clone()
    }

    fn from_wire(wire: wire::ReserveStock) -> Result<Self, WireError> {
        Ok(ReserveStock(wire))
    }

    fn its_root(&self) -> Option<Named> {
        Some(Named {
            key: self.0.sku.clone(),
            root: compute_root("inventory", &self.0.sku).ok(),
        })
    }
}

/// As angzarr-build generates it of `io.angzarr.v1.UUID bin = 3 [(root) = true]`.
#[derive(Clone, Debug)]
struct StockCounted(Uuid);

impl DomainMessage for StockCounted {
    type Wire = wire::StockCounted;

    fn to_wire(&self) -> wire::StockCounted {
        wire::StockCounted {
            count: 7,
            bin: Some(self.0.clone()),
        }
    }

    fn from_wire(wire: wire::StockCounted) -> Result<Self, WireError> {
        Ok(StockCounted(wire.bin.unwrap_or_default()))
    }

    fn its_root(&self) -> Option<Named> {
        Some(Named {
            key: self.0.to_string(),
            root: Some(self.0.clone()),
        })
    }
}

thread_local! {
    /// How many inputs the inventory's own code was given by this thread's test.
    static DELIVERED: Cell<usize> = const { Cell::new(0) };
}

/// `inventory`: every input answered with no event.
#[derive(Clone, Debug, Default)]
struct Inventory;

impl State for Inventory {
    type Anchor = wire::State;
}

impl Aggregate for Inventory {
    type State = Self;
    type Command = Infallible;
    type Fact = Infallible;
    type Event = Infallible;
    type Rejection = TypedRefusal;

    const NAME: &'static str = "inventory";

    fn apply(_: &mut Self, _: &Infallible, _: &crate::PageContext<'_>) {}
}

/// It records nothing: no message of it is one of its events.
impl From<ReserveStock> for Infallible {
    fn from(command: ReserveStock) -> Infallible {
        unreachable!("{command:?} is no event")
    }
}

impl Inventory {
    fn reserve(
        &self,
        _: &ReserveStock,
        _: &Context,
    ) -> Result<Option<ReserveStock>, Failed<TypedRefusal>> {
        DELIVERED.set(DELIVERED.get() + 1);
        Ok(None)
    }

    fn counted(&self, _: &StockCounted, _: &Context) -> Result<FactEmit<Self>, Bug> {
        DELIVERED.set(DELIVERED.get() + 1);
        Ok(FactEmit::of([]))
    }
}

impl Routed for Inventory {
    fn route(table: AggregateDispatch<Inventory>) -> AggregateDispatch<Inventory> {
        table
            .on_command(RESERVE_STOCK, |any, state, cctx| {
                markup::run_command::<Inventory, ReserveStock, _, _>(
                    any,
                    state,
                    cctx,
                    Inventory::reserve,
                )
            })
            .on_fact(STOCK_COUNTED, |any, state, cctx| {
                markup::run_fact::<Inventory, StockCounted>(any, state, cctx, Inventory::counted)
            })
    }
}

/// The inventory's description, which says nothing of its root fields: what a
/// coordinator does not read, it is not told.
fn descriptor() -> ComponentDescriptor {
    ComponentDescriptor {
        name: "inventory".to_string(),
        program_version: "inventory-1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: "inventory".to_string(),
            state: Some(StateDescriptor {
                type_name: TypeName::of::<wire::State>().full_name(),
            }),
            commands: vec![CommandDescriptor {
                type_name: RESERVE_STOCK.to_string(),
                ..CommandDescriptor::default()
            }],
            facts: vec![FactDescriptor {
                type_name: STOCK_COUNTED.to_string(),
                ..FactDescriptor::default()
            }],
            ..AggregateDescriptor::default()
        })),
    }
}

fn registered() -> Arc<Registry> {
    let mut registry = Registry::new();
    registry
        .aggregate(descriptor(), Inventory::default)
        .expect("the inventory registers");
    Arc::new(registry)
}

/// The inventory stream rooted at `root`.
fn stream(root: Uuid) -> Cover {
    Cover {
        aggregate: "inventory".to_string(),
        root: Some(root),
        edition: None,
    }
}

fn natural(key: &str) -> Uuid {
    compute_root("inventory", key).unwrap()
}

/// A ReserveStock of `sku`, as the wire carries it.
fn reserve_stock(sku: &str) -> Any {
    let command = wire::ReserveStock {
        sku: sku.to_string(),
        quantity: 5,
    };
    Any::from_msg(&command).expect("it encodes")
}

/// A StockCounted of `bin`, as the wire carries it.
fn stock_counted(bin: &Uuid) -> Any {
    let fact = StockCounted(bin.clone()).to_wire();
    Any::from_msg(&fact).expect("it encodes")
}

/// `failure` is INVALID_ARGUMENT NOT_ITS_STREAM naming `stream`, `input`
/// and `key`.
#[track_caller]
fn assert_not_its_stream<R: std::fmt::Debug>(
    failure: &Failure<R>,
    stream: &Cover,
    input: &str,
    key: &str,
) {
    let coded = coded(failure);
    assert_eq!(coded.key, AngzarrReason::NotItsStream.as_str_name());
    assert_eq!(coded.code, Code::InvalidArgument);
    let arg = |name: &str| coded.args.get(name).cloned().unwrap_or_default();
    assert_eq!(arg(reason_args::STREAM), crate::error::cover_text(stream));
    assert_eq!(arg(reason_args::INPUT_TYPE), input);
    assert_eq!(arg(reason_args::KEY), key);
}

/// Why (AGG-RECORD-002): a natural key can be a person's address. Its sender, who
/// wrote it, is answered with it; a log is read by others, and kept.
#[test]
fn the_key_that_a_message_holds_is_answered_and_not_logged() {
    let registry = registered();
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry));
    let to = stream(natural("SKU-7"));
    let book = command(to.clone(), reserve_stock("ann@example.com")).id(1);
    let (logged, when) = (crate::testing::Logged::new(), at(10));
    let handled = logged.during(kernel.handle_any(&store, book, when));
    let failure = handled.ready().expect_err("refused");
    assert_not_its_stream(&failure, &to, RESERVE_STOCK, "ann@example.com");
    let [line] = &logged.of(crate::log::COMMAND)[..] else {
        panic!("one line");
    };
    let reason = AngzarrReason::NotItsStream.as_str_name();
    let stream = crate::error::cover_text(&to);
    let error = format!("{reason} input_type={RESERVE_STOCK} stream={stream}");
    assert_eq!(line.field(crate::log::REASON), Some(reason));
    assert_eq!(line.field(crate::log::ERROR), Some(&*error));
}

/// C-1105: a command whose natural key names another stream is refused
/// before business code, nothing appended.
#[test]
fn a_command_sent_to_a_stream_its_key_does_not_name_is_not_its_stream() {
    let registry = registered();
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry));
    let to = stream(natural("SKU-7"));
    let book = command(to.clone(), reserve_stock("SKU-42")).id(1);
    let failure = kernel
        .handle_any(&store, book, at(10))
        .ready()
        .expect_err("refused");
    assert_not_its_stream(&failure, &to, RESERVE_STOCK, "SKU-42");
    assert_eq!(DELIVERED.get(), 0, "business code is not invoked");
    assert!(pages(&store, &to).is_empty(), "nothing is appended");
}

/// C-1105: an empty key is a key: its stream is not another key's.
#[test]
fn a_command_with_an_empty_key_is_not_another_keys_stream() {
    let registry = registered();
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry));
    let to = stream(natural("SKU-42"));
    let book = command(to.clone(), reserve_stock("")).id(1);
    let failure = kernel
        .handle_any(&store, book, at(10))
        .ready()
        .expect_err("refused");
    assert_not_its_stream(&failure, &to, RESERVE_STOCK, "");
    assert_eq!(DELIVERED.get(), 0);
}

/// C-1105: a fact whose UUID root field is not its stream's root is
/// refused too, a fact being no more free to land elsewhere.
#[test]
fn a_fact_sent_to_a_stream_its_uuid_field_does_not_name_is_not_its_stream() {
    let registry = registered();
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry));
    let bin = Uuid::from_bytes([0x70; 16]);
    let to = stream(Uuid::from_bytes([0x71; 16]));
    let book = fact(to.clone(), stock_counted(&bin), "count-1");
    let Err(failure) = kernel.record_any(&store, book, at(10)).ready() else {
        panic!("refused, not recorded");
    };
    assert_not_its_stream(&failure, &to, STOCK_COUNTED, &bin.to_string());
    assert_eq!(DELIVERED.get(), 0);
    assert!(pages(&store, &to).is_empty());
}

/// C-1106: an input addressed to the stream its root field names is
/// handled as any input.
#[test]
fn an_input_sent_to_the_stream_its_field_names_is_handled() {
    let registry = registered();
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry));
    let to = stream(natural("SKU-42"));
    let book = command(to.clone(), reserve_stock("SKU-42")).id(1);
    kernel
        .handle_any(&store, book, at(10))
        .ready()
        .expect("handled");
    let bin = Uuid::from_bytes([0x70; 16]);
    let binned = stream(bin.clone());
    let book = fact(binned.clone(), stock_counted(&bin), "count-1");
    let Ok(_) = kernel.record_any(&store, book, at(11)).ready() else {
        panic!("recorded");
    };
    assert_eq!(DELIVERED.get(), 2);
}
