//! An input whose type marks a `(root)` field lands on the stream that
//! field names, whoever sent it (angzarr-project decision 14.150;
//! `features/coordinator-contract/root_fields.feature`): the kernel,
//! business-blind, reads the field from the upcast payload by the number
//! its descriptor gives, derives the root (a string field's
//! `compute_root(the aggregate, the key)`, a UUID field's value), and
//! refuses an input addressed elsewhere INVALID_ARGUMENT
//! `ANGZARR_REASON_NOT_ITS_STREAM` before business code: one entity's
//! events recorded on another's stream are never undone.

use crate::Settings;
use std::sync::Arc;
use std::sync::Mutex;

use angzarr_proto::ids::compute_root;
use angzarr_router::cpb::CommandHandlerService;
use angzarr_router::cpb::{self, HandleRequest, HandleResponse, RecordRequest, RecordResponse};
use angzarr_router::error::{Code, CodedError};
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;

use crate::toys::prelude::*;
use crate::toys::{at, coded, command, fact, Edit};
use crate::v1::{
    component_descriptor, reason_args, AggregateDescriptor, AngzarrReason, CommandDescriptor,
    ComponentDescriptor, Cover, FactDescriptor, RootField, RootKind, StateDescriptor, Uuid,
};
use crate::{Any, Failure, Kernel, Registry};

const RESERVE_STOCK: &str = "toy.inventory.v1.ReserveStock";
const STOCK_COUNTED: &str = "toy.inventory.v1.StockCounted";
const STOCK_RESERVED: &str = "toy.inventory.v1.StockReserved";
const STOCK_RECORDED: &str = "toy.inventory.v1.StockRecorded";
const VERSION: &str = "inventory-1";

/// `inventory`, hand-written: every input answered with its one event.
struct Inventory {
    delivered: Mutex<usize>,
}

fn event(full_name: &str) -> Any {
    Any {
        type_url: format!("type.googleapis.com/{full_name}"),
        value: Default::default(),
    }
}

impl CommandHandlerService for &'static Inventory {
    fn handle<'a>(
        &'a self,
        _: &'a HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
        Box::pin(async move {
            *self.delivered.lock().unwrap() += 1;
            Ok(HandleResponse {
                answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![event(STOCK_RESERVED)],
                    state: None,
                })),
                rules_version: VERSION.to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        Box::pin(async move {
            *self.delivered.lock().unwrap() += 1;
            Ok(RecordResponse {
                accepted: Some(cpb::Accepted {
                    events: vec![event(STOCK_RECORDED)],
                    state: None,
                }),
                rules_version: VERSION.to_string(),
            })
        })
    }
}

/// The inventory's descriptor, as angzarr-build generates it of
/// `string sku = 1 [(root) = true]` on ReserveStock and
/// `io.angzarr.v1.UUID bin = 3 [(root) = true]` on StockCounted.
fn descriptor() -> ComponentDescriptor {
    ComponentDescriptor {
        name: "inventory".to_string(),
        rules_version: VERSION.to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: "inventory".to_string(),
            state: Some(StateDescriptor {
                type_name: "toy.inventory.v1.State".to_string(),
            }),
            commands: vec![CommandDescriptor {
                type_name: RESERVE_STOCK.to_string(),
                emits: vec![STOCK_RESERVED.to_string()],
                root: Some(RootField {
                    number: 1,
                    kind: RootKind::NaturalKey.into(),
                }),
                ..CommandDescriptor::default()
            }],
            facts: vec![FactDescriptor {
                type_name: STOCK_COUNTED.to_string(),
                emits: vec![STOCK_RECORDED.to_string()],
                root: Some(RootField {
                    number: 3,
                    kind: RootKind::Uuid.into(),
                }),
                id_parts: Vec::new(),
            }],
            ..AggregateDescriptor::default()
        })),
    }
}

fn registered() -> (&'static Inventory, Arc<Registry>) {
    let inventory: &'static Inventory = Box::leak(Box::new(Inventory {
        delivered: Mutex::new(0),
    }));
    let mut registry = Registry::new();
    registry
        .command_handler("inventory", inventory, descriptor())
        .unwrap();
    let registry = Arc::new(registry);
    (inventory, registry)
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

/// A ReserveStock whose `sku` (field 1) is `sku`, with a quantity (field
/// 2) after it, as the wire carries it.
fn reserve_stock(sku: &str) -> Any {
    let mut value = Vec::new();
    prost::encoding::string::encode(1, &sku.to_string(), &mut value);
    prost::encoding::int32::encode(2, &5, &mut value);
    Any {
        type_url: format!("type.googleapis.com/{RESERVE_STOCK}"),
        value: value.into(),
    }
}

/// A StockCounted whose `bin` (field 3) is `bin`.
fn stock_counted(bin: &Uuid) -> Any {
    let mut value = Vec::new();
    prost::encoding::int32::encode(1, &7, &mut value);
    prost::encoding::message::encode(3, bin, &mut value);
    Any {
        type_url: format!("type.googleapis.com/{STOCK_COUNTED}"),
        value: value.into(),
    }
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
    let (_, registry) = registered();
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry));
    let to = stream(natural("SKU-7"));
    let book = command(to.clone(), reserve_stock("ann@example.com")).id(1);
    let (logged, when) = (crate::testing::Logged::new(), at(10));
    let handled = logged.during(kernel.handle_any(&store, book, &when));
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
    let (inventory, registry) = registered();
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let to = stream(natural("SKU-7"));
    let book = command(to.clone(), reserve_stock("SKU-42")).id(1);
    let failure = kernel
        .handle_any(&store, book, &at(10))
        .ready()
        .expect_err("refused");
    assert_not_its_stream(&failure, &to, RESERVE_STOCK, "SKU-42");
    assert_eq!(
        *inventory.delivered.lock().unwrap(),
        0,
        "business code is not invoked"
    );
    assert!(pages(&store, &to).is_empty(), "nothing is appended");
}

/// C-1105: an empty key is a key: its stream is not another key's.
#[test]
fn a_command_with_an_empty_key_is_not_another_keys_stream() {
    let (inventory, registry) = registered();
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let to = stream(natural("SKU-42"));
    let book = command(to.clone(), reserve_stock("")).id(1);
    let failure = kernel
        .handle_any(&store, book, &at(10))
        .ready()
        .expect_err("refused");
    assert_not_its_stream(&failure, &to, RESERVE_STOCK, "");
    assert_eq!(*inventory.delivered.lock().unwrap(), 0);
}

/// C-1105: a fact whose UUID root field is not its stream's root is
/// refused too, a fact being no more free to land elsewhere.
#[test]
fn a_fact_sent_to_a_stream_its_uuid_field_does_not_name_is_not_its_stream() {
    let (inventory, registry) = registered();
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let bin = Uuid::from_bytes([0x70; 16]);
    let to = stream(Uuid::from_bytes([0x71; 16]));
    let book = fact(to.clone(), stock_counted(&bin), "count-1");
    let Err(failure) = kernel.record_any(&store, book, &at(10)).ready() else {
        panic!("refused, not recorded");
    };
    assert_not_its_stream(&failure, &to, STOCK_COUNTED, &bin.to_string());
    assert_eq!(*inventory.delivered.lock().unwrap(), 0);
    assert!(pages(&store, &to).is_empty());
}

/// C-1106: an input addressed to the stream its root field names is
/// handled as any input.
#[test]
fn an_input_sent_to_the_stream_its_field_names_is_handled() {
    let (inventory, registry) = registered();
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let to = stream(natural("SKU-42"));
    let book = command(to.clone(), reserve_stock("SKU-42")).id(1);
    kernel
        .handle_any(&store, book, &at(10))
        .ready()
        .expect("handled");
    let bin = Uuid::from_bytes([0x70; 16]);
    let binned = stream(bin.clone());
    let book = fact(binned.clone(), stock_counted(&bin), "count-1");
    let Ok(_) = kernel.record_any(&store, book, &at(11)).ready() else {
        panic!("recorded");
    };
    assert_eq!(*inventory.delivered.lock().unwrap(), 2);
    assert_eq!(pages(&store, &to).len(), 1);
    assert_eq!(pages(&store, &binned).len(), 1);
}
