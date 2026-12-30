//! A generated policy's [`Outputs`]: each output packed, in order, to the
//! root its type allows (decision 14.150): a rooted type's root derived
//! from its field, so it lands on the stream that field names, which is
//! what the kernel then holds it to; an unrooted type's the typed root its
//! sender gave. Facts travel as facts. The types here stand in for what
//! angzarr-codegen generates of a policy and its target's protos.

use angzarr_proto::ids::compute_root;
use angzarr_proto::v1::{Cover, Uuid};
use angzarr_router::cpb::output::Body;

use super::{
    sent, AggregateRoot, Continuation, Outputs, RootError, Rooted, Sendable, Sends, SharedFact,
    Unrooted, Unsendable,
};
use crate::markup::{DomainMessage, IntoBug as _};
use crate::wire::WireError;

mod wire {
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct ReserveStock {
        #[prost(string, tag = "1")]
        pub sku: String,
    }

    impl ::prost::Name for ReserveStock {
        const NAME: &'static str = "ReserveStock";
        const PACKAGE: &'static str = "toy.inventory.v1";
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct StockCounted {}

    impl ::prost::Name for StockCounted {
        const NAME: &'static str = "StockCounted";
        const PACKAGE: &'static str = "toy.inventory.v1";
    }
}

/// A command marking `string sku = 1 [(root) = true]`.
#[derive(Clone, Debug)]
struct ReserveStock {
    sku: String,
}

/// A fact marking no root field.
#[derive(Clone, Debug)]
struct StockCounted;

impl DomainMessage for ReserveStock {
    type Wire = wire::ReserveStock;

    fn to_wire(&self) -> wire::ReserveStock {
        wire::ReserveStock {
            sku: self.sku.clone(),
        }
    }

    fn from_wire(wire: wire::ReserveStock) -> Result<Self, WireError> {
        Ok(ReserveStock { sku: wire.sku })
    }
}

impl DomainMessage for StockCounted {
    type Wire = wire::StockCounted;

    fn to_wire(&self) -> wire::StockCounted {
        wire::StockCounted {}
    }

    fn from_wire(_: wire::StockCounted) -> Result<Self, WireError> {
        Ok(StockCounted)
    }
}

/// The inventory's root type.
struct InventoryRoot(Uuid);

impl AggregateRoot for InventoryRoot {
    type Event = crate::toys::AccountEvent;

    const AGGREGATE: &'static str = "inventory";

    fn of(uuid: Uuid) -> Self {
        InventoryRoot(uuid)
    }

    fn uuid(&self) -> &Uuid {
        &self.0
    }
}

impl Sendable for ReserveStock {
    const AGGREGATE: &'static str = "inventory";
    const FACT: bool = false;
}

impl Rooted for ReserveStock {
    fn root(&self) -> Result<Uuid, RootError> {
        super::natural_root::<Self>("inventory", "sku", &self.sku)
    }
}

impl Sendable for StockCounted {
    const AGGREGATE: &'static str = "inventory";
    const FACT: bool = true;
}

impl Unrooted for StockCounted {
    type Root = InventoryRoot;
}

/// The policy's marker: it sends both.
enum Restocking {}

impl Sends<ReserveStock> for Restocking {}
impl Sends<StockCounted> for Restocking {}
impl Sends<Unsendable> for Restocking {}

/// The Cover of the inventory's stream at `root`: its type's aggregate
/// named, so a kernel with no declaration of the type can still route it
/// (decision 14.187), and no edition, which is the kernel's.
fn inventory(root: Uuid) -> Cover {
    Cover {
        aggregate: "inventory".to_string(),
        root: Some(root),
        edition: None,
    }
}

/// A rooted output lands on the stream its field names; an unrooted one
/// on the root its sender gave; each in the arm of its kind, in order.
#[test]
fn each_output_goes_to_the_root_its_type_allows_in_order() {
    let bin = InventoryRoot::of(Uuid::from_bytes([7; 16]));
    let commands = Outputs::<Restocking>::new()
        .send(ReserveStock {
            sku: "SKU-42".to_string(),
        })
        .send_to(bin, StockCounted)
        .into_outputs()
        .expect("every root derived");
    let [reserve, counted] = commands.as_slice() else {
        panic!("two outputs: {commands:?}");
    };
    let sku = compute_root("inventory", "SKU-42").unwrap();
    assert_eq!(reserve.cover, Some(inventory(sku)));
    assert!(matches!(
        &reserve.body,
        Some(Body::Command(any)) if any.type_url.ends_with("toy.inventory.v1.ReserveStock")
    ));
    assert_eq!(counted.cover, Some(inventory(Uuid::from_bytes([7; 16]))));
    assert!(matches!(counted.body, Some(Body::Fact(_))));
}

/// A typed root is built from a natural key under its own aggregate.
#[test]
fn a_natural_root_is_its_aggregates_compute_root() {
    let root = InventoryRoot::natural("SKU-7").unwrap();
    assert_eq!(root.uuid(), &compute_root("inventory", "SKU-7").unwrap());
}

/// Nothing sent is an empty answer, not an error.
#[test]
fn nothing_sent_is_no_commands() {
    let outputs = Outputs::<Restocking>::new();
    assert!(outputs.is_empty());
    assert!(outputs.into_outputs().unwrap().is_empty());
}

/// A continuation runs on the state it is handed, once, and debugs as
/// opaque, so a generated emits enum holding one still derives `Debug`.
#[test]
fn a_continuation_runs_on_the_state_it_is_handed_and_debugs_opaque() {
    let step: Continuation<i64, i64, crate::markup::Unrefusable> =
        Continuation::new(|state: &i64, _| Ok(state + 1));
    assert_eq!(format!("{step:?}"), "..");
    let ctx = crate::markup::Context::default();
    assert_eq!(step.run(&41, &ctx).ok(), Some(42));
}

/// Why (C-2145): every empty key would name one and the same stream. The
/// message is not sent, whatever else the reaction sends with it, and the
/// policy's error says which field of which message was empty.
#[test]
fn a_message_whose_root_field_is_empty_is_not_sent() {
    let empty = || ReserveStock { sku: String::new() };
    let refused = RootError::Empty {
        message: "toy.inventory.v1.ReserveStock".to_string(),
        field: "sku".to_string(),
    };
    let sent = Outputs::<Restocking>::new()
        .send_to(InventoryRoot::of(Uuid::from_bytes([7; 16])), StockCounted)
        .send(empty());
    assert_eq!(sent.into_outputs(), Err(refused));

    let answered = crate::markup::policy_answer(Ok::<_, crate::markup::Bug>(
        Outputs::<Restocking>::new().send(empty()),
    ));
    let bug = angzarr_router::error::HandlerError::from(answered.unwrap_err());
    let angzarr_router::error::HandlerError::Coded(bug) = bug else {
        panic!("coded: {bug:?}");
    };
    assert_eq!(bug.key, "ANGZARR_REASON_ROOT_FIELD_EMPTY");
    let args: Vec<_> = (bug.args.iter())
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect();
    let named = [
        ("field", "sku"),
        ("message", "toy.inventory.v1.ReserveStock"),
    ];
    assert_eq!(args, named);
}

/// Why (C-2145): a UUID field names its stream by its own value, and one left
/// unset names none, as an empty key does.
#[test]
fn a_uuid_field_names_its_stream_by_its_value() {
    let id = Uuid::from_bytes([3; 16]);
    let root = |id: &Uuid| super::uuid_root::<ReserveStock>("sku", id);
    assert_eq!(root(&id), Ok(id.clone()));
    let refused = root(&Uuid::default()).unwrap_err();
    assert!(matches!(refused, RootError::Empty { field, .. } if field == "sku"));
}

/// An order's root type, beside the inventory's.
struct OrderRoot(Uuid);

impl AggregateRoot for OrderRoot {
    type Event = crate::toys::AccountEvent;

    const AGGREGATE: &'static str = "order";

    fn of(uuid: Uuid) -> Self {
        OrderRoot(uuid)
    }

    fn uuid(&self) -> &Uuid {
        &self.0
    }
}

impl SharedFact for StockCounted {}
impl Sends<angzarr_proto::v1::DeleteStreamRequest> for Restocking {}

/// Why (C-2146): a type that any aggregate may take names none, so its
/// sender's root does. Sent to its type's own aggregate, it would be recorded
/// in the wrong stream, or nowhere.
#[test]
fn a_fact_any_aggregate_may_take_goes_to_the_aggregate_of_its_root() {
    let id = Uuid::from_bytes([3; 16]);
    let outputs = Outputs::<Restocking>::new()
        .send_to_any(OrderRoot::of(id.clone()), StockCounted)
        .into_outputs()
        .expect("a root given");
    let to = outputs[0].cover.clone().expect("a stream");
    assert_eq!((to.aggregate.as_str(), to.root), ("order", Some(id)));
    assert!(matches!(outputs[0].body, Some(Body::Fact(_))));
}

/// Why: a handler that has a stream deleted names it in the request itself,
/// which is what its owner reads, and leaves the ids to the coordinator.
#[test]
fn a_delete_names_the_stream_of_its_root() {
    use prost::Message as _;
    let id = Uuid::from_bytes([3; 16]);
    let outputs = Outputs::<Restocking>::new()
        .delete(OrderRoot::of(id.clone()))
        .into_outputs()
        .expect("a root given");
    let Some(Body::Command(any)) = &outputs[0].body else {
        panic!("a request: {outputs:?}");
    };
    let request = angzarr_proto::v1::DeleteStreamRequest::decode(&any.value[..]).unwrap();
    let wanted = angzarr_proto::v1::DeleteStreamRequest {
        stream: Some(Cover {
            aggregate: "order".to_string(),
            root: Some(id),
            edition: None,
        }),
        ..Default::default()
    };
    assert_eq!(request, wanted);
    assert_eq!(outputs[0].cover, wanted.stream);
}

/// Why: a test compares what a policy sends with what it should. The order is part of
/// it, and an answer that names no stream is not one that sends nothing: it fails.
#[test]
fn outputs_are_equal_when_they_send_the_same_in_the_same_order() {
    let bin = || InventoryRoot::of(Uuid::from_bytes([7; 16]));
    let reserve = |sku: &str| ReserveStock { sku: sku.into() };
    let new = Outputs::<Restocking>::new;
    let both = || new().send(reserve("a")).send_to(bin(), StockCounted);
    assert_eq!(both(), both());
    assert_ne!(
        both(),
        new().send_to(bin(), StockCounted).send(reserve("a"))
    );
    let elsewhere = InventoryRoot::of(Uuid::from_bytes([8; 16]));
    assert_ne!(
        new().send_to(bin(), StockCounted),
        new().send_to(elsewhere, StockCounted)
    );
    assert_ne!(new().send(reserve("")), new());
    // What a failed comparison prints is read, not decoded.
    let told = format!("{:?}", both());
    assert!(told.contains("ReserveStock { sku: \"a\" }"), "{told}");
    assert!(told.contains("StockCounted"), "{told}");
    assert!(format!("{:?}", new().send(reserve(""))).contains("sku"));
}

/// Why (787): what is built field by field may lack one that it must have, which the
/// compiler does not find. Nothing is sent then, as with an empty stream field, and the
/// first mistake is the one told of: the later ones may only follow from it.
#[test]
fn a_message_without_a_field_that_it_must_have_holds_all_back() {
    let missing = |field| {
        Err(WireError::Missing {
            message: "toys.inventory.v1.ReserveStock",
            field,
        })
    };
    let reserve = || ReserveStock { sku: "a".into() };
    let whole = sent(Outputs::<Restocking>::new(), Ok(reserve()), Outputs::send);
    assert_eq!(whole, Outputs::new().send(reserve()));
    let forgot = sent(
        whole,
        missing("sku"),
        Outputs::<Restocking>::send::<ReserveStock>,
    );
    let twice = sent(forgot, missing("other"), Outputs::send::<ReserveStock>);
    let refused = twice.into_outputs().unwrap_err();
    assert_eq!(
        refused.to_string(),
        "angzarr-embedded-wire-missing message=toys.inventory.v1.ReserveStock field=sku"
    );
    let bug = refused.clone().into_bug();
    let coded = refused.coded();
    assert_eq!(coded.key, "angzarr-embedded-wire-missing");
    assert!(format!("{bug:?}").contains("sku"), "{bug:?}");
}
