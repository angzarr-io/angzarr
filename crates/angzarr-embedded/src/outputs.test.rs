//! A generated policy's [`Outputs`]: each output packed, in order, to the
//! root its type allows (decision 14.150): a rooted type's root derived
//! from its field, so it lands on the stream that field names, which is
//! what the kernel then holds it to; an unrooted type's the typed root its
//! sender gave. Facts travel as facts. The types here stand in for what
//! angzarr-codegen generates of a policy and its target's protos.

use angzarr_proto::ids::{compute_root, UuidError};
use angzarr_proto::v1::{Cover, Uuid};
use angzarr_router::cpb::output::Body;

use super::{
    AggregateRoot, Continuation, Managed, Outputs, Rooted, Sendable, Sends, Unrooted, Unsendable,
};
use crate::markup::DomainMessage;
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
    fn root(&self) -> Result<Uuid, UuidError> {
        super::natural_root("inventory", &self.sku)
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

/// A process manager's answer packs its own events, in the order it
/// recorded them, beside its outputs as [`Outputs`] sends them: the router
/// folds the events into its state in that order and appends them so
/// (decision 14.118).
#[test]
fn a_managed_answer_packs_its_events_in_order_beside_its_outputs() {
    use crate::toys::ledger::Recorded;
    use crate::Payload as _;
    let recorded = |at| Recorded {
        source_sequence: at,
        cents: 0,
    };
    assert!(Managed::<Recorded, Restocking>::new().is_empty());
    let bin = InventoryRoot::of(Uuid::from_bytes([7; 16]));
    let reaction = Managed::<Recorded, Restocking>::new()
        .record(recorded(1))
        .send_to(bin, StockCounted)
        .record(recorded(2))
        .into_reaction()
        .expect("every root derived");
    let events: Vec<u64> = (reaction.events.iter())
        .map(|any| Recorded::from_any(any).unwrap().source_sequence)
        .collect();
    assert_eq!(events, vec![1, 2]);
    assert_eq!(reaction.outputs.len(), 1);
    assert_eq!(
        reaction.outputs[0].cover,
        Some(inventory(Uuid::from_bytes([7; 16])))
    );
    assert!(matches!(
        reaction.outputs[0].body,
        Some(angzarr_router::cpb::output::Body::Fact(_))
    ));
}
