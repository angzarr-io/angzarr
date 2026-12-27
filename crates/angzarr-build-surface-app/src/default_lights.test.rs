//! One generated projector of two source aggregates.

use angzarr_embedded::GeneratedDescriptors as _;
use angzarr_embedded::v1::component_descriptor::Kind;

use super::*;
use crate::adapters;
use crate::fixtures::*;

/// One projector of several source aggregates, derived from the events
/// the proto names it on: its generated descriptor's sources are each
/// event's aggregate, and, registered by the generated registration,
/// every committed event of each its interface lists reaches its one
/// instance, its context naming the stream it is from.
#[test]
fn one_projector_projects_several_source_aggregates() {
    let descriptor = crate::descriptors::DESCRIPTORS
        .descriptor("projector-lights")
        .unwrap();
    let Some(Kind::Projector(projector)) = descriptor.kind else {
        panic!("a projector's descriptor, not {:?}", descriptor.kind);
    };
    assert_eq!(projector.input_aggregates, ["wallet", "lamp"]);
    let port = TrailPort::default();
    let registry = Arc::new(generated_with(Projectors {
        lights: DefaultLights { port: port.clone() },
        ..Projectors::default()
    }));
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 5 }), root()).unwrap();
    accept::<adapters::Lamp>(&store, &registry, 2, any(SwitchOn {}), root()).unwrap();
    let seen: Vec<(String, String)> = [("Opened", "wallet"), ("SwitchedOn", "lamp")]
        .map(|(event, aggregate)| (event.to_string(), aggregate.to_string()))
        .to_vec();
    assert_eq!(*port.seen.lock().unwrap(), seen);
}
