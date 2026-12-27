//! The authoring surface on angzarr-embedded: components declared in the
//! app's protos, their wire types, domain layer, adapters, descriptors and
//! register() generated from them, their implementations written against
//! the generated interfaces, and the tally, declared there and written by
//! hand on the untyped kernel traits, registered by its component name.

/// The runtime that this is built on: what its callers name a failure by.
pub use angzarr_embedded;

/// The wire types, their modules nested as their packages are.
pub mod packages {
    include!(concat!(env!("OUT_DIR"), "/angzarr-wire.rs"));
}
pub use packages::surface::v1 as wire;
/// The domain layer of the alarm, a fact that any aggregate may take.
pub mod alarms {
    include!(concat!(env!("OUT_DIR"), "/surface.alarms.v1.domain.rs"));
}
pub mod domain {
    include!(concat!(env!("OUT_DIR"), "/surface.v1.domain.rs"));
}
include!(concat!(env!("OUT_DIR"), "/angzarr-adapters.rs"));
/// Each component's generated ComponentDescriptor, by its name: what a
/// component written by hand registers by.
pub mod descriptors {
    include!(concat!(env!("OUT_DIR"), "/angzarr-descriptors.rs"));
}
include!(concat!(env!("OUT_DIR"), "/angzarr-register.rs"));

/// The carrier that the reactors book with: outside, played in memory.
pub mod carrier;
pub mod default_alarm_policy;
pub mod default_balances;
pub mod default_buy_in;
pub mod default_buy_in_wallet_policy;
pub mod default_label_printer;
pub mod default_lamp;
pub mod default_lamp_policy;
pub mod default_lights;
pub mod default_market;
pub mod default_order;
pub mod default_pot;
pub mod default_pot_collector;
pub mod default_pot_wallet_policy;
pub mod default_shipment_booker;
pub mod default_stock;
pub mod default_wallet;
pub mod tally;

/// The application's registration: the generated components, then the
/// tally, written by hand, by its proto name, its declarations its
/// generated descriptor's.
pub fn register_all(
    registry: &mut angzarr_embedded::Registry,
) -> Result<(), angzarr_embedded::Misconfigured> {
    use angzarr_embedded::GeneratedDescriptors as _;
    register(registry)?;
    registry.register::<tally::Tally>(
        descriptors::DESCRIPTORS.descriptor("tally")?,
        angzarr_embedded::Upcaster::new("tally-upcaster", "tally"),
        tally::handlers,
    )?;
    Ok(())
}

// What the tests share: streams, books and registries.
#[cfg(test)]
#[path = "fixtures.test.rs"]
mod fixtures;

// The (root) field, end to end on generated code.
#[cfg(test)]
#[path = "roots.test.rs"]
mod roots;

// What a handler does with an event it does not name.
#[cfg(test)]
#[path = "ends.test.rs"]
mod ends;

// An aggregate that ends its own stream.
#[cfg(test)]
#[path = "closing.test.rs"]
mod closing;

// The generated clients, to an application of this program and of another.
#[cfg(test)]
#[path = "client.test.rs"]
mod client;
