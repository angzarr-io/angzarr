//! The authoring surface on angzarr-embedded: components declared in the
//! app's protos, their wire types, domain layer, adapters, descriptors and
//! register() generated from them, their implementations written against
//! the generated interfaces, and the tally, declared there and written by
//! hand on the untyped kernel traits, registered by its component name.

pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/surface.v1.rs"));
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

pub mod balances_impl;
pub mod buy_in_state_impl;
pub mod buy_in_wallet_policy_impl;
pub mod lamp_state_impl;
pub mod lights_impl;
pub mod pot_state_impl;
pub mod tally;
pub mod wallet_state_impl;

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
