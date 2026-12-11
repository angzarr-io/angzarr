//! The reactors fixture's fulfillment process manager on angzarr-embedded:
//! its wire types, domain layer, adapters, descriptors and register()
//! generated from its proto alone, over two aggregates generated in crates
//! of their own, its implementation written here. Its `register` registers
//! the process manager only: the host composes it with each aggregate
//! crate's own.

pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/reactors.fulfillment.v1.rs"));
}
pub mod domain {
    include!(concat!(
        env!("OUT_DIR"),
        "/reactors.fulfillment.v1.domain.rs"
    ));
}
include!(concat!(env!("OUT_DIR"), "/angzarr-adapters.rs"));
/// Its generated ComponentDescriptor (decision 14.42).
pub mod descriptors {
    include!(concat!(env!("OUT_DIR"), "/angzarr-descriptors.rs"));
}
include!(concat!(env!("OUT_DIR"), "/angzarr-register.rs"));

pub mod default_fulfillment;
