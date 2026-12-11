//! The reactors fixture's payments aggregate on angzarr-embedded: its wire
//! types, domain layer, adapters, descriptors and register() generated
//! from its proto alone, its implementation the scaffold's, bodies
//! written. Its wire types and domain layer are public: the process
//! manager's and the projector's crates name its events and inputs there,
//! and nothing else of this crate.

pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/reactors.payments.v1.rs"));
}
pub mod domain {
    include!(concat!(env!("OUT_DIR"), "/reactors.payments.v1.domain.rs"));
}
include!(concat!(env!("OUT_DIR"), "/angzarr-adapters.rs"));
/// Its generated ComponentDescriptor (decision 14.42).
pub mod descriptors {
    include!(concat!(env!("OUT_DIR"), "/angzarr-descriptors.rs"));
}
include!(concat!(env!("OUT_DIR"), "/angzarr-register.rs"));

pub mod default_payments;
