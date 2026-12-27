//! The reactors fixture's ledger projector on angzarr-embedded: its wire
//! types, domain layer, adapters, descriptors and register() generated
//! from its proto alone, over two aggregates generated in crates of their
//! own, its implementation written here. Its `register` registers the
//! projector only: the host (`src/main.rs`) composes it with the two
//! aggregates' crates' own.

pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/reactors.ledger.v1.rs"));
}
pub mod domain {
    include!(concat!(env!("OUT_DIR"), "/reactors.ledger.v1.domain.rs"));
}
include!(concat!(env!("OUT_DIR"), "/angzarr-adapters.rs"));
/// Its generated ComponentDescriptor (decision 14.42).
pub mod descriptors {
    include!(concat!(env!("OUT_DIR"), "/angzarr-descriptors.rs"));
}
include!(concat!(env!("OUT_DIR"), "/angzarr-register.rs"));

pub mod default_ledger_view;
