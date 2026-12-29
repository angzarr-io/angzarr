//! The wiring fixture's approvals aggregate on angzarr-embedded: its wire
//! types, domain layer, adapters, descriptors and `Components` generated from
//! its proto alone, its implementation the scaffold's, bodies written. Its
//! domain layer is public: the wiring crate's policies name its events and
//! inputs there, and nothing else of this crate.

angzarr_embedded::include_generated!();

pub mod default_approvals;
