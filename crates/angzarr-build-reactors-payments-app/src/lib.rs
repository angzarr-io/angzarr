//! The reactors fixture's payments aggregate on angzarr-embedded: its wire
//! types, domain layer, adapters, descriptors and `Components` generated from its
//! proto alone, its implementation the scaffold's, bodies written. Its wire
//! types and domain layer are public: the projector's crate names its events
//! there, and nothing else of this crate.

angzarr_embedded::include_generated!();

pub mod default_payments;
