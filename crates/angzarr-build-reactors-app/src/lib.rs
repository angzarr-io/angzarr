//! The reactors fixture's ledger projector on angzarr-embedded: its wire
//! types, domain layer, adapters, descriptors and register() generated
//! from its proto alone, over two aggregates generated in crates of their
//! own, its implementation written here. Its `register` registers the
//! projector only: the host (`src/main.rs`) composes it with the two
//! aggregates' crates' own.

angzarr_embedded::include_generated!();

pub mod default_ledger_view;
