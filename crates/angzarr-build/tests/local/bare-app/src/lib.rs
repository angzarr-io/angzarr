//! An aggregate with no events on angzarr-embedded: its wire types, domain
//! layer, adapters and `Components` generated from the bare fixture proto, its
//! component the scaffold of the day (`todo!()` bodies), written into this
//! directory by tests/local.rs before it builds, never committed.
// What `angzarr_embedded::include_generated!()` writes, which the pinned
// angzarr-embedded does not have.
include!(concat!(env!("OUT_DIR"), "/angzarr.rs"));

pub mod default_bare;
