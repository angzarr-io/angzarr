//! Aggregates on angzarr-embedded, in a crate whose components are in
//! two packages: each package's domain layer at its own path, the
//! generated adapters and `Components` over the scaffold of the day, the
//! orders taking snapshots as their declared state's wire type and the
//! catalog, declaring none, none.
// What `angzarr_embedded::include_generated!()` writes, which the pinned
// angzarr-embedded does not have.
include!(concat!(env!("OUT_DIR"), "/angzarr.rs"));

pub mod default_catalog;
pub mod default_order;
mod snapshots;
