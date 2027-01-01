//! The parcel service on angzarr-embedded: its wire types, domain layer,
//! adapters and `Components` generated from the courier fixture's protos, and its
//! components' implementations the scaffold of the day, `todo!()` bodies
//! and all: written into this directory by tests/local.rs before it builds,
//! never committed. The point is that what is generated and what is
//! scaffolded compile against angzarr-embedded and angzarr-router.
// What `angzarr_embedded::include_generated!()` writes, which the pinned
// angzarr-embedded does not have.
include!(concat!(env!("OUT_DIR"), "/angzarr.rs"));

pub mod default_carrier_aggregate;
pub mod default_carrier_board_projector;
pub mod default_carrier_depot_policy;
pub mod default_depot_aggregate;
pub mod default_depot_board_projector;
pub mod default_depot_carrier_policy;
pub mod default_depot_pick_up_policy;
pub mod default_pick_up_aggregate;
