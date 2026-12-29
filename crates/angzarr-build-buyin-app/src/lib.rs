//! The buy-in on angzarr-embedded: its wire types, domain layer, adapters,
//! descriptors and `Components` generated from the buy-in fixture protos, and
//! its components' interfaces the domain layer's and their implementations
//! the scaffold's, bodies
//! written.

angzarr_embedded::include_generated!();

pub mod default_buy_in;
pub mod default_buy_in_wallet_policy;
pub mod default_table;
pub mod default_table_buy_in_policy;
pub mod default_wallet;
pub mod default_wallet_buy_in_policy;
pub mod default_wallet_table_policy;
