//! The blackjack example on angzarr-embedded: its wire types, domain layer,
//! adapters and register() generated from the example's protos, and its
//! components' implementations the scaffold of the day, `todo!()` bodies
//! and all: written into this directory by tests/local.rs before it builds,
//! never committed. The point is that what is generated and what is
//! scaffolded compile against angzarr-embedded and angzarr-router.

pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/io.angzarr.examples.v1.rs"));
}
pub mod domain {
    include!(concat!(
        env!("OUT_DIR"),
        "/io.angzarr.examples.v1.domain.rs"
    ));
}
include!(concat!(env!("OUT_DIR"), "/angzarr-adapters.rs"));
include!(concat!(env!("OUT_DIR"), "/angzarr-register.rs"));

pub mod default_buy_in;
pub mod default_buy_in_table_policy;
pub mod default_buy_in_wallet_policy;
pub mod default_player;
pub mod default_player_table_policy;
pub mod default_table;
pub mod default_table_buy_in_policy;
pub mod default_table_ledger_projection;
pub mod default_table_player_policy;
pub mod default_table_wallet_policy;
pub mod default_wallet;
pub mod default_wallet_buy_in_policy;
pub mod default_wallet_ledger_projection;
