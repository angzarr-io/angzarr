//! The authoring surface on angzarr-embedded: components declared in the
//! app's protos, their wire types, domain layer, adapters, descriptors and
//! `Components` generated from them, their implementations written against
//! the generated interfaces, and the tally, declared there and written by
//! hand on the untyped kernel traits, registered by its component name.

/// The runtime that this is built on: what its callers name a failure by.
pub use angzarr_embedded;

angzarr_embedded::include_generated!();

/// The bank that the ingester reads: outside, played in memory.
pub mod bank;
/// The ingester: a program of its author's own.
pub mod bank_feed;
/// The carrier that the reactors book with: outside, played in memory.
pub mod carrier;
pub mod default_alarm_policy;
pub mod default_balances;
pub mod default_buy_in;
pub mod default_buy_in_wallet_policy;
pub mod default_label_printer;
pub mod default_lamp;
pub mod default_lamp_policy;
pub mod default_lights;
pub mod default_market;
pub mod default_order;
pub mod default_pot;
pub mod default_pot_collector;
pub mod default_pot_wallet_policy;
pub mod default_shipment_booker;
pub mod default_stock;
pub mod default_wallet;
pub mod tally;

/// Every generated component, each with what it depends on made for it alone.
pub fn components() -> Components {
    Components {
        alarm_policy: default_alarm_policy::DefaultAlarmPolicy,
        balances: default_balances::DefaultBalances::default(),
        buy_in: default_buy_in::DefaultBuyIn::default(),
        buy_in_wallet_policy: default_buy_in_wallet_policy::DefaultBuyInWalletPolicy,
        label_printer: default_label_printer::DefaultLabelPrinter::default(),
        lamp: default_lamp::DefaultLamp::default(),
        lamp_policy: default_lamp_policy::DefaultLampPolicy,
        lights: default_lights::DefaultLights::default(),
        market: default_market::DefaultMarket,
        order: default_order::DefaultOrder,
        pot: default_pot::DefaultPot::default(),
        pot_collector: default_pot_collector::DefaultPotCollector,
        pot_wallet_policy: default_pot_wallet_policy::DefaultPotWalletPolicy,
        shipment_booker: default_shipment_booker::DefaultShipmentBooker::default(),
        stock: default_stock::DefaultStock::default(),
        wallet: default_wallet::DefaultWallet::default(),
    }
}

/// The application's registration: the generated components, then the
/// tally, written by hand, by its proto name, its declarations its
/// generated descriptor's; and the bank feed, by its descriptor alone, whose program
/// hands in to this application.
pub fn register_all(
    registry: &mut angzarr_embedded::Registry,
) -> Result<(), angzarr_embedded::Misconfigured> {
    use angzarr_embedded::GeneratedDescriptors as _;
    registry.with(components())?.register::<tally::Tally>(
        descriptors::DESCRIPTORS.descriptor("tally")?,
        angzarr_embedded::Upcaster::new("tally-upcaster", "tally"),
        tally::handlers,
    )?;
    registry.described_ingester(descriptors::DESCRIPTORS.descriptor("bank-feed")?)?;
    Ok(())
}

// What the tests share: streams, books and registries.
#[cfg(test)]
#[path = "fixtures.test.rs"]
mod fixtures;

// The (root) field, end to end on generated code.
#[cfg(test)]
#[path = "roots.test.rs"]
mod roots;

// What a handler does with an event it does not name.
#[cfg(test)]
#[path = "ends.test.rs"]
mod ends;

// An aggregate that ends its own stream.
#[cfg(test)]
#[path = "closing.test.rs"]
mod closing;

// An author's own tests, by the harness and a context of a root.
#[cfg(test)]
#[path = "harness.test.rs"]
mod harness;

// A message that a policy builds, against the same one sent whole.
#[cfg(test)]
#[path = "built.test.rs"]
mod built;

// The generated clients, to an application of this program and of another.
#[cfg(test)]
#[path = "client.test.rs"]
mod client;
