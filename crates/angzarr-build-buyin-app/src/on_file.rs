//! The buy-in on angzarr-embedded, one program in Rust, started as `angzarr scaffold
//! app` starts one: from here on this file is what it writes, to the letter but for the
//! call of its driver (angzarr-codegen's tests hold it to that), so the generated main
//! is compiled and run in this workspace.

use angzarr_build_buyin_app::{
    Components, default_buy_in, default_buy_in_wallet_policy, default_table,
    default_table_buy_in_policy, default_wallet, default_wallet_buy_in_policy,
    default_wallet_table_policy,
};

pub mod driver;

/// Starts the application, its events in buyin.db, and stops it once everything below
/// is done. What else can be said of a start is in angzarr_app's documentation.
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let app = angzarr_app::on_file("buyin.db")
        .with(Components {
            wallet: default_wallet::DefaultWallet::default(),
            buy_in: default_buy_in::DefaultBuyIn::default(),
            table: default_table::DefaultTable::default(),
            table_buy_in_policy: default_table_buy_in_policy::DefaultTableBuyInPolicy,
            wallet_buy_in_policy: default_wallet_buy_in_policy::DefaultWalletBuyInPolicy,
            buy_in_wallet_policy: default_buy_in_wallet_policy::DefaultBuyInWalletPolicy,
            wallet_table_policy: default_wallet_table_policy::DefaultWalletTablePolicy,
        })
        .start()
        .await?;

    // What the application does goes here. Its commands: `WalletClient::new(&app)`.
    driver::drive(&app).await?;

    app.stop().await?;
    Ok(())
}
