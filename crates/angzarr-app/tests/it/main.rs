//! angzarr-app's integration tests, one binary (CLAUDE.md, Tests): a whole generated
//! application, the buy-in, started as its author starts it.

mod choices;
mod observed;
mod package;
mod ports;
#[path = "../../../angzarr-otel/tests/it/received.rs"]
mod received;
mod run;
mod settings;
mod start;
mod stop;

use angzarr_app::Starting;
use angzarr_build_buyin_app::Components;
use angzarr_build_buyin_app::default_buy_in::DefaultBuyIn;
use angzarr_build_buyin_app::default_buy_in_wallet_policy::DefaultBuyInWalletPolicy;
use angzarr_build_buyin_app::default_table::DefaultTable;
use angzarr_build_buyin_app::default_table_buy_in_policy::DefaultTableBuyInPolicy;
use angzarr_build_buyin_app::default_wallet::DefaultWallet;
use angzarr_build_buyin_app::default_wallet_buy_in_policy::DefaultWalletBuyInPolicy;
use angzarr_build_buyin_app::default_wallet_table_policy::DefaultWalletTablePolicy;
use angzarr_build_buyin_app::domain::{Wallet as _, WalletClient, WalletRoot};
use angzarr_embedded::KernelError;
use angzarr_embedded::markup::AggregateRoot as _;

/// Every component of the buy-in.
fn components() -> Components {
    Components {
        buy_in: DefaultBuyIn::default(),
        buy_in_wallet_policy: DefaultBuyInWalletPolicy,
        table: DefaultTable::default(),
        table_buy_in_policy: DefaultTableBuyInPolicy,
        wallet: DefaultWallet::default(),
        wallet_buy_in_policy: DefaultWalletBuyInPolicy,
        wallet_table_policy: DefaultWalletTablePolicy,
    }
}

async fn started(app: Starting) -> angzarr_app::App {
    app.with(components()).start().await.expect("it starts")
}

fn alice() -> WalletRoot {
    WalletRoot::natural("alice").expect("a name")
}

/// `cents` put into alice's wallet, under the id `n`.
async fn deposit(app: &angzarr_app::App, n: u8, cents: i64) -> Result<(), KernelError> {
    let deposit = WalletClient::new(app).deposit(alice()).cents(cents);
    let answer = deposit.send([n; 16]).await?;
    answer.accepted().expect("a deposit is accepted");
    Ok(())
}

/// What is in alice's wallet.
async fn balance(app: &angzarr_app::App) -> i64 {
    let events = app.read_stream(&alice()).await.expect("read");
    DefaultWallet::fold(&events).balance()
}
