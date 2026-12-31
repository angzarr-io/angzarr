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

/// Starts the application, does its [`work`], and stops it, however that ended. Each
/// of its settings is a variable's (the database's is `ANGZARR_STORE_PATH`), or
/// what angzarr.yaml says, if there is one, or the default. What else can be said of
/// a start is in angzarr_app's documentation.
///
/// Where `ANGZARR_LISTEN` names a port, as `127.0.0.1:50051` does, a client in another
/// program reaches it there, and whoever runs it at that of `ANGZARR_MANAGEMENT_LISTEN`.
/// **Warning:** nothing there is encrypted, and nobody is asked who he is.
#[tokio::main]
async fn main() -> Result<(), angzarr_app::AppError> {
    let app = angzarr_app::on_file("angzarr.yaml")
        .env(std::env::vars_os())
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
    let done = work(&app).await;
    app.stop().await?;
    done
}

/// What the application does: its parts do their work until Ctrl-C ends it.
/// Its commands: `WalletClient::new(app)`, then the function named after
/// the command, a step for each of its fields, and `send(id)`.
async fn work(app: &angzarr_app::App) -> Result<(), angzarr_app::AppError> {
    driver::drive(app).await?;
    Ok(())
}
