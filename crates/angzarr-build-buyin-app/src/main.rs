//! The buy-in on angzarr-embedded, started as `angzarr scaffold app` starts an
//! application: from here on this file is what it writes, to the letter
//! (angzarr-codegen's tests hold it to that), so the generated main is
//! compiled and run in this workspace. It reads the app's angzarr.yaml and
//! gives angzarr-embedded the generated `Components`: the wallet, the table, the
//! buy-in that joins them and their policies.

use angzarr_build_buyin_app::{
    Components, default_buy_in, default_buy_in_wallet_policy, default_table,
    default_table_buy_in_policy, default_wallet, default_wallet_buy_in_policy,
    default_wallet_table_policy,
};

pub mod driver;

/// Starts the application, does its [`driver`], and stops it, however that ended. Each
/// of its settings is a variable's (the database's is `ANGZARR_STORE_PATH`), or
/// what angzarr.yaml says, if there is one, or the default. What else can be said of
/// a start is in angzarr_app's documentation.
///
/// Where `ANGZARR_LISTEN` names a port, as `127.0.0.1:50051` does, a client in another
/// program reaches it there, and whoever runs it at that of `ANGZARR_MANAGEMENT_LISTEN`.
/// **Warning:** nothing there is encrypted, and nobody is asked who he is: whoever
/// reaches it sends commands, and facts too, which nothing refuses, such as that an
/// alarm went off.
///
/// Its log goes to stderr: the warnings of angzarr, and a line of yours by `tracing`.
/// `ANGZARR_LOG` says from which level on: `error`, `warn`, `info` (the default), `debug`
/// or `trace`.
#[tokio::main]
async fn main() -> Result<(), angzarr_app::AppError> {
    // The log, on stderr, from the level that ANGZARR_LOG names on.
    let least = std::env::var("ANGZARR_LOG").unwrap_or_default();
    let least = if least.is_empty() { "info" } else { &least };
    let least: tracing_subscriber::filter::LevelFilter = least.parse()?;
    let log = tracing_subscriber::fmt().with_max_level(least);
    let log = log.without_time().with_ansi(false);
    log.with_writer(std::io::stderr).init();
    let app = angzarr_app::on_file("angzarr.yaml")
        .env(std::env::vars_os())
        .with(Components {
            buy_in: default_buy_in::DefaultBuyIn::default(),
            buy_in_wallet_policy: default_buy_in_wallet_policy::DefaultBuyInWalletPolicy,
            table: default_table::DefaultTable::default(),
            table_buy_in_policy: default_table_buy_in_policy::DefaultTableBuyInPolicy,
            wallet: default_wallet::DefaultWallet::default(),
            wallet_buy_in_policy: default_wallet_buy_in_policy::DefaultWalletBuyInPolicy,
            wallet_table_policy: default_wallet_table_policy::DefaultWalletTablePolicy,
        })
        .start()
        .await?;
    let done = driver::drive(&app).await;
    app.stop().await?;
    done
}
