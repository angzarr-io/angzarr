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

/// Where the host puts its children's sockets when angzarr.yaml names no
/// `supervision.socket_dir`: the runtime directory (`$XDG_RUNTIME_DIR`)
/// when it is absolute and short enough for a socket's path, else
/// `/tmp`, short whatever `$TMPDIR` is. The host's choice, not
/// the library's, which reads no environment.
fn socket_dir() -> std::path::PathBuf {
    let runtime = std::env::var_os("XDG_RUNTIME_DIR").map(std::path::PathBuf::from);
    angzarr_embedded_host::runtime_socket_dir(runtime).unwrap_or_else(|| "/tmp".into())
}

/// The filesystem the application's files are on: the operating system's, a
/// relative path the working directory's.
fn files() -> std::sync::Arc<dyn angzarr_embedded_host::file_system::Fs> {
    use angzarr_embedded_host::{file_system::Os, os};
    let cwd = std::env::current_dir().expect("a working directory");
    std::sync::Arc::new(Os::new(os::host(), &cwd).expect("an absolute working directory"))
}

/// How long the stop waits for work in hand before it is cut short.
const STOP_WITHIN: std::time::Duration = std::time::Duration::from_secs(10);

/// Runs the application, then its driver, on tokio's runtime (the App is
/// async, on the caller's). That runtime is the host's executor: angzarr
/// hands the tasks it starts to its spawner and starts no runtime of its
/// own. The files, the spawner and the time are the host's too, each given
/// here, and so is each component, built with what it depends on.
/// Once the driver returns, however it ends, the application is shut down
/// and awaited: its bus drained, its children stopped, its store closed
/// (its write-ahead log checkpointed). The driver's failure comes first,
/// then the store's.
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let app = angzarr_embedded_host::run(
        "angzarr.yaml",
        socket_dir(),
        files(),
        std::sync::Arc::new(angzarr_embedded_host::TokioSpawn::current()),
        angzarr_embedded_host::TokioTime::new(),
        Components {
            buy_in: default_buy_in::DefaultBuyIn::default(),
            buy_in_wallet_policy: default_buy_in_wallet_policy::DefaultBuyInWalletPolicy,
            table: default_table::DefaultTable::default(),
            table_buy_in_policy: default_table_buy_in_policy::DefaultTableBuyInPolicy,
            wallet: default_wallet::DefaultWallet::default(),
            wallet_buy_in_policy: default_wallet_buy_in_policy::DefaultWalletBuyInPolicy,
            wallet_table_policy: default_wallet_table_policy::DefaultWalletTablePolicy,
        },
    )
    .await?;
    let driven = driver::drive(&app).await;
    let stopped = app.shutdown(STOP_WITHIN).await;
    driven?;
    stopped.stores?;
    Ok(())
}
