//! What the buy-in app does once it is up: commands to the wallet and the
//! table, and what happened printed, one line per fact the test checks.

use angzarr_build_buyin_app::adapters;
use angzarr_build_buyin_app::default_buy_in::DefaultBuyIn;
use angzarr_build_buyin_app::default_table::DefaultTable;
use angzarr_build_buyin_app::default_wallet::DefaultWallet;
use angzarr_build_buyin_app::domain::*;
use angzarr_embedded::markup::DomainMessage;
use angzarr_embedded::v1::{CommandBook, Cover, Uuid};
use angzarr_embedded::{Aggregate, CommandBookExt, pack};
use angzarr_embedded_host::App;

fn root(n: u8) -> Uuid {
    Uuid {
        value: vec![n; 16].into(),
    }
}

fn cover<D: Aggregate>(root: Uuid) -> Cover {
    Cover {
        aggregate: D::NAME.to_string(),
        root: Some(root),
        edition: None,
    }
}

/// The id of the `n`th command of the run.
fn command_id(n: u8) -> Uuid {
    Uuid::from_bytes([0xc0 | n; 16])
}

/// `command` to the `D` stream at `root`, the `n`th command of the run, and
/// everything its events set off done; panics if the command fails.
async fn send<D: Aggregate, C: DomainMessage>(app: &App, n: u8, root: Uuid, command: C) {
    let book =
        CommandBook::command(cover::<D>(root), pack(&command.to_wire())).with_id(command_id(n));
    app.handle(book).await.expect("the command is handled");
    app.quiet().await;
}

pub async fn drive(app: &App) -> Result<(), Box<dyn std::error::Error>> {
    // One command.
    send::<adapters::Wallet, _>(app, 1, root(1), Deposit { cents: 100 }).await;
    let wallet = DefaultWallet::fold(&app.read_stream(&WalletRoot::of(root(1))).await?);
    println!("wallet balance={} held={}", wallet.balance(), wallet.held());

    // The table's SeatRequested starts the buy-in (TableBuyIn), whose
    // BuyInStarted has the wallet it names hold the stake (BuyInWallet); the
    // wallet's Held is told to the buy-in (WalletBuyIn), whose BuyInHeld has
    // the wallet capture it.
    let join = |cents, buy_in| JoinTable {
        wallet: root(1).value.to_vec(),
        cents,
        buy_in: root(buy_in).value.to_vec(),
    };
    send::<adapters::Table, _>(app, 2, root(2), join(30, 3)).await;
    let wallet = DefaultWallet::fold(&app.read_stream(&WalletRoot::of(root(1))).await?);
    println!("wallet balance={} held={}", wallet.balance(), wallet.held());
    let table = DefaultTable::fold(&app.read_stream(&TableRoot::of(root(2))).await?);
    println!("table seated={}", table.seated());
    let buy_in = DefaultBuyIn::fold(&app.read_stream(&BuyInRoot::of(root(3))).await?);
    println!("buyin held={} failed={}", buy_in.held(), buy_in.failed());

    // A refusal: the wallet refuses the Hold (InsufficientFunds), recording
    // nothing, and BuyInWallet's refusal callback tells the buy-in, which
    // records its failure.
    send::<adapters::Table, _>(app, 3, root(2), join(500, 4)).await;
    let wallet = DefaultWallet::fold(&app.read_stream(&WalletRoot::of(root(1))).await?);
    println!("wallet balance={} held={}", wallet.balance(), wallet.held());
    let buy_in = DefaultBuyIn::fold(&app.read_stream(&BuyInRoot::of(root(4))).await?);
    println!("buyin held={} failed={}", buy_in.held(), buy_in.failed());

    // A policy's refusal: the table, holding one player, refuses the next
    // seat (TableFull); WalletTable's refusal callback refunds the wallet.
    send::<adapters::Wallet, _>(app, 4, root(1), Deposit { cents: 100 }).await;
    send::<adapters::Table, _>(app, 5, root(2), join(40, 5)).await;
    let wallet = DefaultWallet::fold(&app.read_stream(&WalletRoot::of(root(1))).await?);
    println!("wallet balance={} held={}", wallet.balance(), wallet.held());
    let table = DefaultTable::fold(&app.read_stream(&TableRoot::of(root(2))).await?);
    println!("table seated={}", table.seated());
    Ok(())
}
