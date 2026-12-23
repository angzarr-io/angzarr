//! The buy-in on angzarr-embedded: `angzarr_embedded_host::run` reads the
//! app's angzarr.yaml and calls the generated `register`, which wires the
//! wallet, the buy-in (a process manager) and its policy into
//! angzarr-embedded, which dispatches each through angzarr-router. Prints
//! what happened, one line per fact the test checks. The App is async, on
//! the caller's tokio runtime.

use angzarr_build_buyin_app::domain::{Deposit, JoinTable};
use angzarr_build_buyin_app::{adapters, register};
use angzarr_embedded::markup::DomainMessage;
use angzarr_embedded::v1::{CommandBook, Cover, Uuid, event_page};
use angzarr_embedded::{
    Aggregate, CommandBookExt, Payload, ProcessManager, Sampled, Timestamp, pack,
};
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

/// The id of the `n`th command of the run, and so its correlation: the
/// root of the buy-in it starts (decision 14.136).
fn command_id(n: u8) -> Uuid {
    Uuid::from_bytes([0xc0 | n; 16])
}

/// `command` to the `D` stream at `root`, the `n`th command of the run, and
/// everything its events set off done; panics if the command fails.
async fn send<D: Aggregate, C: DomainMessage>(app: &App, n: u8, root: Uuid, command: C) {
    let book =
        CommandBook::command(cover::<D>(root), pack(&command.to_wire())).with_id(command_id(n));
    let sampled = Sampled {
        now: Timestamp {
            seconds: i64::from(n),
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x70 | n; 16]),
    };
    app.handle(book, &sampled)
        .await
        .expect("the command is handled");
    app.quiet().await;
}

/// The state of the `D` stream at `root`: its events, folded.
async fn state<D: Aggregate<State = D> + Default>(app: &App, root: Uuid) -> D {
    let mut state = D::default();
    let stream = cover::<D>(root);
    for page in app.events(&stream).await.expect("the stream reads") {
        let Some(event_page::Body::Event(any)) = page.body.as_ref() else {
            continue;
        };
        let event = D::Event::from_any(any).expect("the event decodes");
        let at = angzarr_embedded::PageContext {
            cover: Some(&stream),
            sequence: page.sequence.expect("a recorded page has its sequence"),
            meta: page.meta.as_ref(),
        };
        D::apply(&mut state, &event, &at);
    }
    state
}

/// The state of the process manager `P`'s instance at `correlation`: its
/// own events, folded.
async fn managed<P: ProcessManager + Default>(app: &App, correlation: Uuid) -> P {
    let mut state = P::default();
    let stream = Cover {
        aggregate: P::AGGREGATE.to_string(),
        root: Some(correlation),
        edition: None,
    };
    for page in app.events(&stream).await.expect("the stream reads") {
        let Some(event_page::Body::Event(any)) = page.body.as_ref() else {
            continue;
        };
        let event = P::Event::from_any(any).expect("the event decodes");
        let at = angzarr_embedded::PageContext {
            cover: Some(&stream),
            sequence: page.sequence.expect("a recorded page has its sequence"),
            meta: page.meta.as_ref(),
        };
        P::apply(&mut state, &event, &at);
    }
    state
}

/// Where the host puts its children's sockets, as the generated `main.rs`
/// chooses: the runtime directory when it fits a socket's path, else `/tmp`.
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

#[tokio::main]
async fn main() {
    let config = concat!(env!("CARGO_MANIFEST_DIR"), "/angzarr.yaml");
    let app = angzarr_embedded_host::run(
        config,
        socket_dir(),
        files(),
        std::sync::Arc::new(angzarr_embedded_host::TokioSpawn::current()),
        register,
    )
    .await
    .expect("the app runs");

    // One command.
    send::<adapters::Wallet, _>(&app, 1, root(1), Deposit { cents: 100 }).await;
    let wallet = state::<adapters::Wallet>(&app, root(1)).await;
    println!("wallet balance={} held={}", wallet.balance(), wallet.held());

    // The buy-in, started by the table's SeatRequested, sends the wallet it
    // names its Hold; the wallet's Held is recorded by the buy-in as BuyInHeld,
    // which BuyInWallet translates into the wallet's CaptureHeld.
    let join = |cents| JoinTable {
        wallet: root(1).value.to_vec(),
        cents,
    };
    send::<adapters::Table, _>(&app, 2, root(2), join(30)).await;
    let wallet = state::<adapters::Wallet>(&app, root(1)).await;
    println!("wallet balance={} held={}", wallet.balance(), wallet.held());
    let table = state::<adapters::Table>(&app, root(2)).await;
    println!("table seated={}", table.seated());
    let buy_in = managed::<adapters::BuyIn>(&app, command_id(2)).await;
    println!("buyin held={} failed={}", buy_in.held(), buy_in.failed());

    // A refusal: the wallet refuses the buy-in's Hold (InsufficientFunds),
    // records nothing, and the buy-in's refusal callback records its failure
    // and sends the wallet RecordBuyInRefused.
    send::<adapters::Table, _>(&app, 3, root(2), join(500)).await;
    let wallet = state::<adapters::Wallet>(&app, root(1)).await;
    println!(
        "wallet balance={} held={} refusals={}",
        wallet.balance(),
        wallet.held(),
        wallet.refusals()
    );
    let buy_in = managed::<adapters::BuyIn>(&app, command_id(3)).await;
    println!("buyin held={} failed={}", buy_in.held(), buy_in.failed());

    // A policy's refusal: the table, holding one player, refuses the next
    // seat (TableFull); WalletTable's refusal callback refunds the wallet.
    send::<adapters::Wallet, _>(&app, 4, root(1), Deposit { cents: 100 }).await;
    send::<adapters::Table, _>(&app, 5, root(2), join(40)).await;
    let wallet = state::<adapters::Wallet>(&app, root(1)).await;
    println!("wallet balance={} held={}", wallet.balance(), wallet.held());
    let table = state::<adapters::Table>(&app, root(2)).await;
    println!("table seated={}", table.seated());
}
