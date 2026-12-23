//! The reactors app: `angzarr_embedded_host::run` reads its angzarr.yaml
//! and the host composes four crates' generated `register`s, each
//! aggregate's, the process manager's and the projector's (angzarr is a
//! library: nothing generated calls another crate's). The projector prints
//! each event it projects; then each stream's events are printed, by type,
//! one line per stream the test checks.

use angzarr_build_reactors_orders_app::domain::PlaceOrder;
use angzarr_embedded::markup::DomainMessage;
use angzarr_embedded::v1::{CommandBook, Cover, Uuid, event_page};
use angzarr_embedded::{CommandBookExt, Sampled, Timestamp, pack, type_name};
use angzarr_embedded_host::App;

/// The id of the `n`th command of the run, and so its correlation: the
/// root of the fulfillment it starts (decision 14.136).
fn command_id(n: u8) -> Uuid {
    Uuid::from_bytes([0xc0 | n; 16])
}

fn cover(aggregate: &str, root: Uuid) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(root),
        edition: None,
    }
}

/// `command` to the orders stream at root `n`, the `n`th command of the
/// run, and everything its events set off done; panics if the command fails.
async fn place(app: &App, n: u8, command: PlaceOrder) {
    let book = CommandBook::command(
        cover("orders", Uuid::from_bytes([n; 16])),
        pack(&command.to_wire()),
    )
    .with_id(command_id(n));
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

/// The events of `aggregate`'s stream at `root`, by type, as one line.
async fn stream(app: &App, aggregate: &str, root: Uuid) -> String {
    let pages = app
        .events(&cover(aggregate, root))
        .await
        .expect("the stream reads");
    let types: Vec<&str> = pages
        .iter()
        .filter_map(|page| match page.body.as_ref() {
            Some(event_page::Body::Event(any)) => Some(type_name(&any.type_url)),
            _ => None,
        })
        .collect();
    format!("{aggregate}: {}", types.join(" "))
}

/// Each stream the `n`th order touched: its order's, its payment's and its
/// fulfillment's.
async fn streams(app: &App, n: u8) {
    let root = Uuid::from_bytes([n; 16]);
    println!("{}", stream(app, "orders", root.clone()).await);
    println!("{}", stream(app, "payments", root).await);
    println!("{}", stream(app, "fulfillment", command_id(n)).await);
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
        |registry| {
            angzarr_build_reactors_orders_app::register(registry)?;
            angzarr_build_reactors_payments_app::register(registry)?;
            angzarr_build_reactors_fulfillment_app::register(registry)?;
            angzarr_build_reactors_app::register(registry)
        },
    )
    .await
    .expect("the app runs");

    // An order placed starts its fulfillment, which takes its payment and
    // records it paid on the order.
    place(&app, 1, PlaceOrder { cents: 30 }).await;
    streams(&app, 1).await;

    // An order of no cents: its payment is declined, and the fulfillment's
    // refusal callback records the decline back on the order.
    place(&app, 2, PlaceOrder { cents: 0 }).await;
    streams(&app, 2).await;
}
