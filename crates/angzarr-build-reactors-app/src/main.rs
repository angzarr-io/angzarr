//! The reactors app: `angzarr_embedded_host::run` reads its angzarr.yaml and
//! the host composes three crates' generated `Components`, each aggregate's and
//! the projector's (angzarr is a library: nothing generated calls another
//! crate's). The projector prints each event it projects; then each stream's
//! events are printed, by type, one line per stream the test checks.

use angzarr_build_reactors_orders_app::domain::{PlaceOrder, RecordPaid};
use angzarr_build_reactors_payments_app::domain::TakePayment;
use angzarr_embedded::markup::DomainMessage;
use angzarr_embedded::v1::{CommandBook, Cover, FactOrigin, ReferenceBook, Uuid, event_page};
use angzarr_embedded::{
    CommandBookExt, Misconfigured, ReferenceBookExt, Registry, pack, type_name,
};
use angzarr_embedded_host::App;

fn cover(aggregate: &str, root: Uuid) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(root),
        edition: None,
    }
}

/// The root of the `n`th order, its payment's too.
fn order(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

/// The id of the run's `n`th command.
fn command_id(n: u8) -> Uuid {
    Uuid::from_bytes([0x70 | n; 16])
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

/// The three crates' components, each crate's its own.
fn composed(registry: &mut Registry) -> Result<(), Misconfigured> {
    use angzarr_build_reactors_app::default_ledger_view::DefaultLedgerView;
    use angzarr_build_reactors_orders_app::default_orders::DefaultOrders;
    use angzarr_build_reactors_payments_app::default_payments::DefaultPayments;
    registry
        .with(angzarr_build_reactors_orders_app::Components {
            orders: DefaultOrders::default(),
        })?
        .with(angzarr_build_reactors_payments_app::Components {
            payments: DefaultPayments::default(),
        })?
        .with(angzarr_build_reactors_app::Components {
            ledger_view: DefaultLedgerView::default(),
        })?;
    Ok(())
}

#[tokio::main]
async fn main() {
    let config = concat!(env!("CARGO_MANIFEST_DIR"), "/angzarr.yaml");
    let app = angzarr_embedded_host::run(
        config,
        socket_dir(),
        files(),
        std::sync::Arc::new(angzarr_embedded_host::TokioSpawn::current()),
        angzarr_embedded_host::TokioTime::new(),
        composed,
    )
    .await
    .expect("the app runs");

    // Each input is the application's own, its aggregate's crate's type.
    let place = CommandBook::command(
        cover("orders", order(1)),
        pack(&PlaceOrder { cents: 30 }.to_wire()),
    )
    .with_id(command_id(1));
    let placed = app.handle(place).await;
    placed.expect("the order is placed");
    // No order crosses streams: the projector is done with this one first.
    app.quiet().await;
    let take = CommandBook::command(
        cover("payments", order(1)),
        pack(&TakePayment { cents: 30 }.to_wire()),
    )
    .with_id(command_id(2));
    let taken = app.handle(take).await;
    taken.expect("the payment is taken");
    app.quiet().await;
    let paid = ReferenceBook::fact(
        cover("orders", order(1)),
        pack(&RecordPaid { cents: 30 }.to_wire()),
        FactOrigin {
            external_id: "payment-1".to_string(),
            description: "the payment provider".to_string(),
        },
    );
    let recorded = app.record(paid).await;
    recorded.expect("the fact is recorded");
    app.quiet().await;

    println!("{}", stream(&app, "orders", order(1)).await);
    println!("{}", stream(&app, "payments", order(1)).await);
}
