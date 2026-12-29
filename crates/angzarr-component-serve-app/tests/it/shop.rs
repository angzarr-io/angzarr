//! The shop as it is distributed: each component a program that this test starts as
//! Kubernetes would, its input empty from the start and SIGTERM its end, and a
//! coordinator's side that attaches to the four that trade, two over a Unix socket and two
//! over TCP. That side is one App here, in place of a coordinator for each.

use std::io::{BufRead as _, BufReader, Read as _};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::time::Duration;

use angzarr_component_serve_app::domain::{OrderClient, OrderRoot, OrderShort, StockClient};
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::markup::{AggregateRoot as _, decode_message};
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::{Cover, Uuid};
use angzarr_embedded::{Registry, type_name};
use angzarr_embedded_host::{App, Host, Place, TokioSpawn, TokioTime};
use test_dir::TestDir;
use tonic::transport::Endpoint;

use crate::ports::free;

/// Longer than anything here takes: how a broken build fails, never how a test
/// passes.
const SAFETY_NET: Duration = Duration::from_secs(60);

/// A program that somebody else started, killed as it is dropped.
struct Program {
    child: Child,
}

impl Program {
    /// `program`, told to serve `at`.
    fn told(program: &str, at: &str) -> Program {
        let child = Command::new(program)
            .env("ANGZARR_SOCKET", at)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn();
        Program {
            child: child.expect("started"),
        }
    }

    /// Told to stop, as Kubernetes does: how it ended.
    fn terminated(mut self) -> ExitStatus {
        let id = i32::try_from(self.child.id()).expect("a process's id");
        // SAFETY: a signal to a child of this process that is not waited for yet,
        // so its id is still its own.
        let sent = unsafe { libc::kill(id, libc::SIGTERM) };
        assert_eq!(sent, 0, "told to stop");
        self.child.wait().expect("waited for")
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Each component attached to: its name, and where its program serves.
async fn attached<const MANY: usize>(components: [(&str, Place); MANY]) -> Vec<Host> {
    let mut hosts = Vec::new();
    for (name, place) in components {
        let attach = Host::attach(name, place, TokioTime::new());
        let host = tokio::time::timeout(SAFETY_NET, attach.start()).await;
        hosts.push(host.expect("in time").expect("attached"));
    }
    hosts
}

fn id(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

type Shop = Arc<App<Arc<MemoryStore>>>;

/// An order of `quantity` lamps, placed as `n`, once everything that follows it is
/// done: the names of its events, and the last one's event.
async fn ordered(app: &Shop, n: u8, quantity: u32) -> (Vec<String>, angzarr_embedded::Any) {
    let order = OrderClient::new(app.clone()).place_order(OrderRoot::of(id(n)));
    let sent = order
        .item("lamp")
        .quantity(quantity)
        .send(id(n), SAFETY_NET);
    sent.await.expect("placed");
    app.quiet().await;
    let stream = Cover {
        aggregate: "order".to_string(),
        root: Some(id(n)),
        edition: None,
    };
    let pages = app.events(&stream).await.expect("the stream reads");
    let events: Vec<_> = pages.iter().filter_map(page_event).cloned().collect();
    let names = events
        .iter()
        .map(|event| type_name(&event.type_url).to_string());
    (names.collect(), events.last().expect("an event").clone())
}

/// An order that the stock covers is reserved, and its reservation written down; one
/// that it does not cover is refused by the stock, and the order is told how much was
/// left. Every step is another program's. Told to stop, each ends in order.
///
/// Why: this is what a business is asked to write and run, whole: were any step of it
/// lost between two programs, its author could do nothing about it.
#[tokio::test(flavor = "multi_thread")]
async fn the_shop_runs_as_four_programs() {
    let dir = TestDir::new("component-serve-shop");
    let sockets = ["order", "policy"].map(|name| dir.path().join(name).join("c.sock"));
    let [order_at, policy_at] = sockets.each_ref().map(|path| path.to_str().expect("text"));
    let (stock_at, lines_at) = (free().to_string(), free().to_string());
    let order = Program::told(env!("CARGO_BIN_EXE_agg-order"), order_at);
    let policy = Program::told(env!("CARGO_BIN_EXE_policy-order-stock"), policy_at);
    let stock = Program::told(env!("CARGO_BIN_EXE_agg-stock"), &stock_at);
    let program = env!("CARGO_BIN_EXE_projector-stock-reservations");
    let mut lines = Program::told(program, &lines_at);

    let address = |at: &str| {
        let endpoint = Endpoint::from_shared(format!("http://{at}"));
        Place::address(endpoint.expect("an address"))
    };
    let hosts = attached([
        ("order", Place::socket(order_at)),
        ("policy-order-stock", Place::socket(policy_at)),
        ("stock", address(&stock_at)),
        ("projector-stock-reservations", address(&lines_at)),
    ]);
    let hosts = hosts.await;
    let mut registry = Registry::new();
    for host in &hosts {
        host.register(&mut registry).expect("registered");
    }
    let app = App::builder(Arc::new(MemoryStore::new()), registry, TokioTime::new());
    let app = app.spawn_on(Arc::new(TokioSpawn::current())).start().await;
    let app: Shop = Arc::new(app.expect("the App starts"));

    let received = StockClient::new(app.clone()).receive_stock();
    let received = received.item("lamp").quantity(5).send(id(9), SAFETY_NET);
    received.await.expect("received");
    let (events, _) = ordered(&app, 1, 3).await;
    assert_eq!(events, ["shop.v1.OrderPlaced"]);
    let (events, last) = ordered(&app, 2, 4).await;
    assert_eq!(events, ["shop.v1.OrderPlaced", "shop.v1.OrderShort"]);
    let short = decode_message::<OrderShort>(&last).expect("decoded");
    assert_eq!(short.expect("an OrderShort").left, 2);
    app.shutdown(SAFETY_NET).await;

    let output = lines.child.stdout.take().expect("piped");
    for program in [order, policy, stock, lines] {
        assert!(program.terminated().success(), "ended in order");
    }
    let written: Vec<_> = BufReader::new(output).lines().map(Result::unwrap).collect();
    assert_eq!(written, ["reserved 3 of lamp"], "the refused one is none");
}

/// The reactor, a program too, has a receipt printed for an order by the printer, which
/// is no part of the application, and asks it first whether it has.
///
/// Why: what a business does outside is the author's own code in his own program; were
/// its verdict not asked, a crash would have the customer billed twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_receipt_is_printed_by_a_program_outside() {
    let printer_at = free().to_string();
    let printer = Command::new(env!("CARGO_BIN_EXE_printer"))
        .env("PRINTER_LISTEN", &printer_at)
        .stdout(Stdio::piped())
        .spawn();
    let mut printer = Program {
        child: printer.expect("started"),
    };
    let (order_at, reactor_at) = (free().to_string(), free().to_string());
    let _order = Program::told(env!("CARGO_BIN_EXE_agg-order"), &order_at);
    let reactor = Command::new(env!("CARGO_BIN_EXE_reactor-order-receipt"))
        .env("ANGZARR_SOCKET", &reactor_at)
        .env("PRINTER", &printer_at)
        .stdin(Stdio::null())
        .spawn();
    let reactor = Program {
        child: reactor.expect("started"),
    };
    let address = |at: &str| {
        let endpoint = Endpoint::from_shared(format!("http://{at}"));
        Place::address(endpoint.expect("an address"))
    };
    let hosts = attached([
        ("order", address(&order_at)),
        ("reactor-order-receipt", address(&reactor_at)),
    ]);
    let hosts = hosts.await;
    let mut registry = Registry::new();
    for host in &hosts {
        host.register(&mut registry).expect("registered");
    }
    let app = App::builder(Arc::new(MemoryStore::new()), registry, TokioTime::new());
    let app = app.spawn_on(Arc::new(TokioSpawn::current())).start().await;
    let app: Shop = Arc::new(app.expect("the App starts"));
    let (events, _) = ordered(&app, 1, 3).await;
    assert_eq!(events, ["shop.v1.OrderPlaced"]);
    app.shutdown(SAFETY_NET).await;
    assert!(reactor.terminated().success(), "ended in order");

    printer.child.kill().expect("it runs");
    let output = printer.child.stdout.take().expect("piped");
    let written: Vec<_> = BufReader::new(output).lines().map(Result::unwrap).collect();
    let words: Vec<Vec<&str>> = (written.iter())
        .map(|line| line.splitn(3, ' ').collect())
        .collect();
    let [asked, begins, printed] = &words[..] else {
        panic!("{written:?}");
    };
    let receipt = asked[1];
    assert_eq!(*asked, ["asked", receipt, "no"]);
    assert_eq!(*begins, ["begins", receipt, "3 of lamp"]);
    assert_eq!(*printed, ["printed", receipt, "3 of lamp"]);
}

/// A program that is told no place it can serve at fails, and says in words what is
/// to be set, and to what.
///
/// Why: a deployment that got it wrong must see that at once, in the log, not a
/// program that runs and does nothing, nor the name of a type in its source.
#[test]
fn a_program_told_no_place_fails() {
    let mut program = Program::told(env!("CARGO_BIN_EXE_agg-order"), "orders:50051");
    let ended = program.child.wait().expect("waited for");
    let mut said = String::new();
    let mut errors = program.child.stderr.take().expect("piped");
    errors.read_to_string(&mut said).expect("read");
    assert_eq!(ended.code(), Some(1));
    let wanted = "Error: ANGZARR_SOCKET is \"orders:50051\", where nothing can be served: \
                  it takes the absolute path of a socket, as /run/orders/orders.sock, \
                  or an IP address with a port, as 0.0.0.0:50051, and no host name\n";
    assert_eq!(said, wanted);
}
