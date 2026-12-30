//! The ingester's program and the bank that it reads, each a program here, and the
//! ingester's coordinator played behind its socket.

use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use angzarr_component_serve_app::bank::Bank;
use angzarr_component_serve_app::domain::shop::v1::RecordPaid;
use angzarr_coordinator_grpc::{Listener, Running, Server};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::ingest_service_grpc;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::ingest_service_server::IngestServiceServer;
use angzarr_embedded::testing::Intake;
use angzarr_embedded::v1::Uuid;
use angzarr_embedded_host::{TokioSpawn, TokioTime};
use test_dir::TestDir;

use crate::ports::free;

/// How a broken build fails, never how a test passes.
const SAFETY_NET: Duration = Duration::from_secs(60);

/// A program, killed as it is dropped.
struct Program(Child);

impl Program {
    fn started(command: &mut Command) -> Program {
        Program(command.stdin(Stdio::null()).spawn().expect("started"))
    }

    /// Whether it ended well, once it has.
    async fn ended(&mut self) -> bool {
        until("a program ends", async || {
            self.0.try_wait().expect("waited for")
        })
        .await
        .success()
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn until<T>(what: &str, mut seen: impl AsyncFnMut() -> Option<T>) -> T {
    let looked = async {
        loop {
            if let Some(seen) = seen().await {
                return seen;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let seen = tokio::time::timeout(SAFETY_NET, looked).await;
    seen.unwrap_or_else(|_| panic!("not in time: {what}"))
}

/// The bank's program, asked at `at`.
async fn bank(at: SocketAddr) -> (Program, Bank) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_bank"));
    let program = Program::started(command.env("BANK_LISTEN", at.to_string()));
    let bank = Bank::at(at.to_string());
    until("the bank opens", async || bank.after(None).await.ok()).await;
    (program, bank)
}

/// `intake` behind the socket `at`.
async fn behind(at: &std::path::Path, intake: &Intake) -> Running {
    let service = ingest_service_grpc::Server(Arc::new(intake.clone()));
    let (spawn, time) = (Arc::new(TokioSpawn::current()), Arc::new(TokioTime::new()));
    let server = Server::builder(spawn, time).add_service(IngestServiceServer::new(service));
    let bound = server.listen(Listener::uds(at)).bind().await;
    bound.expect("bound")
}

/// Why (784): the program is its author's, so nobody but he can see to it that it reads on
/// from where angzarr says that the statement stands, stays while its bank is gone, or what is
/// confirmed already could wait for the bank too, and ends well when it is told to stop.
#[tokio::test(flavor = "multi_thread")]
async fn the_statement_is_read_on_from_where_it_stands_though_the_bank_was_gone() {
    let dir = TestDir::new("shop-payments");
    let [own, coordinator] =
        ["own", "coordinator"].map(|name| dir.path().join(name).join("c.sock"));
    let at = free();
    let (_program, bank) = bank(at).await;
    let order = Uuid::from_bytes([7; 16]);
    for (payment, cents) in [("t-1", 100), ("t-2", 250)] {
        let paid = bank.is_paid(payment, &order, cents);
        paid.await.expect("told");
    }
    let intake = Intake::new().standing_at("statement", 1_u64);
    let _coordinator = behind(&coordinator, &intake).await;
    let mut ingester = Command::new(env!("CARGO_BIN_EXE_ingester-bank-payments"));
    ingester
        .env("ANGZARR_SOCKET", &own)
        .env("ANGZARR_COORDINATOR_SOCKET", &coordinator)
        .env("BANK", at.to_string());

    let mut program = Program::started(&mut ingester);
    let stands = async |at: u64| {
        let what = format!("the statement stands at {at}");
        until(&what, async || {
            (intake.position::<u64>("statement") == Some(at)).then_some(())
        })
        .await;
    };
    stands(2).await;
    let paid = |taken: Vec<angzarr_embedded::testing::TakenIn<RecordPaid>>| -> Vec<u32> {
        taken.iter().map(|taken| taken.fact.cents).collect()
    };
    assert_eq!(paid(intake.facts()), [250], "the first was read before");

    bank.is_closed(true).await.expect("told");
    // Longer than from one question to the next.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let ended = program.0.try_wait().expect("waited for");
    assert_eq!(ended, None, "it waits for the bank");
    bank.is_closed(false).await.expect("told");
    bank.is_paid("t-3", &order, 40).await.expect("told");
    stands(3).await;
    assert_eq!(paid(intake.facts()), [250, 40]);

    let id = i32::try_from(program.0.id()).expect("a process's id");
    // SAFETY: a signal to a child of this process that is not waited for yet, so its id is
    // still its own.
    assert_eq!(unsafe { libc::kill(id, libc::SIGTERM) }, 0);
    assert!(program.ended().await, "told to stop, it ends well");
}
