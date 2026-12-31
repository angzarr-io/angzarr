//! The program with nothing around it: no process, no database, no broker.

use std::net::SocketAddr;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use angzarr_component_serve_app::domain::shop::v1::{AggregateRoot as _, OrderClient, OrderRoot};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_embedded::SendOptions;
use angzarr_embedded::v1::Uuid;
use angzarr_embedded_host::{RemoteCoordinator, TokioTime};
use test_dir::TestDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

use crate::COORDINATOR;
use crate::ports::free;
use crate::program::{Lines, Program, channel, health, until};

/// A coordinator told of places where nothing is, but for what `told` says; it ends
/// by itself where it is told what cannot be.
pub fn elsewhere(told: &[(&str, &str)]) -> Command {
    let mut command = Command::new(COORDINATOR);
    let store = format!("postgres://me:secret@{}/shop", free());
    command
        .env("ANGZARR_SOCKET", "/nowhere/component.sock")
        .env("ANGZARR_STORE_URL", store)
        .env("ANGZARR_EVENT_BUS_URL", format!("nats://{}", free()))
        .env("ANGZARR_LISTEN", free().to_string())
        .env("ANGZARR_MANAGEMENT_LISTEN", free().to_string())
        .env("ANGZARR_DRAINED_LISTEN", free().to_string())
        .envs(told.iter().copied());
    command
}

/// One of [`elsewhere`], and its ports.
struct Alone {
    program: Program,
    ordinary: SocketAddr,
    management: SocketAddr,
    drained: SocketAddr,
}

fn alone(lines: &Lines) -> Alone {
    let (ordinary, management, drained) = (free(), free(), free());
    let mut command = elsewhere(&[
        ("ANGZARR_LISTEN", &ordinary.to_string()),
        ("ANGZARR_MANAGEMENT_LISTEN", &management.to_string()),
        ("ANGZARR_DRAINED_LISTEN", &drained.to_string()),
    ]);
    Alone {
        program: Program::started(&mut command, lines),
        ordinary,
        management,
        drained,
    }
}

/// What `command` says, which ends as a failure at once.
async fn refused(command: &mut Command, what: &str) -> String {
    let lines = Lines::default();
    let mut program = Program::started(command, &lines);
    let ended = tokio::time::timeout(Duration::from_secs(10), program.ended()).await;
    let ended = ended.unwrap_or_else(|_| panic!("it runs on: {what}"));
    assert_eq!(ended.code(), Some(1), "{what}");
    let said = async || Some(lines.all().join("\n")).filter(|said| said.contains("angzarr-c"));
    until("it says why", said).await
}

/// Why: an ingester's coordinator that lacks its socket ends with a sentence that says so,
/// once the program has said what it is. A program that ends before it is asked never does,
/// and whoever looks into the log is to find the setting there all the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_missing_socket_is_named_though_no_program_is_there() {
    let lines = Lines::default();
    let _runs = alone(&lines);
    let named = |line: &String| line.contains("ANGZARR_COORDINATOR_SOCKET is not set");
    until("the setting is named", async || {
        lines.all().iter().any(named).then_some(())
    })
    .await;
}

/// Why: a password that was typed into the wrong place, or beside a mistake, would be
/// read by everyone who reads the log; and what the program cannot use must end it, not
/// have it wait for what never comes.
#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_setting_never_shows_a_password() {
    let url = "postgres://me:marker@db:5432/order";
    let variables = [
        "SOCKET",
        "COORDINATOR_SOCKET",
        "EVENT_BUS_URL",
        "COORDINATOR_ADDRESS",
        "COORDINATOR_ADDRESS_STOCK",
        "LISTEN",
        "MANAGEMENT_LISTEN",
        "DRAINED_LISTEN",
        "EVENT_BUS_NAME",
        "STORE_CONNECTIONS",
        "STORE_SCHEMA",
        "LOGIC_WITHIN",
        "STOP_WITHIN",
        "LOG",
    ];
    let misplaced = variables.map(|variable| (variable, url));
    let mistyped = [
        ("SOCKET", "me:marker@db:5432"),
        ("COORDINATOR_ADDRESS", "http://me:marker@{aggregate}:1"),
        ("COORDINATOR_ADDRESS_STOCK", "http://me:marker@stock:1"),
        ("LISTEN", "me:marker@db:5432"),
        ("STORE_URL", "mysql://me:marker@db/order"),
        ("STORE_URL", "postgres://me@db/order?pasword=marker"),
        ("STORE_URL", "postgres://me@db/order?sslmode=marker"),
        ("STORE_URL", "postgres://me:marker@db/order?sslmode=require"),
        ("STORE_URL", "postgres://me:marker@db:port/order"),
        ("STORE_URL", "postgres://me:12/marker@db/order"),
        ("STORE_URL", "postgres://me:12#marker@db/order"),
        ("EVENT_BUS_URL", "kafka://me:marker@bus"),
        ("EVENT_BUS_URL", "nats://me:marker@bus:port"),
        ("EVENT_BUS_URL", "nats://me:marker@bus,kafka://bus"),
        ("EVENT_BUS_URL", "amqp://me:marker@bus:port"),
        ("EVENT_BUS_URL", "amqp://me:12/marker@bus"),
        ("EVENT_BUS_URL", "amqp://me@bus?auth_mechanism=marker"),
        ("EVENT_BUS_URL", "amqp://me@bus?heartbeat=marker"),
    ];
    for (variable, value) in misplaced.into_iter().chain(mistyped) {
        let variable = format!("ANGZARR_{variable}");
        let what = format!("{variable}={value}");
        let said = refused(&mut elsewhere(&[(&variable, value)]), &what).await;
        assert!(!said.contains("marker"), "{what}: {said}");
        assert!(said.contains(&variable), "{what}: {said}");
    }
    for asked in [
        &[url][..],
        &["migrate", url],
        &["drain", url],
        &["drain", "me:marker@db"],
    ] {
        let said = refused(elsewhere(&[]).args(asked), &asked.join(" ")).await;
        assert!(!said.contains("marker"), "{asked:?}: {said}");
    }
}

/// Why: the driver writes a line of the user's password file that it cannot read to the
/// log as it is, the password in it.
#[tokio::test]
async fn a_password_file_that_cannot_be_read_is_not_shown() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = TestDir::new("coordinator-pgpass");
    let file = dir.path().join("pgpass");
    std::fs::write(&file, "marker\n").expect("written");
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).expect("set");
    let store = format!("postgres://me@{}/shop", free());
    let lines = Lines::default();
    let mut command = elsewhere(&[("ANGZARR_STORE_URL", &store)]);
    command.env("PGPASSFILE", &file);
    let _program = Program::started(&mut command, &lines);
    let waits = async || Some(lines.all().join("\n")).filter(|said| said.contains("database"));
    let said = until("it waits for the database", waits).await;
    assert!(!said.contains("marker"), "{said}");
}

/// Why: a port that another program has ends this one with one sentence. An alert that
/// a listener ended, of the port that it had already, would send an operator the wrong
/// way.
#[tokio::test]
async fn a_port_that_is_taken_is_all_that_is_told() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("bound");
    let at = taken.local_addr().expect("an address").to_string();
    let mut command = elsewhere(&[("ANGZARR_MANAGEMENT_LISTEN", &at)]);
    let said = refused(&mut command, "a port that is taken").await;
    assert!(said.contains(&at), "{said}");
    assert!(!said.contains("listener ended"), "{said}");
}

/// Why: as the first process of a container, which `migrate` is in a job of its own, a
/// program that does not listen for SIGTERM never gets it: the job could be ended only
/// by force, half a minute later. It says that the work is not done.
#[tokio::test]
async fn a_migration_that_waits_ends_when_it_is_told_to() {
    let lines = Lines::default();
    let mut program = Program::started(elsewhere(&[]).arg("migrate"), &lines);
    let waits = async || {
        lines
            .all()
            .iter()
            .any(|said| said.contains("database"))
            .then_some(())
    };
    until("it waits for the database", waits).await;
    assert!(program.runs(), "it waits on");
    let ended = tokio::time::timeout(Duration::from_secs(5), program.terminated());
    assert_eq!(ended.await.expect("at once").code(), Some(1), "by itself");
}

/// Why: an operator who has set nothing yet, or something wrong, reads in the log all
/// that he has to set, in words, and never his password.
#[tokio::test]
async fn a_program_told_too_little_says_all_that_is_missing_and_ends() {
    let lines = Lines::default();
    let mut command = Command::new(COORDINATOR);
    command.env("ANGZARR_STORE_URL", "mysql://me:secret@db");
    command.env("ANGZARR_STOP_WITHIN", "soon");
    let mut program = Program::started(&mut command, &lines);
    assert_eq!(program.ended().await.code(), Some(1));
    let said = until("four sentences", async || {
        Some(lines.all()).filter(|said| said.len() == 4)
    });
    let said = said.await;
    let named = ["SOCKET", "STORE_URL", "EVENT_BUS_URL", "STOP_WITHIN"];
    for (said, named) in said.iter().zip(named) {
        assert!(
            said.starts_with(&format!("angzarr-coordinator: ANGZARR_{named} is ")),
            "{said}"
        );
        assert!(!said.contains("secret"), "{said}");
    }
}

/// Why (C-0562, C-1185): Kubernetes starts the business process only once the sidecar
/// is alive, so a coordinator is that before its process, its database or its broker
/// is there; it is not ready; a caller is told to come again; and a stop ends it at
/// once, for there is nothing to wait for.
#[tokio::test(flavor = "multi_thread")]
async fn a_coordinator_without_anything_is_alive_and_not_ready() {
    let lines = Lines::default();
    let Alone {
        program,
        ordinary,
        management,
        ..
    } = alone(&lines);
    let alive = until("it is alive", async || {
        health(management, "angzarr-liveness").await
    });
    assert!(alive.await);
    assert_eq!(health(management, "angzarr-readiness").await, Some(false));

    let client = CommandHandlerCoordinatorServiceClient::new(channel(ordinary));
    let time = Arc::new(TokioTime::new());
    let orders = OrderClient::new(RemoteCoordinator::new("order", client, time));
    let id = Uuid::from_bytes([1; 16]);
    let order = orders.place_order(OrderRoot::of(id.clone()));
    let sent = order.item("lamp").quantity(1);
    let refused = sent
        .send_with(SendOptions::new(id).within(Duration::from_millis(500)))
        .await;
    let refused = refused.expect_err("nobody decides it").to_string();
    assert!(refused.contains("COMPONENT_NOT_REGISTERED"), "{refused}");

    let warned = async || Some(lines.all().join("\n")).filter(|said| said.contains("database"));
    let said = until("its log says what it waits for", warned).await;
    assert!(!said.contains("secret"), "{said}");
    let stopped = tokio::time::timeout(Duration::from_secs(5), program.terminated());
    assert!(stopped.await.expect("at once").success());
}

/// A server that lets everybody in as Postgres does, and answers nothing that it is then
/// asked: where it is, and told once it was asked something.
async fn silent_database() -> (SocketAddr, mpsc::UnboundedReceiver<()>) {
    let listens = TcpListener::bind("127.0.0.1:0").await.expect("bound");
    let at = listens.local_addr().expect("an address");
    let (asked, is_asked) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((mut caller, _)) = listens.accept().await {
            let asked = asked.clone();
            tokio::spawn(async move {
                let mut said = [0; 4096];
                // Who he is; and he is in.
                let who = caller.read(&mut said).await;
                assert!(who.is_ok_and(|read| read > 0), "he says who he is");
                let is_in = b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I";
                caller.write_all(is_in).await.expect("answered");
                while caller.read(&mut said).await.is_ok_and(|read| read > 0) {
                    let _ = asked.send(());
                }
            });
        }
    });
    (at, is_asked)
}

/// Why: the pod has a fixed time for its whole stop, in which the business process ends
/// too. A stop that waited for a database that does not answer would use that up, and the
/// process would be killed in its work. Whether the log says that the database was given up
/// depends on what was open as its pool closed (`src/store.test.rs` has each order).
#[tokio::test(flavor = "multi_thread")]
async fn a_database_that_does_not_answer_holds_up_no_stop() {
    let (at, mut asked) = silent_database().await;
    let store = format!("postgres://me:secret@{at}/shop?sslmode=disable");
    let told = [
        ("ANGZARR_STORE_URL", store.as_str()),
        ("ANGZARR_STOP_WITHIN", "100ms"),
    ];
    let lines = Lines::default();
    let program = Program::started(&mut elsewhere(&told), &lines);
    asked.recv().await.expect("it asks its database");
    let stops = Instant::now();
    assert!(program.terminated().await.success());
    // A second for each of what it lets go of, as the time for the work is over.
    let took = stops.elapsed();
    assert!(took < Duration::from_secs(4), "{took:?}");
}

/// Why: a `preStop` hook hands off the coordinator's work while the business process
/// still runs. The coordinator stops, and the hook ends then; the program stays, for a
/// container that ends during its hook is a failed one, until it is told to go. The
/// business process's own hook asks when that is, before or after: it must hold the
/// process neither shorter than the coordinator needs it nor any longer.
#[tokio::test(flavor = "multi_thread")]
async fn a_drained_coordinator_stays_until_it_is_told_to_go() {
    let lines = Lines::default();
    let Alone {
        mut program,
        management,
        drained,
        ..
    } = alone(&lines);
    until("it is alive", async || {
        health(management, "angzarr-liveness").await
    })
    .await;
    let mut waiting = asked(drained).await;
    let early = tokio::time::timeout(Duration::from_millis(300), answer(&mut waiting)).await;
    assert!(early.is_err(), "told before it is drained: {early:?}");
    let mut drain = Command::new(COORDINATOR);
    drain.args(["drain", &program.id().to_string()]);
    drain.env("ANGZARR_MANAGEMENT_LISTEN", management.to_string());
    let mut drain = Program::started(&mut drain, &lines);
    assert!(drain.ended().await.success());
    assert_eq!(health(management, "angzarr-liveness").await, None);
    assert!(answer(&mut waiting).await.starts_with("HTTP/1.1 200 "));
    let mut late = asked(drained).await;
    assert!(answer(&mut late).await.starts_with("HTTP/1.1 200 "));
    let stayed = tokio::time::timeout(Duration::from_millis(300), program.ended()).await;
    assert!(stayed.is_err(), "it has ended");
    assert!(program.terminated().await.success());
}

/// What the business process's `preStop` hook asks at `drained`.
async fn asked(drained: SocketAddr) -> TcpStream {
    let mut asking = TcpStream::connect(drained).await.expect("it listens");
    let request = format!("GET /drained HTTP/1.1\r\nHost: {drained}\r\n\r\n");
    asking.write_all(request.as_bytes()).await.expect("sent");
    asking
}

/// All that it is answered.
async fn answer(asking: &mut TcpStream) -> String {
    let mut answer = String::new();
    asking.read_to_string(&mut answer).await.expect("read");
    answer
}
