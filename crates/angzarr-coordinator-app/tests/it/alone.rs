//! The program with nothing around it: no process, no database, no broker.

use std::net::SocketAddr;
use std::process::Command;
use std::time::Duration;

use angzarr_component_serve_app::domain::{AggregateRoot as _, OrderClient, OrderRoot};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_embedded::v1::Uuid;
use angzarr_embedded_host::{RemoteCoordinator, TokioTime};
use std::sync::Arc;

use crate::program::{COORDINATOR, Lines, Program, channel, free, health, until};

/// A coordinator told of places where nothing is, and its two ports.
fn alone(lines: &Lines) -> (Program, SocketAddr, SocketAddr) {
    let (ordinary, management) = (free(), free());
    let mut command = Command::new(COORDINATOR);
    command
        .env("ANGZARR_SOCKET", "/nowhere/component.sock")
        .env(
            "ANGZARR_STORE_URL",
            format!("postgres://me:secret@{}/shop", free()),
        )
        .env("ANGZARR_EVENT_BUS_URL", format!("nats://{}", free()))
        .env("ANGZARR_LISTEN", ordinary.to_string())
        .env("ANGZARR_MANAGEMENT_LISTEN", management.to_string());
    (Program::started(&mut command, lines), ordinary, management)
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
    let (program, ordinary, management) = alone(&lines);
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
    let refused = sent.send(id, Duration::from_millis(500)).await;
    let refused = refused.expect_err("nobody decides it").to_string();
    assert!(refused.contains("COMPONENT_NOT_REGISTERED"), "{refused}");

    let warned = async || Some(lines.all().join("\n")).filter(|said| said.contains("database"));
    let said = until("its log says what it waits for", warned).await;
    assert!(!said.contains("secret"), "{said}");
    let stopped = tokio::time::timeout(Duration::from_secs(5), program.terminated());
    assert!(stopped.await.expect("at once").success());
}

/// Why: a `preStop` hook hands off the coordinator's work while the business process
/// still runs. The coordinator stops, and the hook ends then; the program stays, for a
/// container that ends during its hook is a failed one, until it is told to go.
#[tokio::test(flavor = "multi_thread")]
async fn a_drained_coordinator_stays_until_it_is_told_to_go() {
    let lines = Lines::default();
    let (mut program, _, management) = alone(&lines);
    until("it is alive", async || {
        health(management, "angzarr-liveness").await
    })
    .await;
    let mut drain = Command::new(COORDINATOR);
    drain.args(["drain", &program.id().to_string()]);
    drain.env("ANGZARR_MANAGEMENT_LISTEN", management.to_string());
    let mut drain = Program::started(&mut drain, &lines);
    assert!(drain.ended().await.success());
    assert_eq!(health(management, "angzarr-liveness").await, None);
    let stayed = tokio::time::timeout(Duration::from_millis(300), program.ended()).await;
    assert!(stayed.is_err(), "it has ended");
    assert!(program.terminated().await.success());
}
