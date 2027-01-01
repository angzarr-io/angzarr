//! The two ports of an application: none unless a setting names one, a client's calls on the
//! one and an operator's on the other, and both closed with the application.

use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;

use angzarr_app::{App, HostError, TokioTime, on_file};
use angzarr_build_buyin_app::default_wallet::DefaultWallet;
use angzarr_build_buyin_app::domain::{Wallet as _, WalletClient};
use angzarr_embedded::markup::Client;
use angzarr_embedded::testing::Logged;
use angzarr_embedded::{Answer, KernelError, coded_diagnostic::Diagnostic as _, log, read_stream};
use angzarr_proto_transport_distributed::v1::GetRuntimeReadinessRequest;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_grpc::Client as OverGrpc;
use angzarr_proto_transport_distributed::v1::readiness_admin_service_client::ReadinessAdminServiceClient;
use angzarr_store_remote::RemoteStore;
use test_dir::TestDir;
use tonic::transport::{Channel, Endpoint};

use crate::{alice, balance, components, deposit};

/// A free port of this machine's.
const FREE: &str = "127.0.0.1:0";

/// The application over the file in `folder`, `given` its variables.
async fn over(folder: &TestDir, given: &[(&str, &str)]) -> Result<App, HostError> {
    let app = on_file(folder.join("angzarr.yaml"));
    let given = given.iter().copied();
    app.env(given).with(components()).start().await
}

async fn channel(to: Option<SocketAddr>) -> Channel {
    let to = to.expect("a port is open");
    let endpoint = Endpoint::from_shared(format!("http://{to}")).expect("a uri");
    endpoint.connect().await.expect("it connects")
}

/// `app` as a client in another program has it.
async fn from_outside(app: &App) -> WalletClient {
    let service = CommandHandlerCoordinatorServiceClient::new(channel(app.listens_on()).await);
    let time = Arc::new(TokioTime::new());
    WalletClient::new(Client::from(OverGrpc::new("wallet", service, time)))
}

/// Why: a port is a hole in the application's wall. Without a setting there is none, and
/// nothing is warned of.
#[tokio::test]
async fn an_application_answers_on_no_port_unless_it_is_told_one() {
    let folder = TestDir::new("angzarr-app-ports");
    let logged = Logged::new();
    let app = logged.during(over(&folder, &[])).await.expect("it starts");
    assert_eq!(
        (app.listens_on(), app.management_listens_on()),
        (None, None)
    );
    assert!(logged.of(log::CONFIG).is_empty());
    app.stop().await.expect("closed");
}

/// Why: with one variable, a client in another program does what one in this program does:
/// it sends a command, which is recorded, and is told a refusal as the refusal that it is.
/// Nobody wrote a line for it, or an `expose`.
#[tokio::test]
async fn a_client_in_another_program_sends_its_commands_to_the_port() {
    let folder = TestDir::new("angzarr-app-ports");
    let app = over(&folder, &[("ANGZARR_LISTEN", FREE)]).await;
    let app = app.expect("it starts");
    assert_eq!(app.management_listens_on(), None);
    let wallets = from_outside(&app).await;
    let sent = wallets.deposit(alice()).cents(500).send([1; 16]).await;
    sent.expect("taken").accepted().expect("accepted");
    assert_eq!(balance(&app).await, 500);
    let hold = wallets.hold(alice()).cents(501).buy_in(vec![1]);
    let Answer::Refused(why) = hold.send([2; 16]).await.expect("taken") else {
        panic!("there is less in it");
    };
    assert!(format!("{why:?}").contains("InsufficientFunds"), "{why:?}");
    app.stop().await.expect("closed");
}

/// Why (ruling 878): a client in another program that shows a stream had to ask for its
/// pages and decode them. By its root it has the events that the application itself has,
/// and folds them alike; none of a stream that nobody wrote to. An application that is
/// gone is an error, and no empty stream.
#[tokio::test]
async fn a_client_in_another_program_reads_a_stream_as_the_application_does() {
    let folder = TestDir::new("angzarr-app-ports");
    let app = over(&folder, &[("ANGZARR_LISTEN", FREE)]).await;
    let app = app.expect("it starts");
    let store = RemoteStore::new(channel(app.listens_on()).await);
    assert_eq!(read_stream(&store, &alice()).await, Ok(vec![]));

    deposit(&app, 1, 500).await.expect("taken");
    deposit(&app, 2, 30).await.expect("taken");
    let events = read_stream(&store, &alice()).await.expect("read");
    assert_eq!(events, app.read_stream(&alice()).await.expect("read"));
    assert_eq!(DefaultWallet::fold(&events).balance(), 530);

    app.stop().await.expect("closed");
    let gone = read_stream(&store, &alice()).await;
    assert!(matches!(gone, Err(KernelError::Store(_))), "{gone:?}");
}

/// Why: whoever runs it asks it whether it is ready, on a port of its own that no client is
/// told of. What the file says does as a variable does.
#[tokio::test]
async fn an_operator_asks_on_a_port_of_its_own() {
    let folder = TestDir::new("angzarr-app-ports");
    let text = format!("management_listen: {FREE}\n");
    std::fs::write(folder.join("angzarr.yaml"), text).expect("written");
    let app = over(&folder, &[]).await.expect("it starts");
    assert_eq!(app.listens_on(), None);
    let channel = channel(app.management_listens_on()).await;
    let mut admin = ReadinessAdminServiceClient::new(channel);
    let asked = admin.get_runtime_readiness(GetRuntimeReadinessRequest {});
    let answered = asked.await.expect("answered").into_inner();
    assert!(answered.failures.is_empty(), "{answered:?}");
    app.stop().await.expect("closed");
}

/// Why: nothing on the ports is encrypted and nobody is asked who they are, so whoever reads
/// the log of an application that has one is told, and where it is open.
#[tokio::test]
async fn an_open_port_is_warned_of_in_the_log() {
    let folder = TestDir::new("angzarr-app-ports");
    let given = [
        ("ANGZARR_LISTEN", FREE),
        ("ANGZARR_MANAGEMENT_LISTEN", FREE),
    ];
    let logged = Logged::new();
    let app = logged.during(over(&folder, &given)).await;
    let app = app.expect("it starts");
    let lines = logged.of(log::CONFIG);
    let [line] = &lines[..] else {
        panic!("one line: {lines:?}");
    };
    // A stranger can say what a policy or the scheduler alone should, and is not refused.
    let said = line.field("message").expect("a message");
    assert!(said.contains("facts") && said.contains("alarm"), "{said}");
    let at = |address: Option<SocketAddr>| address.map(|address| address.to_string());
    assert_eq!(line.field("listen"), at(app.listens_on()).as_deref());
    let management = line.field("management_listen");
    assert_eq!(management, at(app.management_listens_on()).as_deref());
    app.stop().await.expect("closed");
}

/// Why: whoever starts a program that then says nothing does not know whether it hangs,
/// nor why no client reaches it.
#[tokio::test]
async fn a_start_ends_with_the_word_that_it_runs_and_where() {
    let folder = TestDir::new("angzarr-app-ports");
    for (given, open) in [(&[][..], false), (&[("ANGZARR_LISTEN", FREE)], true)] {
        let logged = Logged::new();
        let app = logged.during(over(&folder, given)).await;
        let app = app.expect("it starts");
        let lines = logged.of(log::RUNNING);
        let [line] = &lines[..] else {
            panic!("one line: {lines:?}");
        };
        let at = app.listens_on().map(|address| address.to_string());
        assert_eq!(line.field("listen"), at.as_deref());
        assert_eq!(line.field("management_listen"), None);
        let said = line.field("message").expect("a message");
        assert_eq!(said.contains("no port"), !open, "{said}");
        app.stop().await.expect("closed");
    }
}

/// Why: whoever opens the port may still keep an aggregate to himself: what `expose` says
/// holds, for reading and writing alike.
#[tokio::test]
async fn an_aggregate_that_is_kept_back_is_not_reached_by_the_port() {
    let folder = TestDir::new("angzarr-app-ports");
    let given = [
        ("ANGZARR_LISTEN", FREE),
        ("ANGZARR_COMPONENTS_WALLET_EXPOSE", "none"),
    ];
    let app = over(&folder, &given).await.expect("it starts");
    let wallets = from_outside(&app).await;
    let sent = wallets.deposit(alice()).cents(500).send([1; 16]).await;
    assert!(sent.is_err(), "it is not reached");
    // From within, it is.
    deposit(&app, 1, 500).await.expect("taken");
    assert_eq!(balance(&app).await, 500);
    app.stop().await.expect("closed");
}

/// Why: a second start of the same program finds its port taken. It must end there, before
/// it touches the database that the first one works on, and name the setting to change.
#[tokio::test]
async fn a_port_that_is_taken_ends_the_start_before_a_database_is_opened() {
    let taken = TcpListener::bind(FREE).expect("bound");
    let address = taken.local_addr().expect("an address").to_string();
    for variable in ["ANGZARR_LISTEN", "ANGZARR_MANAGEMENT_LISTEN"] {
        let folder = TestDir::new("angzarr-app-ports");
        let refused = over(&folder, &[(variable, &address)]).await;
        let refused = refused.err().expect("the port is taken");
        let HostError::ByVariable { variables, cause } = &refused else {
            panic!("{refused:?}");
        };
        assert_eq!(variables, variable);
        assert_eq!(cause.code(), "angzarr-embedded-host-port");
        let told = format!("{refused:?}");
        assert!(told.contains(&address), "which port: {told}");
        assert!(!folder.join("angzarr.db").exists(), "{variable}");
    }
}

/// Why: a program that stopped has let go of its ports, also of one that a client is still
/// connected to, or it could not be started again in its place.
#[tokio::test]
async fn a_stop_closes_the_ports() {
    let folder = TestDir::new("angzarr-app-ports");
    let given = [
        ("ANGZARR_LISTEN", FREE),
        ("ANGZARR_MANAGEMENT_LISTEN", FREE),
    ];
    let app = over(&folder, &given).await.expect("it starts");
    let wallets = from_outside(&app).await;
    let _operator = channel(app.management_listens_on()).await;
    let open = [app.listens_on(), app.management_listens_on()];
    app.stop().await.expect("closed");
    for address in open.into_iter().flatten() {
        TcpListener::bind(address).expect("the port is free again");
    }
    let sent = wallets.deposit(alice()).cents(500).send([1; 16]).await;
    assert!(sent.is_err(), "nobody is there");
}
