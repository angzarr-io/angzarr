use angzarr_embedded_host::TokioTime;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic_health::pb::HealthCheckRequest;

use super::*;

/// Why: a machine that is gone does not refuse a connection, it says nothing, and the
/// system waits for it for two minutes and more: a handler would hang as long on one
/// event.
#[test]
fn a_connection_is_given_up_after_five_seconds() {
    let endpoint = noticing(Endpoint::from_static("http://agg-stock:50051"));
    let within = endpoint.get_connect_timeout();
    assert_eq!(within, Some(Duration::from_secs(5)));
}

/// Why: nothing closes the connection to a machine that vanishes while it is called.
/// The call would hang until its time is over, and every later one on it too.
#[tokio::test]
async fn a_machine_that_vanishes_during_a_call_is_noticed_in_a_minute() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bound");
    let at = listener.local_addr().expect("an address");
    let (called, is_called) = oneshot::channel();
    // It greets as an HTTP/2 server does, and never says another word.
    tokio::spawn(async move {
        let (mut connection, _) = listener.accept().await.expect("accepted");
        let settings = [0, 0, 0, 4, 0, 0, 0, 0, 0];
        connection.write_all(&settings).await.expect("sent");
        let read = connection.read_u8().await;
        called.send(read).expect("the test runs");
        std::future::pending::<()>().await;
        drop(connection);
    });
    let told = BTreeMap::from([(
        crate::settings::name::COORDINATOR_ADDRESS.to_string(),
        format!("http://{at}/{{aggregate}}"),
    )]);
    let (addresses, _) = Addresses::told(&told);
    let elsewhere = Elsewhere::at(addresses, Arc::new(TokioTime::new()));
    let channel = elsewhere.channel("stock").expect("an address");
    let mut client = tonic_health::pb::health_client::HealthClient::new(channel);
    let call = tokio::spawn(async move { client.check(HealthCheckRequest::default()).await });
    is_called.await.expect("called").expect("greeted");
    // tokio's clock goes on by itself while nothing is to be done.
    tokio::time::pause();
    let cut_off = tokio::time::timeout(Duration::from_secs(61), call).await;
    let cut_off = cut_off.expect("noticed").expect("ran");
    cut_off.expect_err("nothing answered");
}
