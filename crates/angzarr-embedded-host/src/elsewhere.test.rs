use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic_health::pb::HealthCheckRequest;

use super::*;
use crate::TokioTime;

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
    let addresses = move |aggregate: &str| {
        let address = format!("http://{at}/{aggregate}");
        Endpoint::from_shared(address).ok()
    };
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

/// Why: a stream of an aggregate that no address can be made of is nobody's to end or
/// delete. Whoever asked is told which aggregate it is, and is not left to try again.
#[tokio::test]
async fn a_stream_of_an_aggregate_without_an_address_is_not_ended_or_deleted() {
    let elsewhere = Elsewhere::at(|_: &str| None, Arc::new(TokioTime::new()));
    let stream = Some(Cover {
        aggregate: "sto ck".to_string(),
        ..Default::default()
    });
    let within = Deadline::within(Duration::from_secs(5));
    let delete = DeleteStreamRequest {
        stream: stream.clone(),
        ..Default::default()
    };
    let end = EndStreamRequest {
        stream,
        ..Default::default()
    };
    let deleted = elsewhere.delete_stream(&delete, within).await;
    let ended = elsewhere.end_stream(&end, within).await;
    let unknown = coded(&KernelError::Malformed(Malformed::UnknownAggregate {
        aggregate: "sto ck".to_string(),
    }));
    assert_eq!(deleted.expect_err("nobody's"), unknown);
    assert_eq!(ended.expect_err("nobody's"), unknown);
}
