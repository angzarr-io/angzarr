//! A child's channel runs on the host's spawner: the tasks tonic keeps for
//! it (its connection's, its request buffer's) are handed to the spawner
//! the host gave, never spawned on the runtime the channel is made on. And its one
//! connection's end is heard of.

use std::time::Duration;

use test_dir::TestFile;
use tokio::net::UnixListener;
use tokio::runtime::{Builder, Handle};
use tokio::sync::oneshot::error::TryRecvError;
use tokio_stream::wrappers::UnixListenerStream;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::{HealthCheckRequest, HealthCheckResponse};

use super::connect_once;
use crate::attach::Place;
use crate::counted::Counting;

/// Why: angzarr is a library and the host is in control (CLAUDE.md, IoC).
/// A child's channel lives as long as its supervision, and tonic keeps it
/// with tasks of its own; left to tonic, they are `tokio::spawn`ed on
/// whatever runtime the channel is made on. They must be the host's. The
/// host's spawner here runs its tasks on a runtime of its own, not the
/// caller's, so a task the channel spawned past it would be found alive on
/// the caller's runtime.
#[test]
fn a_childs_channel_runs_its_tasks_on_the_hosts_spawner() {
    let host = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("the host's runtime");
    let caller = Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the caller's runtime");
    let socket = TestFile::new("angzarr-rpc-spawn", "c.sock");
    // The child: a health server on the socket, on the host's runtime.
    let listener = host
        .block_on(async { UnixListener::bind(&*socket) })
        .expect("binds");
    let (_reporter, health) = tonic_health::server::health_reporter();
    host.spawn(
        tonic::transport::Server::builder()
            .add_service(health)
            .serve_with_incoming(UnixListenerStream::new(listener)),
    );
    let spawner = Counting::on(host.handle().clone());

    caller.block_on(async {
        let (channel, _ended) = connect_once(&Place::socket(&*socket), spawner.clone())
            .await
            .expect("connects");
        let status = HealthClient::new(channel.clone())
            .check(HealthCheckRequest::default())
            .await
            .expect("answered")
            .into_inner()
            .status;
        assert_eq!(status, ServingStatus::Serving as i32);
        assert!(
            spawner.spawned() >= 2,
            "the connection's task and the buffer's worker, at least: {}",
            spawner.spawned()
        );
        assert_eq!(
            Handle::current().metrics().num_alive_tasks(),
            0,
            "no task of the channel's on the caller's runtime"
        );
        drop(channel);
    });
}

/// Why: a server that closes in good order lets what is open finish and takes nothing new
/// (HTTP/2's GOAWAY). What stays open for good, as a health watch does, would keep the
/// connection for ever, and every call on it fail.
#[tokio::test]
async fn a_connection_that_takes_no_more_calls_has_ended_though_a_call_stays_open_on_it() {
    let socket = TestFile::new("angzarr-rpc-goaway", "c.sock");
    let listener = UnixListener::bind(&*socket).expect("binds");
    let (reporter, health) = tonic_health::server::health_reporter();
    let (close, closes) = tokio::sync::oneshot::channel::<()>();
    let server = tonic::transport::Server::builder().add_service(health);
    let server = server.serve_with_incoming_shutdown(UnixListenerStream::new(listener), async {
        let _ = closes.await;
    });
    tokio::spawn(server);
    let spawner = Counting::on(Handle::current());
    let (channel, mut ended) = connect_once(&Place::socket(&*socket), spawner)
        .await
        .expect("connects");
    let mut health = HealthClient::new(channel);
    let watch = health.watch(HealthCheckRequest::default()).await;
    let mut watch = watch.expect("open").into_inner();
    let status = |now: HealthCheckResponse| now.status;
    let first = watch.message().await.expect("answered").map(status);
    assert_eq!(first, Some(ServingStatus::Serving as i32));
    assert!(ended
        .try_recv()
        .is_err_and(|end| end == TryRecvError::Empty));

    close.send(()).expect("it serves");
    let heard = async {
        while ended.try_recv() == Err(TryRecvError::Empty) {
            let _ = health.check(HealthCheckRequest::default()).await;
        }
    };
    // The first call that is refused meets the old connection, the next needs another.
    let patience = Duration::from_secs(20);
    tokio::time::timeout(patience, heard)
        .await
        .expect("heard of");

    // What was open goes on.
    let unwell = tonic_health::ServingStatus::NotServing;
    reporter.set_service_status("", unwell).await;
    let last = watch.message().await.expect("still open").map(status);
    assert_eq!(last, Some(ServingStatus::NotServing as i32));
}
