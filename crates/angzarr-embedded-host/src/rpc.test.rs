//! A child's channel runs on the host's spawner: the tasks tonic keeps for
//! it (its connection's, its request buffer's) are handed to the spawner
//! the host gave, never spawned on the runtime the channel is made on.

use test_dir::TestFile;
use tokio::net::UnixListener;
use tokio::runtime::{Builder, Handle};
use tokio_stream::wrappers::UnixListenerStream;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;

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
