//! The stream `ensure_stream` makes, over a real nats-server: what a host
//! of a cluster sets (replicas, storage, the duplicate window) reaches the
//! server, through a JetStream context the host built.

use std::time::Duration;

use angzarr_bus_nats::{NatsTransport, Settings, StorageType};
use async_nats::jetstream;

use crate::server;

use server::NatsServer;

/// Why: a clustered or leaf-node host sets the stream's replicas, storage
/// and duplicate window, and builds its own JetStream context (a domain,
/// an API prefix); a stream filled from server defaults, over a context
/// the adapter built, would ignore them (IoC audit F22).
#[tokio::test]
async fn the_stream_takes_the_hosts_storage_and_duplicate_window_over_its_context() {
    let server = NatsServer::start();
    let client = async_nats::connect(server.url()).await.expect("connected");
    let context = jetstream::new(client);
    let settings = Settings {
        storage: StorageType::Memory,
        duplicate_window: Duration::from_secs(7),
        replicas: 1,
        ..Settings::default()
    };
    let transport = NatsTransport::with_context(
        context.clone(),
        settings.clone(),
        std::sync::Arc::new(angzarr_bus::Opaque),
    );
    transport.ensure_stream().await.expect("the stream");
    let mut stream = context.get_stream(&settings.stream).await.expect("made");
    let config = stream.info().await.expect("its info").config.clone();
    assert_eq!(config.storage, StorageType::Memory);
    assert_eq!(config.duplicate_window, Duration::from_secs(7));
    assert_eq!(config.num_replicas, 1);
}
