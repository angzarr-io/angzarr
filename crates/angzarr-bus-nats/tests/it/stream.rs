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

/// Why: the stream is live mail, not the log, so the host bounds it. A limit
/// that never reached the server would leave it to fill the disk, and one that
/// dropped the oldest message at the limit would drop unread events in silence.
#[tokio::test]
async fn the_stream_is_bounded_as_the_host_says_and_drops_nothing_to_make_room() {
    let server = NatsServer::start();
    let client = async_nats::connect(server.url()).await.expect("connected");
    let settings = Settings {
        max_age: Duration::from_secs(601),
        max_bytes: 1_000_001,
        max_messages: 1_001,
        ..Settings::default()
    };
    let codec = std::sync::Arc::new(angzarr_bus::Opaque);
    let transport = NatsTransport::new(client.clone(), settings.clone(), codec);
    transport.ensure_stream().await.expect("the stream");
    let context = jetstream::new(client);
    let stream = context.get_stream(&settings.stream).await.expect("made");
    let config = &stream.cached_info().config;
    assert_eq!(config.max_age, settings.max_age);
    assert_eq!(config.max_bytes, settings.max_bytes);
    assert_eq!(config.max_messages, settings.max_messages);
    assert_eq!(config.discard, jetstream::stream::DiscardPolicy::New);
}
