//! An application with an angzarr.yaml: the buy-in's own, its store a file.

use std::sync::Arc;

use angzarr_app::file_system::Os;
use angzarr_app::{TokioSpawn, TokioTime, os};
use test_dir::TestDir;

use crate::{balance, components, deposit};

/// Why: the config says where the store is, and what one program wrote the next one is to
/// find there. The application that `run` hands out is the one that `on_file` does: the
/// same clients call it, and the same stop closes its file.
#[tokio::test]
async fn an_application_of_a_config_finds_its_events_again() {
    let folder = TestDir::new("angzarr-app-config");
    let config = include_str!("../../../angzarr-build-buyin-app/angzarr.yaml");
    assert!(config.contains("in_memory: true"), "{config}");
    let config = config.replace("in_memory: true", "path: shop.db");
    std::fs::write(folder.join("angzarr.yaml"), config).unwrap();
    let run = async || {
        let files = Os::new(os::host(), folder.path()).unwrap();
        let spawn = Arc::new(TokioSpawn::current());
        let (config, time) = (folder.join("angzarr.yaml"), TokioTime::new());
        let app = angzarr_app::run(config, "/tmp", Arc::new(files), spawn, time, components());
        app.await.expect("it runs")
    };
    let app = run().await;
    deposit(&app, 1, 500).await.unwrap();
    app.stop().await.expect("closed");
    let app = run().await;
    assert_eq!(balance(&app).await, 500);
    app.stop().await.expect("closed");
}
