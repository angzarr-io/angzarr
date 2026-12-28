//! The component's own database: opened, waited for while it is away, and migrated on
//! request alone.

use std::str::FromStr as _;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::migrate::Migrations as _;
use angzarr_embedded::{Backoff, SignedDuration, StoreError, Time};
use angzarr_store_postgres::sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use angzarr_store_postgres::{PostgresConnections, PostgresSchema, PostgresStore, Settings};
use coded_diagnostic::Report;

use crate::error::{AppError, Told};
use crate::settings::Store;

/// The pauses between two tries to reach what the program needs: 200 ms, twice as
/// long each time, at most 10 s.
pub const RETRY: Backoff = Backoff {
    initial: SignedDuration::from_millis(200),
    multiplier: 2.0,
    max: SignedDuration::from_secs(10),
    jitter: 0.2,
};

/// How long a call waits for a connection to the database, one that is away among them:
/// its caller is told to send again well before he gives up.
const CONNECTED_WITHIN: Duration = Duration::from_secs(5);

/// The pool of `store`, which connects when it is first used.
pub fn pool(store: &Store) -> Result<PgPool, Report> {
    let options = PgConnectOptions::from_str(&store.at.0);
    let options = options.map_err(|error| Report::of(&AppError::store(&error)))?;
    let pool = PgPoolOptions::new()
        .max_connections(store.connections)
        .acquire_timeout(CONNECTED_WITHIN);
    Ok(pool.connect_lazy_with(options.application_name("angzarr-coordinator")))
}

/// What `ask` answers of the database, asked again while the database is away.
async fn asked<T>(
    time: &dyn Time,
    ask: impl AsyncFn() -> Result<T, StoreError>,
) -> Result<T, Report> {
    let mut failed = 0;
    loop {
        match ask().await {
            Ok(answer) => return Ok(answer),
            Err(error @ StoreError::Unavailable { .. }) => {
                let why = Report::of(&error);
                tracing::warn!(why = %Told(&why), "the database is waited for");
            }
            Err(StoreError::MigrationsPending { pending }) => {
                return Err(Report::of(&AppError::MigrationsPending { pending }));
            }
            Err(error) => return Err(Report::of(&error)),
        }
        time.backoff(&RETRY, failed).await;
        failed = failed.saturating_add(1);
    }
}

/// The store in the database of `pool`, once it is there.
pub async fn opened(pool: &PgPool, time: &dyn Time) -> Result<Arc<PostgresStore>, Report> {
    let connections = PostgresConnections::new(pool.clone());
    let open = async || PostgresStore::open(connections.clone(), Settings::default()).await;
    asked(time, open).await.map(Arc::new)
}

/// The database of `store` brought to this program's migrations; how many it lacked.
pub async fn migrate(store: &Store, time: &dyn Time) -> Result<usize, Report> {
    let pool = pool(store)?;
    let schema = PostgresSchema::new(PostgresConnections::new(pool.clone()));
    let applied = asked(time, async || schema.run().await).await;
    pool.close().await;
    applied.map(|applied| applied.len())
}
