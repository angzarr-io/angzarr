//! The component's store, a database or a schema of one: opened, waited for while the
//! server is away, and migrated on request alone.

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::Arg;
use angzarr_embedded::angzarr_ports::migrate::Migrations as _;
use angzarr_embedded::{Backoff, SignedDuration, StoreError, Time};
use angzarr_store_postgres::sqlx::postgres::{PgPool, PgPoolOptions};
use angzarr_store_postgres::{
    PostgresConnections, PostgresSchema, PostgresStore, PostgresTables, Settings,
};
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
pub fn pool(store: &Store) -> PgPool {
    let options = store.at.0.clone().application_name("angzarr-coordinator");
    let schema = store.schema.iter();
    let options = options.options(schema.map(|name| ("search_path", format!("\"{name}\""))));
    PgPoolOptions::new()
        .max_connections(store.connections)
        .acquire_timeout(CONNECTED_WITHIN)
        .connect_lazy_with(options)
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
                return Err(Report::of(&AppError::migrations_pending(pending)));
            }
            Err(error) => return Err(Report::of(&error)),
        }
        time.backoff(&RETRY, failed).await;
        failed = failed.saturating_add(1);
    }
}

/// The store in the database of `pool`, once it is there.
pub async fn opened(pool: &PgPool, time: Arc<dyn Time>) -> Result<Arc<PostgresStore>, Report> {
    let connections = PostgresConnections::new(pool.clone(), Arc::clone(&time));
    let open = async || PostgresStore::open(connections.clone(), Settings::default()).await;
    asked(&*time, open).await.map(Arc::new)
}

/// Tables of a component's own in the database of `pool`.
pub fn tables(pool: &PgPool, time: Arc<dyn Time>) -> PostgresTables {
    PostgresTables::on(PostgresConnections::new(pool.clone(), time))
}

/// `pool` closed, or left as it is `within` that time: a connection whose database does
/// not answer is not given back.
pub async fn closed(pool: &PgPool, within: Duration, time: &dyn Time) {
    tokio::select! {
        () = pool.close() => {}
        () = time.sleep(within) => {
            tracing::warn!("the database did not answer, and is not waited for");
        }
    }
}

/// What the database says where it denies `error`'s call: the login may not make a schema
/// or a table (insufficient_privilege), or no schema is there, or none that it may use
/// (invalid_schema_name). No wait mends that.
fn denied(error: &StoreError) -> Option<String> {
    let StoreError::Unavailable { cause, .. } = error else {
        return None;
    };
    let said = |wanted: &str| {
        (cause.args.iter()).find_map(|(name, arg)| match arg {
            Arg::Str(text) if *name == wanted => Some(text.as_str()),
            _ => None,
        })
    };
    let is_denied = ["42501", "3F000"].contains(&said("sqlstate")?);
    is_denied.then(|| said("ext_err_txt").unwrap_or_default().to_string())
}

/// The database of `store` brought to this program's migrations, its schema made first if
/// one is named and it is not there; how many it lacked.
pub async fn migrate(store: &Store, time: Arc<dyn Time>) -> Result<usize, Report> {
    let pool = pool(store);
    let schema = PostgresSchema::new(PostgresConnections::new(pool.clone(), Arc::clone(&time)));
    let schema = match &store.schema {
        Some(name) => schema.made_in(name),
        None => schema,
    };
    let ran = asked(&*time, async || match schema.run().await {
        Ok(applied) => Ok(Ok(applied.len())),
        Err(error) => denied(&error).map(Err).ok_or(error),
    });
    let ran = ran.await;
    closed(&pool, CONNECTED_WITHIN, &*time).await;
    ran?.map_err(|said| Report::of(&AppError::migration_denied(&store.at.0, said)))
}

#[cfg(test)]
#[path = "store.test.rs"]
mod tests;
