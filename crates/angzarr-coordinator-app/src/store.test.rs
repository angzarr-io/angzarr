//! A stop beside a database that has fallen silent, in each order of the two. Each runs on
//! one thread, where what is spawned waits until the test does: no order is left to how
//! fast the machine is.

use std::net::SocketAddr;
use std::pin::Pin;

use angzarr_embedded::{BoxFuture, Timestamp};
use angzarr_embedded_host::TokioTime;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tracing_subscriber::layer::SubscriberExt as _;

use super::*;
use crate::log::tests::Kept;
use crate::secret::Secret;

/// How a hang fails here, never how a test passes.
const SAFETY_NET: Duration = Duration::from_secs(60);

/// The time for the stop: over as it begins, or never.
struct Gives {
    is_over: bool,
}

impl Time for Gives {
    fn sleep(&self, _: Duration) -> BoxFuture<'_, ()> {
        match self.is_over {
            true => Box::pin(std::future::ready(())),
            false => Box::pin(std::future::pending()),
        }
    }

    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }

    fn draw(&self) -> f64 {
        0.0
    }
}

/// A server that answers each caller so often, first that he is in, and then nothing: its
/// pool, and told of each thing that it hears.
async fn silent(answers: usize) -> (PgPool, mpsc::UnboundedReceiver<()>) {
    let listens = TcpListener::bind("127.0.0.1:0").await.expect("bound");
    let at: SocketAddr = listens.local_addr().expect("an address");
    let (hears, heard) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((mut caller, _)) = listens.accept().await {
            let hears = hears.clone();
            tokio::spawn(async move {
                let mut said = [0; 4096];
                let is_in: &[u8] = b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I";
                let is_ready: &[u8] = b"Z\0\0\0\x05I";
                let ready = std::iter::repeat(is_ready);
                let mut answers = std::iter::once(is_in).chain(ready).take(answers);
                while caller.read(&mut said).await.is_ok_and(|read| read > 0) {
                    if let Some(answer) = answers.next() {
                        caller.write_all(answer).await.expect("answered");
                    }
                    let _ = hears.send(());
                }
            });
        }
    });
    let url = format!("postgres://me@{at}/shop?sslmode=disable");
    let pool = PgPoolOptions::new().connect_lazy(&url).expect("an address");
    (pool, heard)
}

/// The store of `pool` being opened, which waits for the server, once that has `heard` so
/// much. It goes on only where it is polled, and dropped is what a stop drops.
async fn waits<'a>(
    pool: &'a PgPool,
    heard: &mut mpsc::UnboundedReceiver<()>,
    so_much: usize,
) -> Pin<Box<dyn Future<Output = ()> + 'a>> {
    let mut opening =
        Box::pin(async { drop(opened(pool, None, Arc::new(TokioTime::new())).await) });
    let hears = async {
        for _ in 0..so_much {
            heard.recv().await.expect("the server runs");
        }
    };
    tokio::select! {
        () = &mut opening => panic!("nothing is answered"),
        () = hears => {}
    }
    opening
}

/// The log of this thread, kept until the guard is dropped.
fn logged() -> (tracing::subscriber::DefaultGuard, Kept) {
    let kept = Kept::default();
    let to = kept.clone();
    let log = crate::log::layer(tracing::Level::INFO, move || to.clone());
    let log = tracing::subscriber::set_default(tracing_subscriber::registry().with(log));
    (log, kept)
}

/// `pool` closed, by itself or because the time `is_over`: what the log says of it.
async fn closes(pool: &PgPool, is_over: bool) -> Vec<String> {
    let (log, kept) = logged();
    let time = Gives { is_over };
    let closing = closed(pool, Duration::ZERO, &time);
    let closing = tokio::time::timeout(SAFETY_NET, closing).await;
    closing.expect("nothing holds it up");
    drop(log);
    kept.lines()
}

/// Why: behind a pooler a schema in the address can become another component's, which then
/// has this one's events for its own, and nothing else says so. Whether one stands between
/// is not seen from here, so each such start says which variable to set.
#[tokio::test]
async fn a_schema_in_the_address_is_warned_of_as_the_pool_is_made() {
    let warned = |query: &str| {
        let at = format!("postgres://me@db/shop{query}");
        let store = Store {
            at: Secret(at.parse().expect("an address")),
            schema: None,
            connections: 1,
        };
        let (log, kept) = logged();
        drop(pool(&store));
        drop(log);
        kept.lines()
    };
    let said = warned("?options[search_path]=order");
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].starts_with("WARN "), "{said:?}");
    assert!(said[0].contains(name::STORE_SCHEMA), "{said:?}");
    assert!(warned("").is_empty());
}

/// That the database was given up, for whoever asks why a stop took all its time.
const GIVEN_UP: &str =
    "WARN angzarr_coordinator_app::store: the database did not answer, and is not waited for";

/// Why: whatever was being asked is dropped as the stop begins, and the server is asked
/// whether that connection still serves. Where that is before the pool is closed, nothing
/// but the time ends the wait. Without it Kubernetes would kill the pod.
#[tokio::test]
async fn a_connection_that_a_silent_database_does_not_give_back_is_waited_for_no_longer() {
    let (pool, mut heard) = silent(1).await;
    drop(waits(&pool, &mut heard, 2).await);
    heard.recv().await.expect("asked whether it serves");
    assert_eq!(closes(&pool, true).await, [GIVEN_UP]);
}

/// Why: the same of a question that is still open as the pool closes.
#[tokio::test]
async fn a_question_that_a_silent_database_leaves_open_is_waited_for_no_longer() {
    let (pool, mut heard) = silent(1).await;
    let _opening = waits(&pool, &mut heard, 2).await;
    assert_eq!(closes(&pool, true).await, [GIVEN_UP]);
}

/// Why: on a slow machine the pool may be closed before anybody sees to the connection
/// that was dropped. It is closed then and asked nothing, so nobody waits for the silence
/// or for the time: such a stop has nothing to say in the log.
#[tokio::test]
async fn a_connection_that_comes_back_to_a_closed_pool_holds_nothing_up() {
    let (pool, mut heard) = silent(1).await;
    drop(waits(&pool, &mut heard, 2).await);
    assert!(closes(&pool, false).await.is_empty());
}

/// Why: a database that says nothing from the start on lets nobody in, and a stop then has
/// no connection to wait for.
#[tokio::test]
async fn a_database_that_lets_nobody_in_holds_nothing_up() {
    let (pool, mut heard) = silent(0).await;
    drop(waits(&pool, &mut heard, 1).await);
    assert!(closes(&pool, false).await.is_empty());
}

/// Why: a connection that nobody uses is told of its end, and no answer to that is waited
/// for: a database that falls silent once the stop has begun is not even noticed.
#[tokio::test]
async fn an_idle_connection_is_let_go_without_an_answer() {
    let (pool, _heard) = silent(2).await;
    drop(pool.acquire().await.expect("he is in"));
    let is_idle = async {
        while pool.num_idle() == 0 {
            tokio::task::yield_now().await;
        }
    };
    let is_idle = tokio::time::timeout(SAFETY_NET, is_idle).await;
    is_idle.expect("given back");
    assert!(closes(&pool, false).await.is_empty());
}
