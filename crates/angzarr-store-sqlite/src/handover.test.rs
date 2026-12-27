//! What a commit tells its store's followers when the caller that asked for
//! it has gone: its future dropped while SQLite commits. The commit is held
//! on the connection's own thread by SQLite's commit hook, inside `COMMIT`,
//! never by a sleep or by trying many times.

use std::ops::Range;
use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::angzarr_proto::v1::Cover;
use angzarr_ports::angzarr_proto::v1::EventPage;
use angzarr_ports::contract::{append, main_stream, page};
use angzarr_ports::{CommitNotify, EventStore, Follower, StreamRef};

use super::SqliteStore;
use crate::connect::{to_write, Settings};
use crate::test_database::{database, open, settings, Database};

/// How long a wait for something certain is given: only a hang reaches it.
const HANGS: Duration = Duration::from_secs(10);

/// A store on `path` whose calls run on one connection, so a test's hook is
/// on the one its writes commit on.
async fn open_one(path: &Database) -> SqliteStore {
    let one = Settings {
        connections: 1,
        ..settings()
    };
    SqliteStore::over(to_write(path, &one).await.unwrap())
}

/// Every commit of `store`'s one connection held inside SQLite's `COMMIT`:
/// told on the first, let go by the second.
async fn commits_held(
    store: &SqliteStore,
) -> (tokio::sync::mpsc::UnboundedReceiver<()>, mpsc::Sender<()>) {
    let (inside, reached) = tokio::sync::mpsc::unbounded_channel();
    let (release, released) = mpsc::channel();
    let mut conn = store.connection().await.unwrap();
    conn.lock_handle()
        .await
        .unwrap()
        .set_commit_hook(move || inside.send(()).is_ok() && released.recv().is_ok());
    (reached, release)
}

/// A stream as a follower is told of it: which, from where to where, and the
/// sequences of the events it is given.
type Told = (Cover, Range<u64>, Vec<u64>);

/// `follower`'s next streams, waited for: a hand-over by a thread of
/// SQLite's comes when it comes.
async fn handed(follower: &mut Follower) -> Vec<Told> {
    let told = tokio::time::timeout(HANGS, follower.next())
        .await
        .expect("the commit is handed over");
    let sequences =
        |pages: &[Arc<EventPage>]| pages.iter().map(|page| page.plain_sequence()).collect();
    told.into_iter()
        .map(|told| (told.stream, told.from..told.head, sequences(&told.pages)))
        .collect()
}

/// `stream`, its one event at `sequence` written, as a follower is handed it.
fn touched(stream: StreamRef<'_>, sequence: u64) -> Told {
    let written = sequence..sequence + 1;
    (stream.to_cover(), written, vec![sequence])
}

/// `stream` as a follower is told to look at it from `head` on: no event is said
/// to be there.
fn look(stream: StreamRef<'_>, head: u64) -> Told {
    (stream.to_cover(), head..head, vec![])
}

/// An event appended to `stream` at `sequence` by a caller that leaves with
/// SQLite inside the `COMMIT`: what lets the commit go on, or, dropped, fails it.
async fn left_in_the_commit(
    store: &Arc<SqliteStore>,
    stream: StreamRef<'static>,
    sequence: u64,
) -> mpsc::Sender<()> {
    let (mut reached, release) = commits_held(store).await;
    let writer = Arc::clone(store);
    let caller = tokio::spawn(async move {
        let written = [page(sequence, 1)];
        append(&*writer, stream, sequence, &written).await
    });
    tokio::time::timeout(HANGS, reached.recv())
        .await
        .expect("SQLite is inside the commit");
    caller.abort();
    assert!(caller.await.expect_err("the caller left").is_cancelled());
    release
}

/// Why: a client that disconnects drops its call wherever it is; here
/// inside `COMMIT`. SQLite ends the commit on its own thread, so the event
/// is stored, and nobody is left to say so: its handlers would not run until
/// the stream's next event. The store tells its followers, and without
/// waiting for its next caller: the test makes no call on the store until
/// the follower has been told, since on a quiet store none comes. It is told to
/// look and not given the event: nobody had the commit's answer, and had it
/// failed, a handler would do what an event says that is not there.
#[tokio::test]
async fn a_commit_whose_caller_left_is_still_handed_over() {
    let path = database();
    let store = Arc::new(open_one(&path).await);
    let s = main_stream("tasks", 1);
    let mut follower = store.follow();
    let release = left_in_the_commit(&store, s, 0).await;
    release.send(()).unwrap();
    assert_eq!(handed(&mut follower).await, [look(s, 0)]);
    let head = store.head(s).await.unwrap();
    assert_eq!(head.next_sequence, 1, "stored before it was told");
}

/// Why: a full disk fails the `COMMIT` that its caller did not wait for. Told
/// that the stream has the event, a handler finds none and takes it for lost: an
/// operator is called to repair a store that nothing is wrong with. Nor may what
/// was told before be hidden by it: that event is there, and nobody took it yet.
#[tokio::test]
async fn a_commit_that_failed_after_its_caller_left_claims_no_event() {
    let path = database();
    let store = Arc::new(open_one(&path).await);
    let s = main_stream("tasks", 1);
    let mut follower = store.follow();
    append(&*store, s, 0, &[page(0, 1)]).await.unwrap();
    let release = left_in_the_commit(&store, s, 1).await;
    drop(release);
    // The store's next call has the connection once the commit has ended.
    let head = store.head(s).await.unwrap();
    assert_eq!(head.next_sequence, 1, "the commit failed");
    assert_eq!(handed(&mut follower).await, [touched(s, 0), look(s, 1)]);
}

/// Why: a host opens one file for its commands and its handlers, as two
/// stores over the same connections: a commit through one must reach the
/// follower of the other, or its handlers hear of nothing. A store over
/// other connections is another: its followers are not told, and catch up by
/// reading.
#[tokio::test]
async fn a_commit_is_handed_to_every_store_over_its_connections_and_no_other() {
    let path = database();
    let store = open(&path).await.unwrap();
    let shared = SqliteStore::over(store.conn().connections().clone());
    let apart = open(&path).await.unwrap();
    let (mut on_shared, mut on_apart) = (shared.follow(), apart.follow());
    let (s, t) = (main_stream("tasks", 1), main_stream("tasks", 2));
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    append(&apart, t, 0, &[page(0, 1)]).await.unwrap();
    assert_eq!(handed(&mut on_shared).await, [touched(s, 0)]);
    assert_eq!(handed(&mut on_apart).await, [touched(t, 0)]);
}
