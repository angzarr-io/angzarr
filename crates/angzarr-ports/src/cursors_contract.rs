//! The feed cursors' conformance checks: what every [`FeedCursors`] must
//! do, so a follower of the change feed (the bus's restart cursor) can
//! rely on the place it kept. A backend runs them with
//! [`feed_cursors_contract!`](crate::feed_cursors_contract), one test per
//! check: the base arm on a fresh, EMPTY store, the `feed` arm on a
//! [`CursorsFixture`] (a store with the feed, opened again as the backend
//! reopens it). A store with no persistence (the in-memory store) has no
//! reopen to keep a cursor across, and runs the base arm alone.
//!
//! Every check is proven able to fail: `tests/it/cursors.rs` runs it on a
//! store broken on purpose and requires it to catch the bug.
//!
//! | Arm | Needs | Takes |
//! |---|---|---|
//! | (none) | [`FeedCursors`] | a store |
//! | `feed` | [`FeedCursors`], [`Changes`] | a [`CursorsFixture`] |

use std::future::Future;

use crate::{ChangeCursor, Changed, Changes, FeedCursors};

/// A store with persistence, as the `feed` arm drives it.
pub trait CursorsFixture {
    /// A store with the feed and its cursors.
    type Store: FeedCursors + Changes;

    /// A handle on the fixture's one store, fresh and empty at the first.
    fn handle(&self) -> impl Future<Output = Self::Store>;

    /// What a restart leaves of the fixture's store, every handle closed:
    /// the store opened again from what it kept.
    fn reopen(&self) -> impl Future<Output = Self::Store>;
}

/// Every check's name, in
/// [`feed_cursors_contract!`](crate::feed_cursors_contract)'s arms.
pub const CHECKS: &[&str] = &[
    "a_key_never_kept_reads_none",
    "a_kept_cursor_reads_back_as_its_bytes",
    "a_cursor_kept_again_replaces_the_last",
    "each_key_keeps_its_own_cursor",
    "a_kept_cursor_survives_a_reopen",
    "keeping_a_cursor_touches_no_stream",
];

/// The key the checks keep under.
const KEY: &str = "projector-orders-summary";

/// Another key.
const OTHER: &str = "saga-orders-billing";

/// A cursor of `identity` at `position`, as a store makes one.
fn at(identity: u64, position: u64) -> ChangeCursor {
    ChangeCursor::at(identity, position)
}

/// What `store` keeps under `key`, which must be answered.
async fn kept<S: FeedCursors>(store: &S, key: &str) -> Option<ChangeCursor> {
    match store.feed_cursor(key).await {
        Ok(kept) => kept,
        Err(e) => panic!("the cursor under {key} is not read: {e}"),
    }
}

/// Keep `cursor` under `key`, which must be answered.
async fn keep<S: FeedCursors>(store: &S, key: &str, cursor: &ChangeCursor) {
    if let Err(e) = store.keep_feed_cursor(key, cursor).await {
        panic!("the cursor under {key} is not kept: {e}");
    }
}

/// Why: a subscription with no cursor is one never served with the
/// restart cursor: its start must take the feed's position now, not read
/// from a place nobody kept (which would read every change still kept).
pub async fn a_key_never_kept_reads_none<S: FeedCursors>(store: S) {
    assert_eq!(kept(&store, KEY).await, None, "nothing kept, nothing read");
}

/// Why: the cursor is opaque bytes the feed made; a store that alters
/// them (a truncation, a re-encoding) hands the follower a cursor the feed
/// does not understand, an overflow at every start.
pub async fn a_kept_cursor_reads_back_as_its_bytes<S: FeedCursors>(store: S) {
    let cursor = at(0x0102_0304_0506_0708, 0x1112_1314_1516_1718);
    keep(&store, KEY, &cursor).await;
    assert_eq!(kept(&store, KEY).await, Some(cursor), "its bytes, exactly");
}

/// Why: the cursor advances as the follower's work is done; a store that
/// keeps the first makes every later start read the whole window again,
/// until the feed forgets it and the start can only report an overflow.
pub async fn a_cursor_kept_again_replaces_the_last<S: FeedCursors>(store: S) {
    keep(&store, KEY, &at(7, 10)).await;
    keep(&store, KEY, &at(7, 20)).await;
    assert_eq!(kept(&store, KEY).await, Some(at(7, 20)), "the last kept");
}

/// Why: each subscription advances on its own; a store that keeps one
/// cursor for every key moves one subscription's place past work another
/// still owes, and that work is lost at the next crash.
pub async fn each_key_keeps_its_own_cursor<S: FeedCursors>(store: S) {
    keep(&store, KEY, &at(7, 10)).await;
    keep(&store, OTHER, &at(7, 30)).await;
    assert_eq!(kept(&store, KEY).await, Some(at(7, 10)), "its own");
    assert_eq!(kept(&store, OTHER).await, Some(at(7, 30)), "the other's");
}

/// Why: the cursor exists for the start after a crash; a store that keeps
/// it only in memory answers none after a reopen, and the event committed
/// before the crash and never handed is lost for good.
pub async fn a_kept_cursor_survives_a_reopen<F>(fixture: F)
where
    F: CursorsFixture,
{
    let store = fixture.handle().await;
    let cursor = feed_cursor(&store).await;
    keep(&store, KEY, &cursor).await;
    drop(store);
    let reopened = fixture.reopen().await;
    assert_eq!(kept(&reopened, KEY).await, Some(cursor), "kept across it");
}

/// Why: keeping a cursor is no commit of a stream; a store that tells it
/// as a change makes the follower read its own write back at every
/// advance, and a stream it invents is caught up for nothing.
pub async fn keeping_a_cursor_touches_no_stream<F>(fixture: F)
where
    F: CursorsFixture,
{
    let store = fixture.handle().await;
    let cursor = feed_cursor(&store).await;
    keep(&store, KEY, &cursor).await;
    match store.changed_since(&cursor, 64).await {
        Ok(Changed::Streams { changes, next }) => {
            assert!(changes.is_empty(), "no stream touched: {changes:?}");
            assert_eq!(next, cursor, "the feed did not move");
        }
        Ok(Changed::Overflow { .. }) => panic!("a cursor just taken overflowed"),
        Err(e) => panic!("the feed is not read: {e}"),
    }
}

/// The feed's cursor now, which must be answered.
async fn feed_cursor<S: Changes>(store: &S) -> ChangeCursor {
    match store.changes_cursor().await {
        Ok(cursor) => cursor,
        Err(e) => panic!("no cursor of the feed: {e}"),
    }
}

/// One test per check, under the caller's test attribute, each on a fresh
/// store (the base arm) or fixture (`feed`) from the last argument:
/// `feed_cursors_contract!(#[tokio::test], MemoryStore::new())`.
#[macro_export]
macro_rules! feed_cursors_contract {
    ($(#[$t:meta])+, $f:expr) => {
        $crate::feed_cursors_contract!(@each [$(#[$t])+], $f;
            a_key_never_kept_reads_none,
            a_kept_cursor_reads_back_as_its_bytes,
            a_cursor_kept_again_replaces_the_last,
            each_key_keeps_its_own_cursor,
        );
    };
    (feed, $(#[$t:meta])+, $f:expr) => {
        $crate::feed_cursors_contract!(@each [$(#[$t])+], $f;
            a_kept_cursor_survives_a_reopen,
            keeping_a_cursor_touches_no_stream,
        );
    };
    (@each [$($a:tt)*], $f:expr; $check:ident, $($rest:ident,)*) => {
        $($a)*
        async fn $check() {
            $crate::contract::cursors::$check($f).await;
        }
        $crate::feed_cursors_contract!(@each [$($a)*], $f; $($rest,)*);
    };
    (@each [$($a:tt)*], $f:expr;) => {};
}
