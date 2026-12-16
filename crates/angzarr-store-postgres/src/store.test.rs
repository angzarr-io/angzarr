//! The store's own logic that needs no server: its cursor's bytes, its
//! trims' spacing and its settings. What needs a server is tests/it's, run
//! against Postgres in a container.

use angzarr_ports::ChangeCursor;

use super::{FeedAt, Settings, CHANGES_KEPT, COMMITS_KEPT, LOCK_TIMEOUT};

/// A cursor names the feed it is of and a change in it, and nothing else
/// is taken for one: a follower's cursor read back is the place it named,
/// and bytes of any other length are no cursor of this feed (an
/// overflow, not a misread).
#[test]
fn a_cursor_names_its_feed_and_its_change() {
    let at = FeedAt {
        identity: 9,
        tx: 1 << 40,
        seq: 3,
    };
    let read = FeedAt::of(&at.cursor()).expect("a cursor of the feed");
    assert_eq!((read.identity, read.tx, read.seq), (9, 1 << 40, 3));
    assert!(FeedAt::of(&ChangeCursor::from_bytes(vec![0; 23])).is_none());
    assert!(FeedAt::of(&ChangeCursor::from_bytes(vec![0; 25])).is_none());
}

/// A log is trimmed a little at a time: every sixteenth of what it keeps,
/// and at least every row when it keeps fewer than sixteen, so a small
/// retention (a host's, or a test's) still trims.
#[test]
fn a_log_is_trimmed_every_sixteenth_of_what_it_keeps() {
    assert_eq!(Settings::trims_every(65_536), 4_096);
    assert_eq!(Settings::trims_every(4), 1);
    assert_eq!(Settings::trims_every(0), 1);
}

/// The defaults are the documented ones, each the host's to override.
#[test]
fn the_defaults_are_the_documented_ones() {
    let settings = Settings::default();
    assert_eq!(settings.lock_timeout, LOCK_TIMEOUT);
    assert_eq!(settings.changes_kept, CHANGES_KEPT);
    assert_eq!(settings.commits_kept, COMMITS_KEPT);
}
