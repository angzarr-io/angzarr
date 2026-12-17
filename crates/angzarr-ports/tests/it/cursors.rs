//! The feed cursors' suite, run on the in-memory store, and proven able to
//! fail on `Kept`, this file's own: `MemoryStore`'s feed and a map of
//! cursors beside it that survives the fixture's reopen (a durable store's
//! stand-in), getting exactly one thing wrong, its [`Bug`]. With no bug
//! (`Honest`) `Kept` passes every check, so a check that fails it fails it
//! for its bug. SQLite runs the suite in its own crate.

#![cfg(not(target_arch = "wasm32"))]

#[cfg(not(all(feature = "contract", feature = "memory")))]
compile_error!("the feed cursors' tests need `contract` and `memory`: run `just test`");

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, PoisonError};

use angzarr_ports::angzarr_proto::v1::Cover;
use angzarr_ports::contract::cursors::{self as suite, CursorsFixture};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{ChangeCursor, Changed, Changes, FeedCursors, StoreError, StreamChange};

/// What a [`Kept`] store gets wrong: one bug each.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Bug {
    /// None: every check passes it.
    Honest,
    /// A key never kept reads the cursor at the feed's start.
    NoneReadsZero,
    /// A cursor is kept without its last byte.
    Truncates,
    /// A cursor kept again leaves the first.
    KeepsFirst,
    /// Every key shares one cursor.
    OneForAll,
    /// The cursors are gone at a reopen.
    ForgetsAtReopen,
    /// Keeping a cursor is told as a change of a stream.
    TellsTheKeep,
}

/// `MemoryStore`'s feed and its cursors beside it, shared by clones and
/// kept across the fixture's reopen.
#[derive(Clone)]
struct Kept {
    store: MemoryStore,
    cursors: Arc<Mutex<BTreeMap<String, ChangeCursor>>>,
    /// The cursor keeps the feed was told of ([`Bug::TellsTheKeep`]).
    told: Arc<Mutex<Vec<ChangeCursor>>>,
    bug: Bug,
}

fn kept(bug: Bug) -> Kept {
    Kept {
        store: MemoryStore::new(),
        cursors: Arc::default(),
        told: Arc::default(),
        bug,
    }
}

impl Kept {
    fn key<'k>(&self, key: &'k str) -> &'k str {
        match self.bug {
            Bug::OneForAll => "",
            _ => key,
        }
    }
}

impl FeedCursors for Kept {
    async fn feed_cursor(&self, key: &str) -> Result<Option<ChangeCursor>, StoreError> {
        let cursors = self.cursors.lock().unwrap_or_else(PoisonError::into_inner);
        let found = cursors.get(self.key(key)).cloned();
        Ok(match (found, self.bug) {
            (None, Bug::NoneReadsZero) => Some(ChangeCursor::at(0, 0)),
            (found, _) => found,
        })
    }

    async fn keep_feed_cursor(&self, key: &str, cursor: &ChangeCursor) -> Result<(), StoreError> {
        let mut bytes = cursor.as_bytes().to_vec();
        if self.bug == Bug::Truncates {
            bytes.pop();
        }
        let mut cursors = self.cursors.lock().unwrap_or_else(PoisonError::into_inner);
        let key = self.key(key).to_string();
        if !(self.bug == Bug::KeepsFirst && cursors.contains_key(&key)) {
            cursors.insert(key, ChangeCursor::from_bytes(bytes));
        }
        if self.bug == Bug::TellsTheKeep {
            let mut told = self.told.lock().unwrap_or_else(PoisonError::into_inner);
            told.push(cursor.clone());
        }
        Ok(())
    }
}

impl Changes for Kept {
    async fn changes_cursor(&self) -> Result<ChangeCursor, StoreError> {
        self.store.changes_cursor().await
    }

    async fn changed_since(
        &self,
        since: &ChangeCursor,
        limit: usize,
    ) -> Result<Changed, StoreError> {
        let answer = self.store.changed_since(since, limit).await?;
        let told = self.told.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(match answer {
            Changed::Streams { mut changes, next } if told.contains(since) => {
                changes.push(StreamChange {
                    stream: Cover {
                        aggregate: "cursors".to_string(),
                        ..Cover::default()
                    },
                    head: 0,
                    purged: false,
                });
                Changed::Streams { changes, next }
            }
            answer => answer,
        })
    }
}

/// [`Kept`] as the `feed` arm's fixture: its reopen is the same store,
/// its cursors cleared under [`Bug::ForgetsAtReopen`].
struct Reopened(Kept);

impl CursorsFixture for Reopened {
    type Store = Kept;

    async fn handle(&self) -> Kept {
        self.0.clone()
    }

    async fn reopen(&self) -> Kept {
        if self.0.bug == Bug::ForgetsAtReopen {
            let mut cursors = self
                .0
                .cursors
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            cursors.clear();
        }
        self.0.clone()
    }
}

/// Whether `check` panics, as a check that caught its store's bug does.
fn fails(check: impl Future<Output = ()>) -> bool {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let run = std::panic::catch_unwind(AssertUnwindSafe(|| runtime.block_on(check)));
    run.is_err()
}

/// `check` passes the honest store and fails each of `bugs`.
macro_rules! catches_cursor {
    ($check:ident, $make:expr, $($bug:ident),+ $(,)?) => {{
        let make = $make;
        assert!(
            !fails(suite::$check(make(Bug::Honest))),
            "{} fails the honest store",
            stringify!($check)
        );
        $(assert!(
            fails(suite::$check(make(Bug::$bug))),
            "{} misses {:?}",
            stringify!($check),
            Bug::$bug
        );)+
    }};
}

/// Why: each check is proven against the bug it names; with no bug the
/// store passes, so the failure is the bug's.
#[test]
fn each_check_catches_its_bug() {
    catches_cursor!(a_key_never_kept_reads_none, kept, NoneReadsZero);
    catches_cursor!(a_kept_cursor_reads_back_as_its_bytes, kept, Truncates);
    catches_cursor!(a_cursor_kept_again_replaces_the_last, kept, KeepsFirst);
    catches_cursor!(each_key_keeps_its_own_cursor, kept, OneForAll);
    let reopened = |bug| Reopened(kept(bug));
    catches_cursor!(a_kept_cursor_survives_a_reopen, reopened, ForgetsAtReopen);
    catches_cursor!(keeping_a_cursor_touches_no_stream, reopened, TellsTheKeep);
}

/// Why: a check no broken store fails proves nothing: every check the
/// arms run is named in `CHECKS` and caught here.
#[test]
fn every_feed_cursors_check_has_a_broken_store_that_fails_it() {
    let kit = include_str!("../../src/cursors_contract.rs");
    let at = kit
        .find("macro_rules! feed_cursors_contract")
        .expect("the suite's macro");
    let mut armed = BTreeSet::new();
    for list in kit[at..].split("$f;").skip(1) {
        let list = &list[..list.find(");").expect("a list ends")];
        armed.extend(
            (list.split(','))
                .map(str::trim)
                .filter(|c| {
                    !c.is_empty() && c.chars().all(|ch| ch.is_ascii_lowercase() || ch == '_')
                })
                .map(str::to_string),
        );
    }
    let listed: BTreeSet<String> = suite::CHECKS.iter().map(|c| c.to_string()).collect();
    assert_eq!(armed, listed, "CHECKS names every check the arms run");
    let here: String = include_str!("cursors.rs").split_whitespace().collect();
    for check in suite::CHECKS {
        let proven = here.contains(&format!("catches_cursor!({check},"));
        assert!(proven, "{check} has no broken store");
    }
}

mod an_honest_store_passes_the_suite {
    use super::*;
    angzarr_ports::feed_cursors_contract!(#[tokio::test], kept(Bug::Honest));
    angzarr_ports::feed_cursors_contract!(feed, #[tokio::test], Reopened(kept(Bug::Honest)));
}

mod memory {
    use angzarr_ports::memory::MemoryStore;
    angzarr_ports::feed_cursors_contract!(#[tokio::test], MemoryStore::new());
}

/// The fault-injecting wrapper forwards the cursors untouched.
#[cfg(feature = "faulty")]
mod faulty {
    use angzarr_ports::faulty::FaultyStore;
    use angzarr_ports::memory::MemoryStore;
    angzarr_ports::feed_cursors_contract!(#[tokio::test], FaultyStore::new(MemoryStore::new()));
}
