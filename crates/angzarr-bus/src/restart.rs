//! The restart cursor (the owner's amendment of decision 14.166,
//! 2026-12-16; angzarr-project's `bus-interface.md` §16.4, item 9): what
//! a serve's start catches up, and the one thing it reads.
//!
//! An event committed while no serve runs (a crash between its commit and
//! its delivery, a publish lost) reaches no live feed, and a stream nothing
//! else writes to (an alarm, an idle-close timer) never gets the next event
//! that would reveal the gap. So, before a subscription's transport is
//! opened, the hub reads the change-feed cursor saved for it
//! ([`CursorKeep`], the store's [`FeedCursors`]); once it is attached, it
//! asks the store which streams changed since
//! ([`Changes::changed_through`]) and asks a
//! catch-up ([`Standing::ask`]) of each stream of its scope whose head is
//! past its mark: the stream's lane fills it from the store, as any gap.
//! It is the hub's, so every transport has it (the store's own, a
//! broker's); a transport opened live ([`Start::Now`](crate::Start::Now))
//! is not asked for any backlog.
//!
//! - **Its cost** is the commits since the cursor, never a listing of
//!   every stream: what the feed answers is all it reads.
//! - **A first serve** (no cursor saved) saves the feed's position and
//!   catches nothing up: a subscription added over existing history builds
//!   a stream when an event of it arrives, or at a triggered catch-up.
//! - **The cursor is taken before the transport opens**, never after: an
//!   event committed between the transport attaching and a later read
//!   would be before the cursor, and if its delivery never moved the
//!   position (a publish lost, a position write that met a lost store) no
//!   restart would hand it. Taken first, whatever the feed misses is after
//!   the cursor.
//! - **The cursor advances only once nothing up to it is owed**: every
//!   stream of the scope the feed names since it is at or past its head in
//!   the subscription's marks. That is checked at a quiet point (no event
//!   of the subscription in its handler, after one moved its position) and
//!   at a clean stop, each check one read of the feed since the cursor. A
//!   stream held at a failure keeps it where it is; a second crash reads a
//!   longer window, and the marks drop what it hands again.
//! - **A cursor the feed no longer keeps** (an overflow: older than its
//!   retention, another store's, a restored backup's) is reported
//!   ([`Unstarted::CursorOverflowed`]), never answered by listing every
//!   stream: the cursor moves to the feed's position, and what changed
//!   while it was down is the operator's to find (the coordinator's
//!   diagnostic of behind streams) and catch up (a triggered catch-up).
//! - **Which subscriptions**: those whose positions the hub's store keeps.
//!   A subscription's own tracker (an ephemeral one, a projector's
//!   database) keeps no cursor beside its marks, and is caught up as
//!   before: when an event of a stream arrives, or when triggered.
//! - **A read that fails** is tried again after the hub's patience; a
//!   store lost for good ends the serve, as any of the hub's calls that
//!   meets it.

use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::atomic::Ordering;
use std::sync::{MutexGuard, PoisonError};
use std::task::Poll;

use angzarr_ports::{
    BoxFuture, ChangeCursor, Changed, Changes, FeedCursors, MaybeSend, MaybeSync, StoreError,
    StreamChange, CHANGES_PAGE,
};

use super::{key, Dispatch, EventStore, Processed, Recover, Report, Resolve, Serve, Unstarted};
use crate::{ChangeSource, Lost};

/// Where a store keeps each subscription's restart cursor: [`FeedCursors`]
/// as a trait object, so a hub takes a local store's or a remote one's
/// alike.
pub trait CursorKeep: MaybeSend + MaybeSync {
    /// The cursor kept under `key`; `None` if none is.
    fn kept<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<ChangeCursor>, StoreError>>;
    /// Keep `cursor` under `key`, in place of the last.
    fn keep<'a>(
        &'a self,
        key: &'a str,
        cursor: &'a ChangeCursor,
    ) -> BoxFuture<'a, Result<(), StoreError>>;
}

impl<T: FeedCursors> CursorKeep for T {
    fn kept<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<ChangeCursor>, StoreError>> {
        Box::pin(self.feed_cursor(key))
    }

    fn keep<'a>(
        &'a self,
        key: &'a str,
        cursor: &'a ChangeCursor,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(self.keep_feed_cursor(key, cursor))
    }
}

/// A hub's restart: the store's change feed and where its cursors are
/// kept ([`Hub::restarting`](crate::Hub::restarting)).
#[derive(Clone, Copy)]
pub(super) struct Restart<'h> {
    pub(super) changes: &'h dyn ChangeSource,
    pub(super) cursors: &'h dyn CursorKeep,
}

impl<'s, P, D, R, F> Serve<'s, P, D, R, F>
where
    F: FnMut(&Report<'_>) + MaybeSend,
    D::Error: From<<R as Recover>::Error>,
    P: EventStore + Processed,
    D: Dispatch,
    R: Recover + Resolve<Error = <R as Recover>::Error>,
{
    /// Subscription `at`'s restart: the hub's, if the hub's store keeps
    /// its positions.
    pub(super) fn restart(&self, at: usize) -> Option<Restart<'s>> {
        let restart = self.shared.restart?;
        self.runs[at].pool.positions.is_none().then_some(restart)
    }

    /// `running`, subscription `at`'s transport's run, started once its
    /// restart cursor is read (or the feed's position saved), the cursor
    /// followed beside it (see the module), and advanced once more after a
    /// clean stop.
    pub(super) async fn following<X>(
        &self,
        at: usize,
        running: impl Future<Output = Result<(), X>>,
    ) -> Result<(), X> {
        let Some(restart) = self.restart(at) else {
            return running.await;
        };
        // Taken before the transport opens: whatever the feed then misses
        // is after the cursor, so no event the position has not moved past
        // is ever behind it.
        let Some(since) = self.cursor_at_start(at, restart).await else {
            return running.await;
        };
        let mut running = pin!(running);
        let mut keeping = pin!(self.keep(at, restart, since));
        let mut kept = false;
        poll_fn(|cx| {
            if let Poll::Ready(ran) = running.as_mut().poll(cx) {
                return Poll::Ready(ran);
            }
            if !kept {
                kept = keeping.as_mut().poll(cx).is_ready();
            }
            Poll::Pending
        })
        .await?;
        if self.shared.stop.is_fired() {
            self.advance(at, restart).await;
        }
        Ok(())
    }

    /// Follow subscription `at`'s cursor, `since` as its serve started,
    /// for as long as its transport runs: once it is attached, the streams
    /// owed since asked up, and the cursor advanced at each quiet point
    /// after one moved. Returns only if the serve is stopped first.
    async fn keep(&self, at: usize, restart: Restart<'s>, since: ChangeCursor) {
        if !self.attached_at(at).await {
            return;
        }
        let changed =
            (self.retried(|| restart.changes.changed_through(&since, CHANGES_PAGE))).await;
        let Some(changed) = changed else {
            return;
        };
        match changed {
            Changed::Overflow { next } => self.overflowed(at, restart, next).await,
            Changed::Streams { changes, next } => {
                let owed = self.owed(at, &changes);
                let name = &self.runs[at].pool.name;
                for change in &owed {
                    let stream = change.stream.clone();
                    self.shared.standing.ask(name, stream, change.head);
                }
                if owed.is_empty() {
                    self.kept_at(at, restart, next).await;
                }
            }
        }
        let mut seen = self.runs[at].moved.load(Ordering::SeqCst);
        loop {
            seen = self.quiet_after(at, seen).await;
            self.advance(at, restart).await;
        }
    }

    /// Whether subscription `at`'s transport is attached: waited for, or
    /// `false` once it takes nothing new.
    async fn attached_at(&self, at: usize) -> bool {
        let run = &self.runs[at];
        loop {
            let rung = self.bell.wait();
            if run.attached.load(Ordering::SeqCst) {
                return true;
            }
            if self.closing(at) {
                return false;
            }
            rung.await;
        }
    }

    /// Subscription `at`'s cursor as its serve starts: the one saved, or,
    /// with none (its first serve), the feed's now, saved. `None` if the
    /// serve is stopped first.
    async fn cursor_at_start(&self, at: usize, restart: Restart<'s>) -> Option<ChangeCursor> {
        let name = self.runs[at].pool.name.as_str();
        let since = match self.retried(|| restart.cursors.kept(name)).await? {
            Some(since) => since,
            None => {
                let now = self.retried(|| restart.changes.cursor()).await?;
                self.retried(|| restart.cursors.keep(name, &now)).await?;
                now
            }
        };
        *self.cursor(at) = Some(since.clone());
        Some(since)
    }

    /// Once subscription `at` has moved a position since `seen` and has no
    /// event in its handler: the count of moves then.
    async fn quiet_after(&self, at: usize, seen: u64) -> u64 {
        let run = &self.runs[at];
        loop {
            let rung = self.bell.wait();
            let moved = run.moved.load(Ordering::SeqCst);
            if moved != seen && run.in_hand.load(Ordering::SeqCst) == 0 {
                return moved;
            }
            rung.await;
        }
    }

    /// Move subscription `at`'s cursor to where the feed is now, if nothing
    /// it names since the cursor is owed: one read of the feed, not tried
    /// again (the next quiet point does).
    async fn advance(&self, at: usize, restart: Restart<'s>) {
        let Some(since) = self.cursor(at).clone() else {
            return;
        };
        let changed = match restart.changes.changed_through(&since, CHANGES_PAGE).await {
            Ok(changed) => changed,
            Err(error) => return self.failed(error),
        };
        match changed {
            Changed::Overflow { next } => self.overflowed(at, restart, next).await,
            Changed::Streams { changes, next } => {
                if next != since && self.owed(at, &changes).is_empty() {
                    self.kept_at(at, restart, next).await;
                }
            }
        }
    }

    /// The streams of `changes` in subscription `at`'s scope whose head is
    /// past its mark (0 where it holds none).
    fn owed<'c>(&self, at: usize, changes: &'c [StreamChange]) -> Vec<&'c StreamChange> {
        let run = &self.runs[at];
        let state = run.lock();
        (changes.iter())
            .filter(|change| run.pool.scope.holds(&change.stream))
            .filter(|change| {
                let lane = state.lanes.get(&key(&change.stream));
                lane.map_or(0, |lane| lane.mark) < change.head
            })
            .collect()
    }

    /// Subscription `at`'s cursor is one the feed no longer keeps: reported,
    /// and moved to `next`, the feed's position now.
    pub(super) async fn overflowed(&self, at: usize, restart: Restart<'s>, next: ChangeCursor) {
        let overflowed = Unstarted::CursorOverflowed {
            subscription: self.runs[at].pool.name.clone(),
        };
        self.report(&Report::Unstarted(&overflowed));
        self.kept_at(at, restart, next).await;
    }

    /// Keep `cursor` as subscription `at`'s: tried once (the next quiet
    /// point tries again).
    pub(super) async fn kept_at(&self, at: usize, restart: Restart<'s>, cursor: ChangeCursor) {
        let name = self.runs[at].pool.name.as_str();
        match restart.cursors.keep(name, &cursor).await {
            Ok(()) => *self.cursor(at) = Some(cursor),
            Err(error) => self.failed(error),
        }
    }

    /// A read or a keep of the restart that failed once: nothing, unless
    /// the store is lost for good, which ends the serve.
    fn failed(&self, error: StoreError) {
        if error.is_lost() {
            self.ends_on(error.into());
        }
    }

    /// `call` until it answers: after the hub's patience on a failure,
    /// `None` once the serve is stopped; a store lost for good ends the
    /// serve, and this never answers.
    async fn retried<A, Fut>(&self, call: impl Fn() -> Fut) -> Option<A>
    where
        Fut: Future<Output = Result<A, StoreError>>,
    {
        let patience = self.shared.patience;
        let mut tries = 0;
        loop {
            match call().await {
                Ok(answer) => return Some(answer),
                Err(error) if error.is_lost() => {
                    self.ends_on(error.into());
                    return std::future::pending().await;
                }
                Err(_) => {}
            }
            let step = patience.wait(tries, self.shared.timer.draw());
            tries = tries.saturating_add(1);
            if !self.slept(step).await {
                return None;
            }
        }
    }

    /// Subscription `at`'s cursor, as last read or kept.
    pub(super) fn cursor(&self, at: usize) -> MutexGuard<'_, Option<ChangeCursor>> {
        let cursor = &self.runs[at].cursor;
        cursor.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
