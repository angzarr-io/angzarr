//! The driven driver (decision 14.171; angzarr-project's
//! `bus-interface.md` §8): the hub run by the caller's own call, with no
//! task, until it is quiet. The hub is the one a served driver runs (its
//! subscriptions, positions, lanes, dispatch and reports); only who runs
//! its loop differs.
//!
//! - **What a drive hands** is read from the store's change feed, the one
//!   the hub restarts from ([`Hub::restarting`]): every stream of a
//!   subscription's scope the feed names since the drive's start
//!   ([`Since`]) whose head is past the subscription's mark is caught up
//!   through its lane, from the mark to the head, as any gap. What the
//!   handlers write meanwhile is read in the next round, and the rounds go
//!   on until one hands nothing: quiet. So every reaction, and every
//!   reaction to it, has run when the drive returns.
//! - **A call's drive** starts at the change-feed cursor the caller took
//!   before its own commit ([`Since::After`]): it reads what that call
//!   (and any call beside it) committed, never the whole feed. **A start's
//!   drive** ([`Since::Restart`]) starts at each subscription's restart
//!   cursor, as a served start does: what was committed and never handed
//!   before a crash is handed then.
//! - **Marks are read per stream**, as a stream is to be handed
//!   ([`Positions::mark`](crate::Positions::mark)): a drive never reads
//!   every mark of a subscription.
//! - **Nothing is retried, held for a delay or passed**: a handler's
//!   failure is answered held (its item marked [`Item::driven`](crate::Item::driven), so a
//!   dispatch never passes it; a permanent one it dead-letters all the
//!   same, the owner's ruling on 14.171 Q1), the stream's position stays
//!   at the event, and the drive goes on with every other stream.
//!   The work stays owed, and is handed again when its stream's next event
//!   is driven (the lane catches up from the mark first) or at the next
//!   start. Its standing holds the stream until its position moves. The
//!   hub's own problems (a read that fails) are not waited out in place
//!   either: the stream is left owed and the failure reported.
//! - **The restart cursor is kept as a served hub keeps it**: once quiet,
//!   each subscription's cursor moves to where the feed is, if nothing it
//!   names since the cursor is owed: one read of the feed since the cursor.
//! - **A catch-up an operator triggered** ([`Standing::catch_up`]) is run
//!   by the next drive, and answered with what it came to.
//! - **A store lost for good** ends the drive with its error, as it ends a
//!   serve.
//!
//! [`Hub::drive_served`] is the same drive with a served driver's
//! semantics: items handed unmarked, so a failure follows the retry policy
//! (each retry waited out on the hub's timer in the drive) and the
//! handler's failure setting. It is a serve made deterministic, for a
//! host's tests of its async configuration.
//!
//! There is no driven hub over a broker: a drive reads the store's change
//! feed, never a transport, whose deliveries no call can wait out.

use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;

use angzarr_ports::{
    ChangeCursor, Changed, Changes, EventStore, MaybeSend, MaybeSync, PositionKey, PositionStore,
    Processed, StoreError, StreamRef, CHANGES_PAGE,
};
use angzarr_proto::v1::Cover;
use coded_diagnostic::Report as Cause;

use super::{
    key, Anomalous, Dispatch, Hub, Lane, Outcome, Recover, Report, Resolve, Restart, Serve, Served,
    Settle, Shared,
};
use crate::positions::DurablePositions;
use crate::turns::Turn;

/// Where a drive starts reading the change feed. See the module.
#[derive(Clone, Copy, Debug)]
pub enum Since<'a> {
    /// What was committed after this cursor of the hub's change feed: a
    /// call's drive, the cursor taken before its own commit.
    After(&'a ChangeCursor),
    /// What changed since each subscription's restart cursor: a start's
    /// drive. A subscription with none saved (its first start) saves the
    /// feed's position and is caught up from there.
    Restart,
}

impl<T: MaybeSync, P, D, R> Hub<'_, T, P, D, R>
where
    P: EventStore + Processed + PositionStore,
    D: Dispatch,
    D::Error: From<<R as Recover>::Error>,
    R: Recover + Resolve<Error = <R as Recover>::Error>,
{
    /// Drive the hub on this call, with no task, from `since` until it is
    /// quiet, each delivery's outcome reported to `report` as it settles,
    /// as a serve reports it; what was reported, summed. A hub not told
    /// its change feed ([`Hub::restarting`]) drives nothing. Ends with the
    /// error of a store lost for good, or of a change feed that cannot be
    /// read. See the module.
    pub fn drive<'d>(
        &'d self,
        since: Since<'d>,
        report: impl FnMut(&Report<'_>) + MaybeSend + 'd,
    ) -> impl Future<Output = Result<Served, D::Error>> + MaybeSend + 'd {
        self.driving(since, report, true)
    }

    /// [`Hub::drive`] with a served driver's semantics: each item handed
    /// as a serve hands it ([`Item::driven`](crate::Item::driven) unset),
    /// so a failure follows the retry policy and the handler's failure
    /// setting, and a held stream is handed again once its retry delay
    /// has passed on the hub's timer, in the drive, until it settles. A
    /// serve made deterministic: what a served in-process bus does, run
    /// to quiet by the caller, for a host's tests of its async
    /// configuration (the conformance world's).
    pub fn drive_served<'d>(
        &'d self,
        since: Since<'d>,
        report: impl FnMut(&Report<'_>) + MaybeSend + 'd,
    ) -> impl Future<Output = Result<Served, D::Error>> + MaybeSend + 'd {
        self.driving(since, report, false)
    }

    /// A drive, `driven` as [`Item::driven`](crate::Item::driven) says.
    fn driving<'d>(
        &'d self,
        since: Since<'d>,
        report: impl FnMut(&Report<'_>) + MaybeSend + 'd,
        driven: bool,
    ) -> impl Future<Output = Result<Served, D::Error>> + MaybeSend + 'd {
        async move {
            let Some(restart) = self.restart else {
                return Ok(Served::default());
            };
            let (_handle, stop) = crate::stop();
            let shared = Shared {
                durable: DurablePositions::new(self.positions),
                dispatch: &self.dispatch,
                reads: &self.reads,
                retry: self.retry,
                timer: &*self.timer,
                patience: self.patience,
                budget: driven.then_some(Duration::ZERO),
                stop,
                standing: &self.standing,
                restart: self.restart,
                driven,
                turns: self.turns,
            };
            let serve = Serve::new(shared, &self.pools, report);
            for run in &serve.runs {
                run.attached.store(true, Ordering::SeqCst);
            }
            let mut driving = pin!(serve.driven(self.positions, since, restart));
            let mut lost = pin!(serve.lost());
            poll_fn(|cx| {
                if let Poll::Ready(error) = lost.as_mut().poll(cx) {
                    return Poll::Ready(Err(error));
                }
                driving.as_mut().poll(cx)
            })
            .await?;
            let served = std::mem::take(&mut *serve.total());
            Ok(served)
        }
    }
}

impl<'s, P, D, R, F> Serve<'s, P, D, R, F>
where
    F: FnMut(&Report<'_>) + MaybeSend,
    D::Error: From<<R as Recover>::Error>,
    P: EventStore + Processed + PositionStore,
    D: Dispatch,
    R: Recover + Resolve<Error = <R as Recover>::Error>,
{
    /// The drive itself: each subscription's unfinished work relayed, then
    /// rounds of the feed until one hands nothing, then each restart cursor
    /// advanced.
    async fn driven(
        &self,
        store: &'s P,
        since: Since<'_>,
        restart: Restart<'s>,
    ) -> Result<(), D::Error> {
        for run in &self.runs {
            if matches!(since, Since::Restart) {
                self.shared.tracker(run.pool).begin();
            }
            let opened = self
                .shared
                .dispatch
                .opened(&run.pool.handler, &run.pool.name);
            opened.await?;
        }
        let mut from = Vec::with_capacity(self.runs.len());
        for at in 0..self.runs.len() {
            let start = match since {
                Since::After(cursor) => Some(cursor.clone()),
                Since::Restart => self.restart_from(at, restart).await?,
            };
            from.push(start);
        }
        while self.round(store, restart, &mut from).await? {}
        for at in 0..self.runs.len() {
            if self.restart(at).is_some() {
                self.advance_driven(store, at, restart).await?;
            }
        }
        Ok(())
    }

    /// Where subscription `at`'s start reads from: its restart cursor, or,
    /// with none saved, the feed's position, saved. A subscription whose
    /// own tracker keeps no cursor follows the feed from its position now.
    async fn restart_from(
        &self,
        at: usize,
        restart: Restart<'s>,
    ) -> Result<Option<ChangeCursor>, D::Error> {
        let now = || async { restart.changes.cursor().await.map_err(stored::<D::Error>) };
        if self.restart(at).is_none() {
            return Ok(Some(now().await?));
        }
        let name = self.runs[at].pool.name.as_str();
        let kept = restart
            .cursors
            .kept(name)
            .await
            .map_err(stored::<D::Error>)?;
        let since = match kept {
            Some(since) => since,
            None => {
                let now = now().await?;
                let kept = restart.cursors.keep(name, &now).await;
                kept.map_err(stored::<D::Error>)?;
                now
            }
        };
        *self.cursor(at) = Some(since.clone());
        Ok(Some(since))
    }

    /// One round: each subscription's streams the feed names since its
    /// cursor, those behind its mark caught up, and every catch-up an
    /// operator asked. Whether anything was handed (or tried).
    async fn round(
        &self,
        store: &'s P,
        restart: Restart<'s>,
        from: &mut [Option<ChangeCursor>],
    ) -> Result<bool, D::Error> {
        let mut handed = false;
        for (at, since) in from.iter_mut().enumerate() {
            let Some(cursor) = since.take() else {
                continue;
            };
            let changed = restart.changes.changed_through(&cursor, CHANGES_PAGE).await;
            let changed = match changed {
                Ok(changed) => changed,
                Err(error) => return Err(self.unless_lost(error.into()).await),
            };
            let changes = match changed {
                Changed::Overflow { next } => {
                    self.overflowed(at, restart, next.clone()).await;
                    *since = Some(next);
                    continue;
                }
                Changed::Streams { changes, next } => {
                    *since = Some(next);
                    changes
                }
            };
            let scope = &self.runs[at].pool.scope;
            for change in changes.iter().filter(|c| scope.holds(&c.stream)) {
                let (_turn, mark) = self.turned(store, at, (&change.stream, change.head)).await;
                let Some(mark) = mark else {
                    continue;
                };
                if mark < change.head {
                    handed = true;
                    self.settled(at, &change.stream, change.head).await;
                }
            }
        }
        Ok(self.asked_now(store).await || handed)
    }

    /// The catch-ups operators asked of this hub's subscriptions, each run
    /// and answered: whether any was.
    async fn asked_now(&self, store: &'s P) -> bool {
        let standing = self.shared.standing;
        let taken = standing.take(|name| self.attached_named(name).is_some());
        let any = !taken.is_empty();
        for asked in taken {
            let Some(at) = self.attached_named(&asked.subscription) else {
                continue;
            };
            let stream = asked.stream.clone();
            let (_turn, _marked) = self.turned(store, at, (&stream, asked.head)).await;
            let filled = self.settled(at, &stream, asked.head).await;
            standing.answer(asked, filled);
        }
        any
    }

    /// `stream` filled through subscription `at`'s lane up to `head`
    /// ([`Serve::filled`]); in a drive with a served driver's semantics
    /// ([`Hub::drive_served`]), filled again each time it is held: the
    /// lane waits the hold's delay out on the hub's timer before it hands
    /// it again, until it settles.
    async fn settled(&self, at: usize, stream: &Cover, head: u64) -> super::Filled {
        let mut filled = self.filled(at, stream, head).await;
        while let (false, Settle::Held { after: Some(_) }) = (self.shared.driven, filled.settle) {
            if self.shared.stop.is_fired() {
                break;
            }
            filled = self.filled(at, stream, head).await;
        }
        filled
    }

    /// Subscription `at`'s turn on `stream`, if its drive takes turns
    /// ([`Hub::turning`](crate::Hub::turning)), and its mark there, read
    /// from its tracker in the turn (another drive may have moved it since
    /// this one last read it): the one read of the hand, passed down as
    /// the lane's mark and recorded. With no turns, the mark as
    /// [`Serve::marked`] has it. `head` is the stream's next sequence as
    /// the caller last saw it.
    async fn turned(
        &self,
        store: &'s P,
        at: usize,
        (stream, head): (&Cover, u64),
    ) -> (Option<Turn<'s>>, Option<u64>) {
        let Some(turns) = self.shared.turns else {
            return (None, self.marked(store, at, (stream, head)).await);
        };
        let turn = turns.turn(&self.runs[at].pool.name, stream).await;
        (Some(turn), self.read_mark(store, at, (stream, head)).await)
    }

    /// Subscription `at`'s mark on `stream`: its lane's in this drive, else
    /// read from its tracker and its lane started there. `None` if it
    /// cannot be read now: reported, the stream left owed.
    async fn marked(&self, store: &'s P, at: usize, at_head: (&Cover, u64)) -> Option<u64> {
        let run = &self.runs[at];
        if let Some(mark) = run.lock().lanes.get(&key(at_head.0)).map(|lane| lane.mark) {
            return Some(mark);
        }
        self.read_mark(store, at, at_head).await
    }

    /// Subscription `at`'s mark on `stream`, read from its tracker: its
    /// lane started there, or, already started, its recorded mark moved to
    /// it and its mark to it at least (a purge's tombstone may have moved
    /// the mark past it). `None` if it cannot be read now: reported, the
    /// stream left owed.
    ///
    /// A mark read behind the one the lane recorded (marks never move
    /// backwards) is reported ([`Anomalous::Behind`]), and one past the
    /// stream's head, `head` as the caller saw it confirmed by a read of
    /// the stream ([`Anomalous::Ahead`]): neither is absorbed unseen. A
    /// mark ahead of the lane and within the head is another drive's move
    /// under its turn, and is taken.
    async fn read_mark(
        &self,
        store: &'s P,
        at: usize,
        (stream, head): (&Cover, u64),
    ) -> Option<u64> {
        let run = &self.runs[at];
        let name = run.pool.name.as_str();
        let read = match &run.pool.positions {
            Some(own) => own.mark(name, stream).await,
            None => stored_mark(store, name, stream).await,
        };
        match read {
            Ok(mark) => {
                if mark > head {
                    self.past_head(store, at, (stream, head), mark).await;
                }
                let (recorded, kept) = {
                    let mut state = run.lock();
                    let lane = state
                        .lanes
                        .entry(key(stream))
                        .or_insert_with(|| Lane::at(mark));
                    let recorded = std::mem::replace(&mut lane.recorded, mark);
                    lane.mark = lane.mark.max(mark);
                    (recorded, lane.mark)
                };
                if mark < recorded {
                    self.anomaly(at, stream, Anomalous::Behind { recorded, mark });
                }
                Some(kept)
            }
            Err(error) => {
                let error = self.unless_lost(error.into()).await;
                self.fail(at, stream, None, Cause::of(&error), Outcome::Held);
                None
            }
        }
    }

    /// Subscription `at`'s mark `mark` on `stream`, past `seen`, the head
    /// its caller saw, reported if the stream's head read now is behind it
    /// too ([`Anomalous::Ahead`]): the feed may be behind the stream. A
    /// head that cannot be read is taken as `seen`, so the mark is
    /// reported against what is known; the mark is taken as read either
    /// way.
    async fn past_head(&self, store: &'s P, at: usize, (stream, seen): (&Cover, u64), mark: u64) {
        let read = match StreamRef::try_from(stream) {
            Ok(stream_ref) => store.head(stream_ref).await.ok(),
            Err(_) => None,
        };
        let head = read.map_or(seen, |head| head.next_sequence);
        if mark > head {
            self.anomaly(at, stream, Anomalous::Ahead { mark, head });
        }
    }

    /// Move subscription `at`'s restart cursor to where the feed is now,
    /// if nothing it names since the cursor is owed (each stream's mark
    /// read as a drive reads it): one read of the feed. A subscription
    /// with no cursor saved (no start has driven it) keeps none.
    async fn advance_driven(
        &self,
        store: &'s P,
        at: usize,
        restart: Restart<'s>,
    ) -> Result<(), D::Error> {
        let name = self.runs[at].pool.name.as_str();
        let held = self.cursor(at).clone();
        let kept = match held {
            Some(kept) => Some(kept),
            None => restart
                .cursors
                .kept(name)
                .await
                .map_err(stored::<D::Error>)?,
        };
        let Some(since) = kept else {
            return Ok(());
        };
        *self.cursor(at) = Some(since.clone());
        let changed = restart.changes.changed_through(&since, CHANGES_PAGE).await;
        let changed = match changed {
            Ok(changed) => changed,
            Err(error) => return Err(self.unless_lost(error.into()).await),
        };
        let (changes, next) = match changed {
            Changed::Overflow { next } => {
                self.overflowed(at, restart, next).await;
                return Ok(());
            }
            Changed::Streams { changes, next } => (changes, next),
        };
        if next == since {
            return Ok(());
        }
        let scope = &self.runs[at].pool.scope;
        for change in changes.iter().filter(|c| scope.holds(&c.stream)) {
            match self.marked(store, at, (&change.stream, change.head)).await {
                Some(mark) if mark >= change.head => {}
                _ => return Ok(()),
            }
        }
        self.kept_at(at, restart, next).await;
        Ok(())
    }
}

/// A store's failure as a drive's error.
fn stored<E: From<StoreError>>(error: StoreError) -> E {
    E::from(error)
}

/// Subscription `name`'s position on `stream` in the hub's own store.
async fn stored_mark<P: PositionStore>(
    store: &P,
    name: &str,
    stream: &Cover,
) -> Result<u64, StoreError> {
    let key = PositionKey {
        handler: name,
        stream: StreamRef::try_from(stream)?,
    };
    store.position(key).await
}
