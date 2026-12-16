//! The event store as a transport: each subscription's owed events,
//! delivered as references read from the store at the position, nothing
//! carried or kept twice: a pull transport woken by its commit doorbell,
//! served through [`Pumped`](crate::Pumped). angzarr-embedded's bus is the
//! [`Hub`](crate::Hub) over it. It is assembled from the shared components: a
//! [`CreditGate`](crate::CreditGate) for its credit, [`Delayed`] for held
//! deliveries, and the store's recovery and resolution
//! ([`StoreRead`](crate::StoreRead), the hub's).
//!
//! - **Its cursor is the subscription's tracker's marks**: a feed opens at
//!   each stream's mark in the [`Opening`], read by the bus from the
//!   subscription's tracker wherever it keeps them, never at the store's own
//!   position records unless that tracker is the store's. A delivery the bus
//!   settles handled is not delivered again by a feed opened after the bus
//!   recorded its position. Settling handled changes nothing here.
//! - **Opened [now](crate::Start::Now)**, as the bus opens it, nothing is
//!   listed or read as the feed opens (decision 14.166): a stream is
//!   delivered once a commit touches it, from its mark, and one no mark
//!   lists from the last event the first commit the feed is told of left
//!   it at (the bus fills what lies before from the store). A stream no
//!   commit touches is never delivered. Without a change feed
//!   ([`Following::FullScan`]) the feed lists the scope's streams and
//!   their heads as it opens, to tell later what a commit touched: the
//!   cost a full scan takes on. **Opened at the
//!   [beginning](crate::Start::Beginning)**, every stream of the scope is
//!   listed at the first ask and delivered from its mark, or its first
//!   event.
//! - **Credit**: at most `instances` deliveries unsettled, and one of a
//!   stream: a stream's next event is delivered only once its last is
//!   settled.
//! - **Held**: a delivery settled held is delivered again once its delay
//!   has passed on the caller's [`Timer`], or with none at the next poll;
//!   nothing later of its stream is delivered meanwhile.
//! - **Attempts are not counted** ([`Delivery::attempt`] is `None`): the
//!   bus counts them, in memory, so after a restart a poison event's count
//!   starts again.
//! - **A purged stream** is no different: its tombstone
//!   ([`angzarr_ports::tombstone`]) is an event like another, delivered at
//!   its sequence, and what is written after it follows. Sequences never
//!   restart, so a mark stays valid across a purge, a restart included: a
//!   feed opened at a purged stream's mark delivers its tombstone first.
//! - **Woken by a commit** (the store's [`CommitNotify`], armed before each
//!   read), and by the poll on the caller's [`Timer`], comparing the
//!   store's [`Watch`] token: a store without push has the poll alone.

use std::collections::{BTreeMap, BTreeSet};
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_ports::{
    BoxFuture, ChangeCursor, ChangeToken, Changed, Changes, CommitNotify, CommitSignal, CommitWait,
    ReadStore, ReadUnit, StoreError, StreamRef, Watch, CHANGES_PAGE,
};
use angzarr_proto::v1::Cover;

use super::credit::CreditGate;
use super::retry::Delayed;
use super::transport::{
    Body, Delivery, Feed, Opening, OrderingKey, PullTransport, Settle, Start, Timer,
};
use super::Scope;

/// The store as a transport, polled on a `W`. See the module.
pub struct StoreTransport<'s, S, W: ?Sized = dyn Timer> {
    store: &'s S,
    timer: &'s W,
    every: Duration,
    push: Option<&'s dyn CommitNotify>,
    following: Following<'s>,
}

/// Where a store's commits are told apart by stream: [`Changes`], as a trait
/// object, so a transport takes the feed of a local store or a remote one
/// alike.
pub trait ChangeSource: angzarr_ports::MaybeSend + angzarr_ports::MaybeSync {
    /// The feed's cursor now.
    fn cursor(&self) -> BoxFuture<'_, Result<ChangeCursor, StoreError>>;
    /// The streams touched after `since`, at most `limit` touches' worth.
    fn since<'a>(
        &'a self,
        since: &'a ChangeCursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<Changed, StoreError>>;
}

impl<T: Changes> ChangeSource for T {
    fn cursor(&self) -> BoxFuture<'_, Result<ChangeCursor, StoreError>> {
        Box::pin(self.changes_cursor())
    }

    fn since<'a>(
        &'a self,
        since: &'a ChangeCursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<Changed, StoreError>> {
        Box::pin(self.changed_since(since, limit))
    }
}

/// A [`ChangeSource`] is a [`Changes`], so a feed follows it with the
/// ports' own [`Changes::changed_through`], as every follower does.
impl Changes for dyn ChangeSource + '_ {
    async fn changes_cursor(&self) -> Result<ChangeCursor, StoreError> {
        self.cursor().await
    }

    async fn changed_since(
        &self,
        since: &ChangeCursor,
        limit: usize,
    ) -> Result<Changed, StoreError> {
        self.since(since, limit).await
    }
}

/// How a feed learns what a commit changed. Chosen when the transport is
/// made, never silently.
#[derive(Clone, Copy)]
pub enum Following<'s> {
    /// Told by the store's change feed which streams a commit touched, with
    /// their heads: a commit costs the streams it touched, not the streams
    /// in scope. A cursor the feed does not understand (too old, unknown)
    /// is an overflow, and the feed reads everything once, correctly.
    Changes(&'s dyn ChangeSource),
    /// The store has no change feed: a commit, or a poll that finds the
    /// store changed, lists the scope's streams and reads every head, and
    /// a feed opened now lists them as it opens. Slower (a commit costs
    /// every stream in scope), correct, and the caller's explicit choice.
    FullScan,
}

impl<'s, S, W: Timer + ?Sized> StoreTransport<'s, S, W> {
    /// Deliveries from `store`, polled every `every` on `timer`, learning
    /// what a commit changed as `following` says.
    pub fn new(
        store: &'s S,
        timer: &'s W,
        every: Duration,
        following: Following<'s>,
    ) -> StoreTransport<'s, S, W> {
        StoreTransport {
            store,
            timer,
            every,
            push: None,
            following,
        }
    }

    /// Woken by every commit `notify` pushes too.
    pub fn pushed_by(mut self, notify: &'s dyn CommitNotify) -> StoreTransport<'s, S, W> {
        self.push = Some(notify);
        self
    }
}

/// A store delivery's handle: its stream and sequence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreToken {
    stream: Cover,
    sequence: u64,
}

impl<S: ReadStore + Watch, W: Timer + ?Sized> PullTransport for StoreTransport<'_, S, W> {
    type Token = StoreToken;
    type Error = StoreError;
    type Feed<'t>
        = StoreFeed<'t, S, W>
    where
        Self: 't;

    async fn open<'t>(&'t self, opening: Opening<'_>) -> Result<StoreFeed<'t, S, W>, StoreError> {
        let lanes: BTreeMap<Key, Lane> = (opening.marks.iter())
            .filter(|(cover, _)| opening.scope.holds(cover))
            .map(|(cover, mark)| (key(cover), Lane::new(cover.clone(), *mark)))
            .collect();
        // Armed before the cursor and the first scan, like the cursor.
        let commit = self.push.map(CommitNotify::next_commit);
        // Taken before the first scan: what is committed between them is
        // told again, which is harmless.
        let cursor = match self.following {
            Following::Changes(changes) => Some(changes.cursor().await?),
            Following::FullScan => None,
        };
        let beginning = opening.unmarked == Start::Beginning;
        let feed = StoreFeed {
            transport: self,
            scope: opening.scope.clone(),
            state: Mutex::new(State {
                lanes,
                owed: BTreeSet::new(),
                held: BTreeSet::new(),
                gate: CreditGate::new(opening.credit),
                // From the beginning, everything is listed at the first ask.
                stale: beginning,
                owe_unseen: beginning,
                now: !beginning,
                token: None,
                cursor,
                commit,
                rings: 0,
                caught_up: 0,
                visits: 0,
            }),
            delayed: Mutex::default(),
            settled: CommitSignal::new(),
        };
        if !beginning && matches!(self.following, Following::FullScan) {
            // No change feed to say what a commit touched: what the store
            // holds as the feed opens is what later scans are told from.
            feed.scan().await?;
            feed.lock().owe_unseen = true;
        }
        Ok(feed)
    }
}

/// A stream as the feed tells streams apart.
type Key = (String, Vec<u8>, Option<String>);

fn key(cover: &Cover) -> Key {
    let root = cover.root.as_ref().map(|root| root.value.to_vec());
    (
        cover.aggregate.clone(),
        root.unwrap_or_default(),
        cover.edition.clone(),
    )
}

/// One stream of a feed.
struct Lane {
    cover: Cover,
    /// The next sequence never delivered.
    cursor: u64,
    /// The stream's next sequence, as last read.
    head: u64,
    /// Its one delivery out, unsettled.
    out: Option<u64>,
    /// Settled held, waiting to be released: at its delay if `delayed`,
    /// else at the next poll.
    held: Option<u64>,
    delayed: bool,
    /// Released: owed again.
    again: Option<u64>,
    /// Whether the store lists it.
    listed: bool,
    /// Its head as the feed last read it, if it has: a scan that finds
    /// another has found it touched.
    base: Option<u64>,
}

impl Lane {
    fn new(cover: Cover, mark: u64) -> Lane {
        Lane {
            cover,
            cursor: mark,
            head: 0,
            out: None,
            held: None,
            delayed: false,
            again: None,
            listed: false,
            base: None,
        }
    }

    /// Whether anything of it is kept or out.
    fn kept(&self) -> bool {
        self.cursor > 0 || self.out.is_some()
    }

    /// What it owes next, if nothing of it is out or held: a released
    /// sequence, or its next one.
    fn owed(&self) -> Option<u64> {
        self.owes().then(|| self.again.unwrap_or(self.cursor))
    }

    /// Whether it owes anything, credit and holds aside.
    fn owes(&self) -> bool {
        self.out.is_none()
            && self.held.is_none()
            && (self.again.is_some() || self.cursor < self.head)
    }
}

struct State {
    lanes: BTreeMap<Key, Lane>,
    /// The lanes that owe a delivery now ([`Lane::owes`]), in the order they
    /// are picked: kept as lanes change, so a pick looks at one.
    owed: BTreeSet<Key>,
    /// The lanes with a held delivery, so a poll releases those alone.
    held: BTreeSet<Key>,
    gate: CreditGate,
    /// Something may have been committed since the streams were read.
    stale: bool,
    /// Whether a scan owes a stream the feed has no head for (see
    /// [`StoreFeed::scan`]): from the beginning always, and once a feed
    /// opened now with no change feed has listed what it opened on.
    owe_unseen: bool,
    /// Opened now: a stream no mark lists and the change feed names first
    /// is delivered from the last event it names.
    now: bool,
    /// The store's change token at the last read.
    token: Option<ChangeToken>,
    /// Where the store's change feed was at the last refresh, if it has one.
    cursor: Option<ChangeCursor>,
    /// The wait for the next commit, kept between calls and armed again at
    /// the instant it rings, before what the commit changed is read: no
    /// commit falls between one read and the next wait, nor between two
    /// calls (a call may end, or be dropped, at any await).
    commit: Option<CommitWait>,
    /// How many times the wait rang, and how many of those the change feed
    /// has been read for: a ring is owed a read until one that began after
    /// it completes, however a call ends meanwhile.
    rings: u64,
    caught_up: u64,
    /// How many times a lane's place in the owed and held sets was brought
    /// up to date (a test reads it).
    visits: usize,
}

impl State {
    /// Bring `key`'s place in the owed and held sets up to its lane.
    fn sync(&mut self, key: &Key) {
        self.visits += 1;
        let Some(lane) = self.lanes.get(key) else {
            self.owed.remove(key);
            self.held.remove(key);
            return;
        };
        match lane.owes() {
            true => self.owed.insert(key.clone()),
            false => self.owed.remove(key),
        };
        match lane.held.is_some() {
            true => self.held.insert(key.clone()),
            false => self.held.remove(key),
        };
    }

    /// Rebuild the owed and held sets from every lane.
    fn sync_all(&mut self) {
        self.owed = (self.lanes.iter())
            .filter(|(_, lane)| lane.owes())
            .map(|(key, _)| key.clone())
            .collect();
        self.held = (self.lanes.iter())
            .filter(|(_, lane)| lane.held.is_some())
            .map(|(key, _)| key.clone())
            .collect();
    }

    /// A stream the change feed named, at `head` (its next sequence, 0 if
    /// the store holds nothing of it). A
    /// purge is a write like another: the tombstone is its next event.
    fn seen(&mut self, cover: Cover, head: u64) {
        let key = key(&cover);
        if head == 0 {
            if let Some(lane) = self.lanes.get_mut(&key) {
                lane.listed = false;
                lane.head = 0;
                lane.base = Some(0);
            }
        } else {
            let from = match self.now {
                true => head - 1,
                false => 0,
            };
            let lane = (self.lanes.entry(key.clone())).or_insert_with(|| Lane::new(cover, from));
            lane.listed = true;
            lane.head = head;
            lane.base = Some(head);
        }
        self.sync(&key);
    }

    /// A stream a scan listed at `head`: owed from its lane's cursor where
    /// its head moved since the feed last read it, or, one the feed never
    /// read, where it owes the unseen ([`State::owe_unseen`]); otherwise its
    /// head is only noted, at its cursor for a stream no mark lists.
    fn listed(&mut self, key: Key, cover: Cover, head: u64) {
        let owe = self.owe_unseen;
        let lane = self.lanes.entry(key).or_insert_with(|| {
            let from = if owe { 0 } else { head };
            Lane::new(cover, from)
        });
        lane.listed = true;
        let moved = match lane.base {
            Some(base) => base != head,
            None => owe,
        };
        if moved {
            lane.head = head;
        }
        lane.base = Some(head);
    }
}

/// `scope`'s streams and each one's next sequence, as one read unit saw
/// `store`.
async fn listed<S: ReadStore>(
    store: &S,
    scope: &Scope,
) -> Result<BTreeMap<Key, (Cover, u64)>, StoreError> {
    let mut listed = BTreeMap::new();
    let mut reads = store.begin_read().await?;
    for aggregate in scope.aggregates() {
        for cover in reads.covers(aggregate).await? {
            let head = reads.head(StreamRef::try_from(&cover)?).await?;
            listed.insert(key(&cover), (cover, head.next_sequence));
        }
    }
    Ok(listed)
}

/// One subscription's deliveries from the store.
pub struct StoreFeed<'t, S, W: ?Sized = dyn Timer> {
    transport: &'t StoreTransport<'t, S, W>,
    scope: Scope,
    state: Mutex<State>,
    /// Held deliveries waiting out their delay, by stream.
    delayed: Mutex<Delayed<'t, Key>>,
    /// Rung at each settlement.
    settled: CommitSignal,
}

/// What a feed looks at, once it has armed its waits again, after being woken.
enum Check {
    Nothing,
    /// What the change feed (or, without one, a scan) says changed.
    Refresh,
    /// The store's change token against the one at the last read.
    Token,
}

/// What woke a waiting feed.
enum Woken {
    Commit,
    Tick,
    Due(Vec<Key>),
    Settled,
}

impl<S: ReadStore + Watch, W: Timer + ?Sized> StoreFeed<'_, S, W> {
    fn lock(&self) -> MutexGuard<'_, State> {
        // Nothing panics under the lock with the state half-changed.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Read the scope's streams and heads, as one read unit saw the store:
    /// a stream whose head moved since the feed last read it is owed from
    /// its cursor ([`State::listed`]).
    async fn scan(&self) -> Result<(), StoreError> {
        let store = self.transport.store;
        let token = store.change_token().await?;
        let listed = listed(store, &self.scope).await?;
        let mut state = self.lock();
        state.stale = false;
        state.token = Some(token);
        for lane in state.lanes.values_mut() {
            lane.listed = false;
        }
        for (key, (cover, head)) in listed {
            state.listed(key, cover, head);
        }
        state.lanes.retain(|_, lane| lane.listed || lane.kept());
        for lane in state.lanes.values_mut().filter(|lane| !lane.listed) {
            lane.head = 0;
        }
        state.sync_all();
        Ok(())
    }

    /// Refresh the streams the store's change feed names as touched since
    /// the last refresh, reading each head and nothing else; everything, as
    /// a scan, if the feed cannot say. Without a feed, everything is stale.
    async fn refresh(&self) -> Result<(), StoreError> {
        let Following::Changes(changes) = self.transport.following else {
            self.lock().stale = true;
            return Ok(());
        };
        let Some(since) = self.lock().cursor.clone() else {
            self.lock().stale = true;
            return Ok(());
        };
        let answer = changes.changed_through(&since, CHANGES_PAGE).await?;
        let mut state = self.lock();
        match answer {
            Changed::Overflow { next } => {
                state.stale = true;
                state.cursor = Some(next);
            }
            Changed::Streams { changes, next } => {
                for change in changes {
                    if self.scope.holds(&change.stream) {
                        state.seen(change.stream, change.head);
                    }
                }
                state.cursor = Some(next);
            }
        }
        Ok(())
    }

    /// Whether a commit rang the kept wait since it was armed, polled with
    /// `cx`: if so, the wait is armed again, before anything is read.
    fn poll_commit(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.lock();
        let Some(wait) = state.commit.as_mut() else {
            return Poll::Pending;
        };
        let rung = Pin::new(wait).poll(cx);
        if rung.is_ready() {
            state.rings += 1;
            state.commit = self.transport.push.map(CommitNotify::next_commit);
        }
        rung
    }

    /// Read what the commits that rang so far changed, unless that was done.
    async fn catch_up(&self) -> Result<(), StoreError> {
        let rings = self.lock().rings;
        if self.lock().caught_up != rings {
            self.refresh().await?;
            self.lock().caught_up = rings;
        }
        Ok(())
    }

    /// Whether a commit rang since the last look, without waiting.
    fn rung(&self) -> bool {
        self.poll_commit(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    }

    /// Whether the store's change token moved since the last read: stale if so.
    async fn compare_token(&self) -> Result<(), StoreError> {
        let token = self.transport.store.change_token().await?;
        let mut state = self.lock();
        state.stale |= state.token != Some(token);
        Ok(())
    }

    /// The first delivery owed within the credit, taken out.
    fn pick(&self) -> Option<(StoreToken, Box<Delivery>)> {
        let mut guard = self.lock();
        let state = &mut *guard;
        // A lane that owes has nothing out, so only a full gate keeps it.
        if state.gate.full() {
            return None;
        }
        let at = state.owed.iter().next()?.clone();
        let lane = state.lanes.get_mut(&at)?;
        let sequence = lane.owed()?;
        lane.again = None;
        lane.cursor = lane.cursor.max(sequence + 1);
        let body = Body::Reference;
        lane.out = Some(sequence);
        let stream = lane.cover.clone();
        let ordering = OrderingKey::of(&stream);
        state.gate.take(&ordering);
        state.sync(&at);
        let token = StoreToken {
            stream: stream.clone(),
            sequence,
        };
        let delivery = Delivery {
            key: ordering,
            attempt: None,
            stream,
            sequence,
            body,
        };
        Some((token, Box::new(delivery)))
    }

    /// Release every stream held with no delay (`due` `None`: a poll), or
    /// those of `due`, whose delay passed.
    fn release(&self, due: Option<&[Key]>) {
        let mut state = self.lock();
        let candidates: Vec<Key> = match due {
            None => state.held.iter().cloned().collect(),
            Some(due) => due.to_vec(),
        };
        for key in candidates {
            let Some(lane) = state.lanes.get_mut(&key) else {
                continue;
            };
            let released = match due {
                None => !lane.delayed,
                Some(_) => true,
            };
            if released {
                if let Some(held) = lane.held.take() {
                    lane.again = Some(held);
                }
            }
            state.sync(&key);
        }
    }

    /// Wait for a commit, a settlement, a delay that passed, or `timer`.
    async fn woken(&self, timer: &mut BoxFuture<'_, ()>, settled: &mut CommitWait) -> Woken {
        poll_fn(|cx| {
            if self.poll_commit(cx).is_ready() {
                return Poll::Ready(Woken::Commit);
            }
            if Pin::new(&mut *settled).poll(cx).is_ready() {
                return Poll::Ready(Woken::Settled);
            }
            let mut delayed = self.delayed.lock().unwrap_or_else(PoisonError::into_inner);
            let due = delayed.due(cx);
            if !due.is_empty() {
                return Poll::Ready(Woken::Due(due));
            }
            timer.as_mut().poll(cx).map(|()| Woken::Tick)
        })
        .await
    }
}

impl<S: ReadStore + Watch, W: Timer + ?Sized> Feed for StoreFeed<'_, S, W> {
    type Token = StoreToken;
    type Error = StoreError;

    async fn next(&self) -> Result<(StoreToken, Box<Delivery>), StoreError> {
        let transport = self.transport;
        let mut timer = transport.timer.after(transport.every);
        let mut check = Check::Nothing;
        loop {
            // Armed before reading: a settlement after this resolves it. A
            // commit rings the feed's own wait ([`StoreFeed::poll_commit`]).
            let mut settled = self.settled.wait();
            self.rung();
            self.catch_up().await?;
            // Read after the commit wait is armed again, never before: a
            // store's feed takes time, and a commit that lands while it
            // answers must ring the wait now kept.
            match std::mem::replace(&mut check, Check::Nothing) {
                Check::Nothing => {}
                Check::Refresh => self.refresh().await?,
                Check::Token => self.compare_token().await?,
            }
            if self.lock().stale {
                self.scan().await?;
            }
            if let Some(picked) = self.pick() {
                return Ok(picked);
            }
            if self.rung() {
                // Rung while this call read: read what it changed first.
                continue;
            }
            match self.woken(&mut timer, &mut settled).await {
                Woken::Commit | Woken::Settled => {}
                Woken::Tick => {
                    timer = transport.timer.after(transport.every);
                    self.release(None);
                    check = match transport.following {
                        Following::Changes(_) => Check::Refresh,
                        Following::FullScan => Check::Token,
                    };
                }
                Woken::Due(due) => self.release(Some(&due)),
            }
        }
    }

    async fn settle(&self, token: StoreToken, settle: Settle) -> Result<(), StoreError> {
        let key = key(&token.stream);
        let delay = {
            let mut state = self.lock();
            state.gate.release(&OrderingKey::of(&token.stream));
            let mut delay = None;
            let lane = state.lanes.get_mut(&key);
            if let Some(lane) = lane.filter(|lane| lane.out == Some(token.sequence)) {
                lane.out = None;
                if let Settle::Held { after } = settle {
                    match after {
                        Some(after) if after.is_zero() => lane.again = Some(token.sequence),
                        after => {
                            lane.held = Some(token.sequence);
                            lane.delayed = after.is_some();
                            delay = after;
                        }
                    }
                }
            }
            state.sync(&key);
            delay
        };
        if let Some(after) = delay {
            let mut delayed = self.delayed.lock().unwrap_or_else(PoisonError::into_inner);
            delayed.hold(key, after, self.transport.timer);
        }
        self.settled.notify();
        Ok(())
    }

    /// Nothing is held beyond the feed's own memory: its cursor is the
    /// subscription's tracker's marks, which the bus has written, and a
    /// delivery unsettled is delivered again by the next feed.
    async fn close(self) -> Result<(), StoreError> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "store.test.rs"]
mod tests;
