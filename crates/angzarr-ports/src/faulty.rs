//! A store that fails what a test says, and lets "another process" act
//! between its calls: [`FaultyStore`], wrapping any backend (usually
//! [`MemoryStore`](crate::memory::MemoryStore)). For a caller's tests of
//! what it does when a write is refused or lost, a read cannot be made, or
//! the store changes between its read and its write. Feature `faulty`.
//!
//! - **Scripted faults** ([`FaultyStore::fail`]): the next writes and
//!   deletes go wrong as a list of [`Fault`]s says, in order: the store
//!   could not say, the write landed and its answer was lost, someone
//!   appended first, a sequence no retry mends, or any [`StoreError`].
//!   [`FaultyStore::fail_read`] fails one stream read
//!   ([`FaultyStore::fail_read_with`], with the error given), and
//! - **A medium that refuses** ([`FaultyStore::refuse_writes`]): every
//!   write fails, the test write ([`EventStore::probe`]) with them, until
//!   the test says it takes them again: a full disk, then room.
//! - **Interleavings** ([`FaultyStore::before`]): what another process
//!   does to the store, run just before the call the [`At`] names (the
//!   next write, delete, stream read, read unit's read, position read, reactor's
//!   start, read of the dead letters, read of the outbox, lookup of a command, or whichever of the first three
//!   comes first).
//! - **What happened**: every write as it was made ([`WriteRecord`]), the
//!   attempts, the read units begun and the pages they read.
//! - [`FaultyStore::hollow`] makes every stream read back without its events but the
//!   last: a stream that lost them.
//!
//! The wrapper has these ports of the inner store's, each where the inner
//! store has it, passed through: the base ones ([`EventStore`],
//! [`SnapshotStore`], [`PositionStore`]; [`EventStore`]'s hooked write
//! and lock wait among them), [`Store`](crate::Store)'s runtime state,
//! [`Delete`](crate::Delete), [`Buffer`], [`CommitNotify`], [`Watch`], [`ListStreams`],
//! [`Processed`], [`DeadLetterStore`] and [`ReadStore`].
//! It has no other: not
//! [`ReadUntilTime`](crate::ReadUntilTime), [`Export`](crate::Export),
//! [`Import`](crate::Import), [`Migrations`](crate::Migrations) or
//! [`Backup`](crate::Backup).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_proto::v1::{Cover, EventMeta, EventPage, Snapshot};
use coded_diagnostic::code;

use crate::buffer::{Buffer, Ids, LineFacts, TakeIn, TakenIn};
use crate::notify::{CommitNotify, CommitWait, Follower};
use crate::store::{
    Begun, ChangeToken, DeadLetterStore, EventStore, Letter, LetterId, ListStreams, PositionStore,
    Processed, ReadStore, ReadUnit, SnapshotStore, Standing, Start, Watch, Write, Written,
};
use crate::stream::{PositionKey, Slice, StreamRef};
use crate::{BoxFuture, Cause, StoreError, Timestamp, Uuid};

/// How one write (or delete) goes wrong.
#[derive(Clone, PartialEq, Debug)]
pub enum Fault {
    /// Nothing goes wrong: a write before the one meant to fail.
    Sound,
    /// It fails and nothing lands: the store could not say
    /// ([`StoreError::Unavailable`], under [`INJECTED`]).
    Unavailable,
    /// It lands, then reports failure: the answer was lost.
    LandsThenFails,
    /// It is refused, landing nothing: someone appended first
    /// ([`StoreError::Conflict`], its stream the write's, one past what
    /// it expected).
    Conflict,
    /// It fails in a way no retry mends ([`StoreError::Discontinuous`]).
    Discontinuous,
    /// It fails with this error, landing nothing.
    Error(StoreError),
}

/// The code of the cause of an injected [`StoreError::Unavailable`]: a
/// test's failure, never rendered, so it has no message in any catalog.
pub const INJECTED: &str = code!("faulty-injected");

/// Where an interleaving runs: just before the next call of a kind, or its answer.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum At {
    /// A [`EventStore::write`].
    Write,
    /// A `Delete::delete`.
    Delete,
    /// A stream read ([`EventStore::read`], and the `head` that reads).
    Read,
    /// A stream read through a read unit ([`ReadUnit::read`]).
    UnitRead,
    /// A handler's position read ([`PositionStore::position`]): what a
    /// policy's run reads before it reads its stream, so another writer
    /// can run between a commit and the run it sets off.
    Position,
    /// A reactor's start begun, gone on with or ended ([`PositionStore::start`]).
    Start,
    /// A compensation noted ([`PositionStore::note_compensation`]).
    Note,
    /// Where a handler stands, asked ([`PositionStore::standing`]).
    Standing,
    /// A read of the dead letters ([`DeadLetterStore::letters`]).
    Letters,
    /// A [`DeadLetterStore::discard`].
    Discard,
    /// A read of the outbox ([`EventStore::open_streams`], [`EventStore::waiting`],
    /// [`EventStore::backlog`]).
    Outbox,
    /// Facts taken in ([`Buffer::take_in`]).
    TakeIn,
    /// A look for a command's events ([`EventStore::find_command`]).
    Lookup,
    /// The answer of a snapshot read ([`SnapshotStore::read_snapshot`]), the caller not
    /// there yet.
    SnapshotRead,
    /// The answer of a write that landed, the caller not there yet.
    Landed,
    /// Whichever comes first of a write, a delete and a stream read.
    Any,
}

impl At {
    /// Whether a call made `at` is one this names. `Any` names every kind of
    /// call but a read unit's read, a position read, a reactor's start, a
    /// compensation's note, a read of the dead letters or of the outbox, one of them thrown out, a lookup, and an answer; `at`
    /// is a call, so never `Any`.
    fn names(self, at: At) -> bool {
        let named = matches!(at, At::Write | At::Delete | At::Read);
        self == at || (self == At::Any && named)
    }
}

/// What another process does to the store: run once, given the store
/// underneath.
pub type Meanwhile<S> = Box<dyn FnOnce(&S) + Send>;

/// One write, as it was made.
#[derive(Clone, Default, PartialEq, Debug)]
pub struct WriteRecord {
    /// The stream it appended to, if any, and how many events.
    pub wrote: Option<(Cover, usize)>,
    /// Every position it put: (handler, stream, next).
    pub positions: Vec<(String, Cover, u64)>,
    /// The event it said its owner failed on, if any: (handler, stream,
    /// sequence).
    pub failure: Option<(String, Cover, u64)>,
    /// The snapshot it carried ([`crate::Append::snapshot`]), if any.
    pub snapshot: Option<Snapshot>,
    /// Whether it landed.
    pub landed: bool,
}

impl WriteRecord {
    fn of(write: &Write<'_>) -> WriteRecord {
        WriteRecord {
            wrote: write
                .events
                .map(|append| (append.stream.to_cover(), append.pages.len())),
            positions: write
                .marks
                .iter()
                .map(|mark| (write.owner.to_string(), mark.stream.to_cover(), mark.next))
                .collect(),
            failure: write.failure.map(|failure| {
                let stream = failure.stream.to_cover();
                (write.owner.to_string(), stream, failure.position)
            }),
            snapshot: write.events.and_then(|e| e.snapshot).cloned(),
            landed: false,
        }
    }
}

/// An interleaving, armed.
struct Hook<S> {
    at: At,
    /// Calls `at` still to pass before it runs.
    skip: u32,
    run: Meanwhile<S>,
}

/// What a test told the store, and what the store saw.
struct Script<S> {
    faults: VecDeque<Fault>,
    /// What the medium refuses every write with, while it does.
    refusing: Option<StoreError>,
    /// Test writes made.
    probes: u32,
    hooks: Vec<Hook<S>>,
    /// What the next write's answer waits for; on that stream alone, if one is named.
    late: Option<(Option<Cover>, BoxFuture<'static, ()>)>,
    writes: Vec<WriteRecord>,
    attempts: u32,
    reads: u32,
    failing_reads: BTreeMap<u32, StoreError>,
    /// Reads of the store's identity made, and which fail.
    identities: u32,
    failing_identities: BTreeSet<u32>,
    /// Snapshot writes made, and which fail and with what.
    snapshot_writes: u32,
    failing_snapshot_writes: BTreeMap<u32, StoreError>,
    hollow: bool,
    units: u32,
    unit_pages: u32,
    /// Reads of the events that are given again made, and how many more
    /// fail.
    given_again_reads: u32,
    failing_given_again: u32,
    /// How many more reads of the outbox fail.
    failing_outbox: u32,
    /// Listings of streams made ([`ListStreams`], [`Processed`], `covers`).
    listings: u32,
    /// Reads of what waits for each handler made.
    backlogs: u32,
    /// Reads of the outbox made ([`At::Outbox`]).
    outbox_reads: u32,
    /// What the next reads of the outbox wait for, each.
    held_outbox: VecDeque<BoxFuture<'static, ()>>,
    /// What the next notes of a compensation wait for, each.
    held_notes: VecDeque<BoxFuture<'static, ()>>,
}

impl<S> Default for Script<S> {
    fn default() -> Self {
        Script {
            faults: VecDeque::new(),
            refusing: None,
            probes: 0,
            hooks: Vec::new(),
            late: None,
            writes: Vec::new(),
            attempts: 0,
            reads: 0,
            failing_reads: BTreeMap::new(),
            identities: 0,
            failing_identities: BTreeSet::new(),
            snapshot_writes: 0,
            failing_snapshot_writes: BTreeMap::new(),
            hollow: false,
            units: 0,
            unit_pages: 0,
            given_again_reads: 0,
            failing_given_again: 0,
            failing_outbox: 0,
            listings: 0,
            backlogs: 0,
            outbox_reads: 0,
            held_outbox: VecDeque::new(),
            held_notes: VecDeque::new(),
        }
    }
}

/// `written`, once `late` has ended.
async fn late_after<T>(
    written: Result<T, StoreError>,
    late: Option<crate::BoxFuture<'static, ()>>,
) -> Result<T, StoreError> {
    if let Some(until) = late {
        until.await;
    }
    written
}

/// `inner`, failing what a test says. Clones share the one store
/// underneath and one script.
pub struct FaultyStore<S> {
    inner: Arc<S>,
    script: Arc<Mutex<Script<S>>>,
    /// As of [`FaultyStore::shared`].
    shared: bool,
}

impl<S: Default> Default for FaultyStore<S> {
    fn default() -> Self {
        FaultyStore::new(S::default())
    }
}

impl<S> Clone for FaultyStore<S> {
    fn clone(&self) -> Self {
        FaultyStore {
            inner: Arc::clone(&self.inner),
            script: Arc::clone(&self.script),
            shared: self.shared,
        }
    }
}

impl<S> FaultyStore<S> {
    /// `inner`, failing nothing yet.
    pub fn new(inner: S) -> FaultyStore<S> {
        FaultyStore {
            inner: Arc::new(inner),
            script: Arc::new(Mutex::new(Script::default())),
            shared: false,
        }
    }

    /// It, saying that other copies may use it ([`Store::is_shared`](crate::Store::is_shared)),
    /// whatever the store underneath says `[proposed]`.
    #[must_use]
    pub fn shared(self) -> FaultyStore<S> {
        FaultyStore {
            shared: true,
            ..self
        }
    }

    /// The store underneath, as another process sees it: no faults, no
    /// interleavings, nothing recorded.
    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// The next writes and deletes go wrong as `faults` say, in order, in
    /// place of any faults still due; once they run out, nothing does.
    pub fn fail(&self, faults: impl IntoIterator<Item = Fault>) {
        self.script().faults = faults.into_iter().collect();
    }

    /// The medium refuses every write from now with `refusal` (a full disk,
    /// say), or takes them again (`None`): a write, a delete
    /// and a test write ([`EventStore::probe`])
    /// each fail with it, landing nothing. The faults still due wait.
    pub fn refuse_writes(&self, refusal: Option<StoreError>) {
        self.script().refusing = refusal;
    }

    /// The medium's refusal of a write, while it refuses.
    fn medium_takes_writes(&self) -> Result<(), StoreError> {
        self.script().refusing.clone().map_or(Ok(()), Err)
    }

    /// Test writes tried ([`EventStore::probe`]).
    pub fn probes(&self) -> u32 {
        self.script().probes
    }

    /// The `nth` stream read from now (1: the next) fails: the store could
    /// not say.
    pub fn fail_read(&self, nth: u32) {
        self.fail_read_with(nth, unavailable());
    }

    /// The `nth` stream read from now (1: the next) fails with `error`.
    pub fn fail_read_with(&self, nth: u32, error: StoreError) {
        let mut script = self.script();
        let at = script.reads + nth.max(1) - 1;
        script.failing_reads.insert(at, error);
    }

    /// The `nth` read of the store's identity from now (1: the next)
    /// fails: the store could not say.
    pub fn fail_identity(&self, nth: u32) {
        let mut script = self.script();
        let at = script.identities + nth.max(1) - 1;
        script.failing_identities.insert(at);
    }

    /// The `nth` write carrying a snapshot ([`crate::Append::snapshot`])
    /// from now (1: the next) fails with `error`, landing nothing.
    pub fn fail_snapshot_write_with(&self, nth: u32, error: StoreError) {
        let mut script = self.script();
        let at = script.snapshot_writes + nth.max(1) - 1;
        script.failing_snapshot_writes.insert(at, error);
    }

    /// Run `meanwhile` just before the next call `at`.
    pub fn before(&self, at: At, meanwhile: impl FnOnce(&S) + Send + 'static) {
        self.before_nth(at, 1, meanwhile);
    }

    /// Run `meanwhile` just before the `nth` call `at` from now (1: the
    /// next).
    pub fn before_nth(&self, at: At, nth: u32, meanwhile: impl FnOnce(&S) + Send + 'static) {
        self.script().hooks.push(Hook {
            at,
            skip: nth.max(1) - 1,
            run: Box::new(meanwhile),
        });
    }

    /// The next write, or next call of a [`Buffer`] that takes facts in or says where a
    /// feed stands, is answered once `until` has ended, and lands before: whoever
    /// is told of a commit may be done with it before its writer goes on.
    pub fn answer_late(&self, until: impl Future<Output = ()> + Send + 'static) {
        self.script().late = Some((None, Box::pin(until)));
    }

    /// [`FaultyStore::answer_late`] of the next write of events to `stream`: where others
    /// write meanwhile, the next write is anybody's.
    pub fn answer_late_on(&self, stream: Cover, until: impl Future<Output = ()> + Send + 'static) {
        self.script().late = Some((Some(stream), Box::pin(until)));
    }

    /// What the answer to `write`, or to a call of the [`Buffer`]'s with none, waits for.
    fn late_for(&self, write: Option<&Write<'_>>) -> Option<BoxFuture<'static, ()>> {
        let written = write.and_then(|write| write.events.as_ref());
        let is_its = |stream: &Cover| {
            written.is_some_and(|events| StreamRef::try_from(stream) == Ok(events.stream))
        };
        let mut script = self.script();
        let late = (script.late).take_if(|(stream, _)| stream.as_ref().is_none_or(is_its));
        late.map(|(_, until)| until)
    }

    /// Whether every interleaving set to run `at` has run.
    pub fn ran(&self, at: At) -> bool {
        !self.script().hooks.iter().any(|hook| hook.at == at)
    }

    /// Every stream read back from now without its events but the last (`true`), or as
    /// it is (`false`): the later event is what shows that the others are lost.
    pub fn hollow(&self, hollow: bool) {
        self.script().hollow = hollow;
    }

    /// Every write made so far, in order, landed or not.
    pub fn writes(&self) -> Vec<WriteRecord> {
        self.script().writes.clone()
    }

    /// The stream each landed write appended to, in order (`None` for a
    /// write of positions alone).
    pub fn landed(&self) -> Vec<Option<Cover>> {
        self.script()
            .writes
            .iter()
            .filter(|w| w.landed)
            .map(|w| w.wrote.as_ref().map(|(cover, _)| cover.clone()))
            .collect()
    }

    /// Writes and deletes tried.
    pub fn attempts(&self) -> u32 {
        self.script().attempts
    }

    /// Read units begun.
    pub fn units(&self) -> u32 {
        self.script().units
    }

    /// Pages read through read units so far.
    pub fn unit_pages(&self) -> u32 {
        self.script().unit_pages
    }

    /// Reads of the events that are given again
    /// ([`DeadLetterStore::letters_given_again`]) made so far.
    pub fn given_again_reads(&self) -> u32 {
        self.script().given_again_reads
    }

    /// The next `times` such reads fail: the store could not say.
    pub fn fail_given_again_reads(&self, times: u32) {
        self.script().failing_given_again = times;
    }

    /// The next `times` reads of a handler's open streams ([`EventStore::open_streams`])
    /// or of what waits for each ([`EventStore::backlog`]) fail: the store could not say.
    pub fn fail_outbox_reads(&self, times: u32) {
        self.script().failing_outbox = times;
    }

    /// The next read of a handler's open streams, or of what waits for each, begins once
    /// `until` has ended.
    pub fn hold_outbox_read(&self, until: impl Future<Output = ()> + Send + 'static) {
        self.script().held_outbox.push_back(Box::pin(until));
    }

    /// The next note of a compensation ([`PositionStore::note_compensation`]) begins once
    /// `until` has ended.
    pub fn hold_note(&self, until: impl Future<Output = ()> + Send + 'static) {
        self.script().held_notes.push_back(Box::pin(until));
    }

    /// How often a stream was read, and how often the outbox: which streams have something
    /// that waits, what waits on one, and how much ([`At::Outbox`]).
    pub fn reads(&self) -> (u32, u32) {
        let script = self.script();
        (script.reads, script.outbox_reads)
    }

    /// How often it was asked what waits for each handler ([`EventStore::backlog`]).
    pub fn backlogs(&self) -> u32 {
        self.script().backlogs
    }

    /// How often its streams were listed: [`ListStreams`], [`Processed`] and
    /// [`EventStore::covers`].
    pub fn listings(&self) -> u32 {
        self.script().listings
    }

    fn script(&self) -> MutexGuard<'_, Script<S>> {
        locked(&self.script)
    }

    /// Whether this read of the events that are given again fails, counting it.
    fn given_again_read_fails(&self) -> bool {
        let mut script = self.script();
        script.given_again_reads += 1;
        let fails = script.failing_given_again > 0;
        script.failing_given_again = script.failing_given_again.saturating_sub(1);
        fails
    }

    /// How this snapshot write fails, if it does, counting it.
    fn snapshot_write_fails(&self) -> Option<StoreError> {
        let mut script = self.script();
        let made = script.snapshot_writes;
        script.snapshot_writes += 1;
        script.failing_snapshot_writes.remove(&made)
    }

    /// Run every interleaving due at a call `at`, outside the lock.
    fn interleave(&self, at: At) {
        let due: Vec<Meanwhile<S>> = {
            let mut script = self.script();
            let mut due = Vec::new();
            let mut kept = Vec::new();
            for mut hook in std::mem::take(&mut script.hooks) {
                match (hook.at.names(at), hook.skip) {
                    (true, 0) => due.push(hook.run),
                    (true, _) => {
                        hook.skip -= 1;
                        kept.push(hook);
                    }
                    (false, _) => kept.push(hook),
                }
            }
            script.hooks = kept;
            due
        };
        for meanwhile in due {
            meanwhile(&self.inner);
        }
    }

    /// The fault due this attempt, counting it.
    fn next_fault(&self) -> Fault {
        let mut script = self.script();
        script.attempts += 1;
        if let Some(refusal) = &script.refusing {
            return Fault::Error(refusal.clone());
        }
        script.faults.pop_front().unwrap_or(Fault::Sound)
    }

    /// How this stream read fails, if it does, counting it.
    fn read_fails(&self) -> Option<StoreError> {
        let mut script = self.script();
        let made = script.reads;
        script.reads += 1;
        script.failing_reads.remove(&made)
    }
}

/// `script`, locked, whoever panicked holding it.
fn locked<S>(script: &Mutex<Script<S>>) -> MutexGuard<'_, Script<S>> {
    script.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The store could not say: a test's injected failure.
fn unavailable() -> StoreError {
    StoreError::transient(Cause::new(INJECTED, []))
}

/// What `fault` makes of an attempt on `stream` expecting `expected`:
/// refused with its error, landing nothing, or landed, its answer lost
/// (`Ok(true)`) or not (`Ok(false)`).
fn judged(fault: Fault, stream: Cover, expected: u64) -> Result<bool, StoreError> {
    match fault {
        Fault::Sound => Ok(false),
        Fault::LandsThenFails => Ok(true),
        Fault::Unavailable => Err(unavailable()),
        Fault::Conflict => Err(StoreError::conflict(stream, expected, expected + 1)),
        Fault::Discontinuous => Err(StoreError::discontinuous(stream, expected, expected + 2)),
        Fault::Error(error) => Err(error),
    }
}

impl<S: EventStore> FaultyStore<S> {
    /// A read of the outbox: held and failed as the script says, one of each at a time.
    async fn outbox_read(&self) -> Result<(), StoreError> {
        let held = self.script().held_outbox.pop_front();
        if let Some(until) = held {
            until.await;
        }
        self.interleave(At::Outbox);
        let mut script = self.script();
        script.outbox_reads += 1;
        let fails = script.failing_outbox > 0;
        script.failing_outbox = script.failing_outbox.saturating_sub(1);
        match fails {
            true => Err(unavailable()),
            false => Ok(()),
        }
    }

    /// One write, as the script says: refused before the store underneath
    /// sees it, or made there, `hook` told as the store underneath tells
    /// it ([`EventStore::write_hooked`]), and its answer kept or lost.
    async fn scripted_write(
        &self,
        write: Write<'_>,
        hook: Option<&dyn crate::WriteLockHook>,
    ) -> Result<Written, StoreError> {
        self.interleave(At::Write);
        let index = {
            let mut script = self.script();
            script.writes.push(WriteRecord::of(&write));
            script.writes.len() - 1
        };
        let (stream, expected) = write.events.map_or_else(
            || (Cover::default(), 0),
            |append| (append.stream.to_cover(), append.expected),
        );
        let lost = judged(self.next_fault(), stream, expected)?;
        if let Some(error) = write
            .events
            .and_then(|e| e.snapshot)
            .and_then(|_| self.snapshot_write_fails())
        {
            return Err(error);
        }
        let written = match hook {
            Some(hook) => self.inner.write_hooked(write, hook).await?,
            None => self.inner.write(write).await?,
        };
        self.script().writes[index].landed = true;
        self.interleave(At::Landed);
        match lost {
            true => Err(unavailable()),
            false => Ok(written),
        }
    }
}

/// The store underneath's buffer: what is taken in is refused or its answer lost as a write
/// is ([`FaultyStore::fail`]), and its reads fail and wait as the outbox's do.
impl<S: EventStore + Buffer> Buffer for FaultyStore<S> {
    async fn take_in(&self, taking: TakeIn<'_>, ids: Ids) -> Result<TakenIn, StoreError> {
        self.interleave(At::TakeIn);
        let late = self.late_for(None);
        let lost = judged(self.next_fault(), Cover::default(), 0)?;
        let taken = late_after(self.inner.take_in(taking, ids).await, late).await?;
        match lost {
            true => Err(unavailable()),
            false => Ok(taken),
        }
    }

    async fn feed_place(&self, line: StreamRef<'_>) -> Result<Option<Vec<u8>>, StoreError> {
        let late = self.late_for(None);
        if let Some(error) = self.read_fails() {
            return Err(error);
        }
        late_after(self.inner.feed_place(line).await, late).await
    }

    async fn buffered_facts(
        &self,
        line: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<LineFacts, StoreError> {
        self.interleave(At::Read);
        if let Some(error) = self.read_fails() {
            return Err(error);
        }
        self.inner.buffered_facts(line, from, to).await
    }

    async fn open_lines(
        &self,
        ingester: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.outbox_read().await?;
        self.inner.open_lines(ingester, after, limit).await
    }

    async fn buffer_backlog(&self, ingesters: &[&str]) -> Result<Vec<crate::Backlog>, StoreError> {
        self.outbox_read().await?;
        self.inner.buffer_backlog(ingesters).await
    }
}

/// The runtime state is the store's underneath, never faulted.
impl<S: crate::Store> crate::Store for FaultyStore<S> {
    fn runtime_store(&self) -> &impl crate::RuntimeStore {
        self.inner.runtime_store()
    }

    fn is_shared(&self) -> bool {
        self.shared || self.inner.is_shared()
    }
}

impl<S: EventStore> EventStore for FaultyStore<S> {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        let late = self.late_for(Some(&write));
        late_after(self.scripted_write(write, None).await, late).await
    }

    /// The store underneath's hooked write, faulted as [`EventStore::write`]
    /// is: a write refused by the script takes no lock.
    async fn write_hooked(
        &self,
        write: Write<'_>,
        hook: &dyn crate::WriteLockHook,
    ) -> Result<Written, StoreError> {
        let late = self.late_for(Some(&write));
        late_after(self.scripted_write(write, Some(hook)).await, late).await
    }

    /// The store underneath's lock wait.
    fn lock_wait(&self) -> Option<crate::SignedDuration> {
        self.inner.lock_wait()
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.interleave(At::Read);
        if let Some(error) = self.read_fails() {
            return Err(error);
        }
        let mut slice = self.inner.read(stream, from, to).await?;
        if self.script().hollow {
            let next = self.inner.head(stream).await?.next_sequence;
            slice.pages.retain(|page| page.plain_sequence() + 1 == next);
        }
        Ok(slice)
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        self.interleave(At::Lookup);
        self.inner.find_command(stream, command_id).await
    }

    /// The store underneath's test write, counted
    /// ([`FaultyStore::probes`]): refused while the medium refuses
    /// ([`FaultyStore::refuse_writes`]), and by no scripted fault, which is
    /// a write's.
    async fn probe(&self) -> Result<(), StoreError> {
        self.script().probes += 1;
        self.medium_takes_writes()?;
        self.inner.probe().await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.script().listings += 1;
        self.inner.covers(aggregate).await
    }

    /// The name of the store underneath.
    fn name(&self) -> &str {
        self.inner.name()
    }

    /// The identity of the store underneath; it fails when
    /// [`FaultyStore::fail_identity`] says.
    fn identity(
        &self,
    ) -> impl std::future::Future<Output = Result<Option<angzarr_proto::uuid::Uuid>, StoreError>>
           + crate::send::MaybeSend {
        let failed = {
            let mut script = self.script();
            let made = script.identities;
            script.identities += 1;
            script.failing_identities.remove(&made)
        };
        let read = self.inner.identity();
        async move {
            if failed {
                return Err(unavailable());
            }
            read.await
        }
    }

    async fn open_streams(
        &self,
        hearer: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.outbox_read().await?;
        let open = self.inner.open_streams(hearer, after, limit);
        open.await
    }

    async fn waiting(
        &self,
        stream: StreamRef<'_>,
        hearer: &str,
        from: u64,
        limit: usize,
    ) -> Result<Vec<u64>, StoreError> {
        self.interleave(At::Outbox);
        self.script().outbox_reads += 1;
        self.inner.waiting(stream, hearer, from, limit).await
    }

    async fn backlog(&self, hearers: &[&str]) -> Result<Vec<crate::Backlog>, StoreError> {
        self.script().backlogs += 1;
        self.outbox_read().await?;
        self.inner.backlog(hearers).await
    }
}

impl<S: SnapshotStore> SnapshotStore for FaultyStore<S> {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        let read = self.inner.read_snapshot(stream).await;
        self.interleave(At::SnapshotRead);
        read
    }
}

impl<S: PositionStore> PositionStore for FaultyStore<S> {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        self.interleave(At::Position);
        self.inner.position(key).await
    }

    /// The store underneath's: refused while the medium refuses
    /// ([`FaultyStore::refuse_writes`]), and by no scripted fault, which is a
    /// write's.
    async fn start(&self, start: Start<'_>) -> Result<Begun, StoreError> {
        self.interleave(At::Start);
        self.medium_takes_writes()?;
        self.inner.start(start).await
    }

    /// The store underneath's, faulted as a write is, for it is one of its caller's.
    async fn note_compensation(
        &self,
        key: PositionKey<'_>,
        position: u64,
    ) -> Result<(), StoreError> {
        let held = self.script().held_notes.pop_front();
        if let Some(until) = held {
            until.await;
        }
        self.interleave(At::Note);
        let lost = judged(self.next_fault(), key.stream.to_cover(), position)?;
        self.inner.note_compensation(key, position).await?;
        match lost {
            true => Err(unavailable()),
            false => Ok(()),
        }
    }

    async fn standing(&self, key: PositionKey<'_>) -> Result<Standing, StoreError> {
        self.interleave(At::Standing);
        self.inner.standing(key).await
    }
}

/// The store underneath's delete, as faults allow, in every build: where
/// delete is not enabled the store underneath refuses, and that refusal is
/// answered.
impl<S: crate::Delete> crate::Delete for FaultyStore<S> {
    async fn delete(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &EventMeta,
        hearers: &[crate::Hearer<'_>],
    ) -> Result<u64, StoreError> {
        self.interleave(At::Delete);
        let lost = judged(self.next_fault(), stream.to_cover(), expected)?;
        let deleted = self.inner.delete(stream, expected, meta, hearers).await?;
        match lost {
            true => Err(unavailable()),
            false => Ok(deleted),
        }
    }
}

impl<S: CommitNotify> CommitNotify for FaultyStore<S> {
    /// The inner store's: a commit through the wrapper is the inner
    /// store's commit.
    fn next_commit(&self) -> CommitWait {
        self.inner.next_commit()
    }

    fn follow(&self) -> Follower {
        self.inner.follow()
    }
}

impl<S: Watch> Watch for FaultyStore<S> {
    async fn change_token(&self) -> Result<ChangeToken, StoreError> {
        self.inner.change_token().await
    }
}

impl<S: ListStreams> ListStreams for FaultyStore<S> {
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.script().listings += 1;
        self.inner.list_streams(aggregate).await
    }
}

impl<S: Processed> Processed for FaultyStore<S> {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.script().listings += 1;
        self.inner.processed(handler).await
    }
}

impl<S: DeadLetterStore> DeadLetterStore for FaultyStore<S> {
    async fn letters(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        self.interleave(At::Letters);
        self.inner.letters(handler, stream, after, limit).await
    }

    async fn letters_given_again(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        if self.given_again_read_fails() {
            return Err(unavailable());
        }
        let given = self
            .inner
            .letters_given_again(handler, stream, after, limit);
        given.await
    }

    async fn give_again(&self, id: LetterId, at: Timestamp) -> Result<bool, StoreError> {
        self.medium_takes_writes()?;
        self.inner.give_again(id, at).await
    }

    async fn discard(&self, id: LetterId, forgets: bool) -> Result<bool, StoreError> {
        self.interleave(At::Discard);
        self.medium_takes_writes()?;
        self.inner.discard(id, forgets).await
    }
}

/// A read unit over a [`FaultyStore`]: its
/// pages counted, its reads interleaved ([`At::UnitRead`]).
pub struct FaultyRead<'s, S: ReadStore + 's> {
    inner: S::Reads<'s>,
    store: &'s FaultyStore<S>,
}

impl<S: ReadStore> ReadStore for FaultyStore<S> {
    type Reads<'s>
        = FaultyRead<'s, S>
    where
        Self: 's;

    async fn begin_read(&self) -> Result<FaultyRead<'_, S>, StoreError> {
        self.script().units += 1;
        Ok(FaultyRead {
            inner: self.inner.begin_read().await?,
            store: self,
        })
    }
}

impl<S: ReadStore> ReadUnit for FaultyRead<'_, S> {
    async fn covers(&mut self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.inner.covers(aggregate).await
    }

    async fn read(
        &mut self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.store.interleave(At::UnitRead);
        let slice = self.inner.read(stream, from, to).await?;
        let read = u32::try_from(slice.pages.len()).unwrap_or(u32::MAX);
        self.store.script().unit_pages += read;
        Ok(slice)
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<Snapshot>, StoreError> {
        self.inner.read_snapshot(stream).await
    }
}
