//! A store that fails what a test says, and lets "another process" act
//! between its calls: [`FaultyStore`], wrapping any backend (usually
//! [`MemoryStore`](crate::memory::MemoryStore)). For a caller's tests of
//! what it does when a write is refused or lost, a read cannot be made, or
//! the store changes between its read and its write. Feature `faulty`.
//!
//! - **Scripted faults** ([`FaultyStore::fail`]): the next writes and
//!   purges go wrong as a list of [`Fault`]s says, in order: the store
//!   could not say, the write landed and its answer was lost, someone
//!   appended first, a sequence no retry mends, or any [`StoreError`].
//!   [`FaultyStore::fail_read`] fails one stream read
//!   ([`FaultyStore::fail_read_with`], with the error given), and
//!   [`FaultyStore::fail_clear`] one outbox clear ([`Outbox::clear`],
//!   through [`EventStore::outbox`] or the store itself).
//!   [`FaultyStore::fail_replay_record`] fails one replay record
//!   ([`DeadLetterStore::record_replay`]).
//! - **A medium that refuses** ([`FaultyStore::refuse_writes`]): every
//!   write fails, the test write ([`EventStore::probe`]) with them, until
//!   the test says it takes them again: a full disk, then room.
//! - **Interleavings** ([`FaultyStore::before`]): what another process
//!   does to the store, run just before the call the [`At`] names (the
//!   next write, purge, stream read, read unit's read, position read,
//!   replay record, or whichever of the first three comes first). [`FaultyStore::after_park_marks`]: what
//!   happens between a park-marks read and its answer reaching the reader,
//!   which then holds a stale answer.
//! - **What happened**: every write as it was made ([`WriteRecord`]), the
//!   attempts, the read units begun and the pages they read.
//! - [`FaultyStore::hollow`] makes every stream read back empty: a stream
//!   purged mid-read.
//! - **Positions kept off** ([`FaultyStore::forbid_positions`]): every
//!   read, listing or write of a named handler's positions is recorded
//!   ([`PositionTouch`]), for a test of a handler whose positions the store
//!   must never hold (a projector keeping its own, decision 14.172).
//!
//! The wrapper has these ports of the inner store's, each where the inner
//! store has it, passed through: the base ones ([`EventStore`],
//! [`SnapshotStore`], [`PositionStore`]; [`EventStore`]'s hooked write
//! and lock wait among them), [`Purge`](crate::Purge),
//! [`Changes`], [`FeedCursors`], [`CommitNotify`], [`Watch`], [`ListStreams`],
//! [`Processed`], [`Outbox`], [`DeadLetterStore`] and [`ReadStore`].
//! It has no other: not
//! [`Editions`](crate::Editions) (nor so
//! [`EditionKnown`](crate::EditionKnown)),
//! [`ReadByCorrelation`](crate::ReadByCorrelation),
//! [`ReadUntilTime`](crate::ReadUntilTime), [`Export`](crate::Export),
//! [`Import`](crate::Import), [`Migrations`](crate::Migrations) or
//! [`Backup`](crate::Backup).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_proto::v1::{Cover, EventPage, Snapshot};
use coded_diagnostic::code;

use crate::notify::{CommitNotify, CommitWait, Follower};
use crate::store::{
    ChangeToken, DeadLetter, DeadLetterAt, DeadLetterKey, DeadLetterStore, EventStore, LetterId,
    ListStreams, Outbox, OutboxEntry, Position, PositionStore, Processed, ReadStore, ReadUnit,
    SnapshotStore, Watch, Write, Written,
};
use crate::stream::{PositionKey, Slice, StreamRef};
use crate::{Cause, ChangeCursor, Changed, Changes, FeedCursors, StoreError, Uuid};

/// How one write (or purge) goes wrong.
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

/// Where an interleaving runs: just before the next call of a kind.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum At {
    /// A [`EventStore::write`].
    Write,
    /// A `Purge::purge`.
    Purge,
    /// A stream read ([`EventStore::read`], and the `head` that reads).
    Read,
    /// A stream read through a read unit ([`ReadUnit::read`]).
    UnitRead,
    /// A handler's position read ([`PositionStore::position`]): what a
    /// policy's run reads before it reads its stream, so another writer
    /// can run between a commit and the run it sets off.
    Position,
    /// A dead letter's replay recorded ([`DeadLetterStore::record_replay`],
    /// [`DeadLetterStore::record_unlanded_replay`]):
    /// what a replay or a settle writes once it has read the letter and
    /// decided, so another writer's replay can land between the two.
    ReplayRecord,
    /// Whichever comes first of a write, a purge and a stream read.
    Any,
}

impl At {
    /// Whether a call made `at` is one this names. `Any` names every kind of
    /// call but a read unit's read, a position read and a replay record;
    /// `at` is a call, so never `Any`.
    fn names(self, at: At) -> bool {
        let unnamed = matches!(at, At::UnitRead | At::Position | At::ReplayRecord);
        self == at || (self == At::Any && !unnamed)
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
    /// Every dead letter it kept: (the stream it is about, its place, its
    /// component).
    pub letters: Vec<(Cover, DeadLetterAt, String)>,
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
            letters: write
                .dead_letters
                .iter()
                .map(|l| (l.stream.clone(), l.at, l.letter.source_component.clone()))
                .collect(),
            snapshot: write.events.and_then(|e| e.snapshot).cloned(),
            landed: false,
        }
    }
}

/// A call on the positions of a handler a test forbade them to
/// ([`FaultyStore::forbid_positions`]): passed through, and recorded.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum PositionTouch {
    /// Its position on `stream` read ([`PositionStore::position`]).
    Read { handler: String, stream: Cover },
    /// Every position it holds listed ([`Processed::processed`]), or every
    /// stream it waits on ([`PositionStore::waiting`]).
    Listed { handler: String },
    /// A write of its marks on `streams` made, landed or not
    /// ([`EventStore::write`]).
    Marked {
        handler: String,
        streams: Vec<Cover>,
    },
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
    writes: Vec<WriteRecord>,
    attempts: u32,
    reads: u32,
    failing_reads: BTreeMap<u32, StoreError>,
    /// Outbox clears made, and which fail.
    clears: u32,
    failing_clears: BTreeSet<u32>,
    /// Calls of the change feed made, and which fail or overflow.
    changes: u32,
    failing_changes: BTreeSet<u32>,
    overflowing_changes: BTreeSet<u32>,
    /// Reads of the store's identity made, and which fail.
    identities: u32,
    failing_identities: BTreeSet<u32>,
    /// Replay records made, and which fail.
    replay_records: u32,
    failing_replay_records: BTreeSet<u32>,
    /// Snapshot writes made, and which fail and with what.
    snapshot_writes: u32,
    failing_snapshot_writes: BTreeMap<u32, StoreError>,
    hollow: bool,
    units: u32,
    unit_pages: u32,
    /// The handlers whose positions are forbidden, and each call on them.
    forbidden: BTreeSet<String>,
    touches: Vec<PositionTouch>,
    /// Awaited by the next park-marks read once it has read, before it
    /// answers ([`FaultyStore::after_park_marks`]).
    after_park_marks: Option<Meantime>,
}

/// What happens while a read's answer is on its way: awaited once.
type Meantime = std::pin::Pin<Box<dyn Future<Output = ()> + Send>>;

impl<S> Default for Script<S> {
    fn default() -> Self {
        Script {
            faults: VecDeque::new(),
            refusing: None,
            probes: 0,
            hooks: Vec::new(),
            writes: Vec::new(),
            attempts: 0,
            reads: 0,
            failing_reads: BTreeMap::new(),
            clears: 0,
            failing_clears: BTreeSet::new(),
            changes: 0,
            failing_changes: BTreeSet::new(),
            overflowing_changes: BTreeSet::new(),
            identities: 0,
            failing_identities: BTreeSet::new(),
            replay_records: 0,
            failing_replay_records: BTreeSet::new(),
            snapshot_writes: 0,
            failing_snapshot_writes: BTreeMap::new(),
            hollow: false,
            units: 0,
            unit_pages: 0,
            forbidden: BTreeSet::new(),
            touches: Vec::new(),
            after_park_marks: None,
        }
    }
}

/// `inner`, failing what a test says. Clones share the one store
/// underneath and one script.
pub struct FaultyStore<S> {
    inner: Arc<S>,
    script: Arc<Mutex<Script<S>>>,
    /// The store underneath's outbox, as [`EventStore::outbox`] offers it
    /// here: its clears failing as the script says.
    outbox: FaultyOutbox<S>,
}

/// The outbox of a [`FaultyStore`]'s store underneath, its clears failing
/// as [`FaultyStore::fail_clear`] says.
struct FaultyOutbox<S> {
    inner: Arc<S>,
    script: Arc<Mutex<Script<S>>>,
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
            outbox: FaultyOutbox {
                inner: Arc::clone(&self.inner),
                script: Arc::clone(&self.script),
            },
        }
    }
}

impl<S> FaultyStore<S> {
    /// `inner`, failing nothing yet.
    pub fn new(inner: S) -> FaultyStore<S> {
        let inner = Arc::new(inner);
        let script = Arc::new(Mutex::new(Script::default()));
        FaultyStore {
            outbox: FaultyOutbox {
                inner: Arc::clone(&inner),
                script: Arc::clone(&script),
            },
            inner,
            script,
        }
    }

    /// The store underneath, as another process sees it: no faults, no
    /// interleavings, nothing recorded.
    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// The next writes and purges go wrong as `faults` say, in order, in
    /// place of any faults still due; once they run out, nothing does.
    pub fn fail(&self, faults: impl IntoIterator<Item = Fault>) {
        self.script().faults = faults.into_iter().collect();
    }

    /// The medium refuses every write from now with `refusal` (a full disk,
    /// say), or takes them again (`None`): a write, a purge, an outbox
    /// clear, a feed cursor kept and a test write ([`EventStore::probe`])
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

    /// The `nth` outbox clear from now (1: the next) fails, clearing
    /// nothing: the store could not say.
    pub fn fail_clear(&self, nth: u32) {
        let mut script = self.script();
        let at = script.clears + nth.max(1) - 1;
        script.failing_clears.insert(at);
    }

    /// The `nth` call of the change feed from now (1: the next) fails: the
    /// store could not say.
    pub fn fail_changes(&self, nth: u32) {
        let mut script = self.script();
        let at = script.changes + nth.max(1) - 1;
        script.failing_changes.insert(at);
    }

    /// The `nth` call of the change feed from now (1: the next) answers an
    /// overflow: the feed has lost what it kept, and a follower must read
    /// everything.
    pub fn overflow_changes(&self, nth: u32) {
        let mut script = self.script();
        let at = script.changes + nth.max(1) - 1;
        script.overflowing_changes.insert(at);
    }

    /// The `nth` read of the store's identity from now (1: the next)
    /// fails: the store could not say.
    pub fn fail_identity(&self, nth: u32) {
        let mut script = self.script();
        let at = script.identities + nth.max(1) - 1;
        script.failing_identities.insert(at);
    }

    /// The `nth` replay record from now (1: the next;
    /// [`DeadLetterStore::record_replay`] or
    /// [`DeadLetterStore::record_unlanded_replay`]) fails, recording nothing: the
    /// store could not say. What a crash between a replay's delivery and
    /// its record leaves.
    pub fn fail_replay_record(&self, nth: u32) {
        let mut script = self.script();
        let at = script.replay_records + nth.max(1) - 1;
        script.failing_replay_records.insert(at);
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

    /// The next park-marks read ([`DeadLetterStore::park_marks`]) reads
    /// the store underneath, then awaits `meantime` before it answers what
    /// it read: whatever `meantime` lets happen lands after the read, so
    /// the reader holds an answer the store no longer has.
    pub fn after_park_marks(&self, meantime: impl Future<Output = ()> + Send + 'static) {
        self.script().after_park_marks = Some(Box::pin(meantime));
    }

    /// Whether every interleaving set to run `at` has run.
    pub fn ran(&self, at: At) -> bool {
        !self.script().hooks.iter().any(|hook| hook.at == at)
    }

    /// Every stream read back from now with no events (`true`), or as it
    /// is (`false`): what a stream purged mid-read can look like.
    pub fn hollow(&self, hollow: bool) {
        self.script().hollow = hollow;
    }

    /// `handler`'s positions forbidden from now: every read, listing or
    /// write of them still made, and recorded ([`FaultyStore::position_touches`]).
    pub fn forbid_positions(&self, handler: &str) {
        self.script().forbidden.insert(handler.to_string());
    }

    /// Every call made on a forbidden handler's positions, in order.
    pub fn position_touches(&self) -> Vec<PositionTouch> {
        self.script().touches.clone()
    }

    /// `touch` recorded, if its handler's positions are forbidden.
    fn touched(&self, handler: &str, touch: impl FnOnce() -> PositionTouch) {
        let mut script = self.script();
        if script.forbidden.contains(handler) {
            script.touches.push(touch());
        }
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

    /// Writes and purges tried.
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

    fn script(&self) -> MutexGuard<'_, Script<S>> {
        locked(&self.script)
    }

    /// A replay record made (either kind): failed, if the script says it
    /// fails, else the interleavings due at it run first.
    fn replay_recorded(&self) -> Result<(), StoreError> {
        let failed = {
            let mut script = self.script();
            let made = script.replay_records;
            script.replay_records += 1;
            script.failing_replay_records.remove(&made)
        };
        if failed {
            return Err(unavailable());
        }
        self.interleave(At::ReplayRecord);
        Ok(())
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

    /// `slice`, emptied of its events where the store reads hollow.
    fn hollowed(&self, mut slice: Slice) -> Slice {
        if self.script().hollow {
            slice.pages.clear();
        }
        slice
    }
}

/// `script`, locked, whoever panicked holding it.
fn locked<S>(script: &Mutex<Script<S>>) -> MutexGuard<'_, Script<S>> {
    script.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One outbox clear, counted: `clear`, the store underneath's, run unless
/// the script fails this one, which clears nothing.
async fn scripted_clear<S, F>(script: &Mutex<Script<S>>, clear: F) -> Result<u64, StoreError>
where
    F: Future<Output = Result<u64, StoreError>>,
{
    let fails = {
        let mut script = locked(script);
        if let Some(refusal) = &script.refusing {
            return Err(refusal.clone());
        }
        let made = script.clears;
        script.clears += 1;
        script.failing_clears.remove(&made)
    };
    if fails {
        return Err(unavailable());
    }
    clear.await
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
    /// One write, as the script says: refused before the store underneath
    /// sees it, or made there, `hook` told as the store underneath tells
    /// it ([`EventStore::write_hooked`]), and its answer kept or lost.
    async fn scripted_write(
        &self,
        write: Write<'_>,
        hook: Option<&dyn crate::WriteLockHook>,
    ) -> Result<Written, StoreError> {
        self.interleave(At::Write);
        if !write.marks.is_empty() {
            let streams = write.marks.iter().map(|m| m.stream.to_cover()).collect();
            let handler = write.owner.to_string();
            self.touched(write.owner, || PositionTouch::Marked { handler, streams });
        }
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
        match lost {
            true => Err(unavailable()),
            false => Ok(written),
        }
    }
}

impl<S: EventStore> EventStore for FaultyStore<S> {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        self.scripted_write(write, None).await
    }

    /// The store underneath's hooked write, faulted as [`EventStore::write`]
    /// is: a write refused by the script takes no lock.
    async fn write_hooked(
        &self,
        write: Write<'_>,
        hook: &dyn crate::WriteLockHook,
    ) -> Result<Written, StoreError> {
        self.scripted_write(write, Some(hook)).await
    }

    /// The store underneath's lock wait.
    fn lock_wait(&self) -> Option<std::time::Duration> {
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
        let slice = self.inner.read(stream, from, to).await?;
        Ok(self.hollowed(slice))
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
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
        self.inner.covers(aggregate).await
    }

    /// The outbox underneath's, where the store underneath keeps one: its
    /// entries fail as the store's writes do, its clears as
    /// [`FaultyStore::fail_clear`] says.
    fn outbox(&self) -> Option<&dyn crate::DynOutbox> {
        self.inner
            .outbox()
            .map(|_| &self.outbox as &dyn crate::DynOutbox)
    }

    /// The letter reads underneath's, where the store underneath keeps
    /// letters: read as it reads them, never faulted.
    fn letter_reads(&self) -> Option<&dyn crate::DynLetterReads> {
        self.inner.letter_reads()
    }

    /// The runtime state underneath's, where the store underneath keeps
    /// it: used as it is, never faulted.
    fn runtime_store(&self) -> Option<&dyn crate::DynRuntimeStore> {
        self.inner.runtime_store()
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
}

impl<S: SnapshotStore> SnapshotStore for FaultyStore<S> {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.inner.read_snapshot(stream).await
    }

    async fn read_reactor_state(
        &self,
        key: PositionKey<'_>,
    ) -> Result<crate::ReactorState, StoreError> {
        self.inner.read_reactor_state(key).await
    }
}

impl<S: PositionStore> PositionStore for FaultyStore<S> {
    async fn position(&self, key: PositionKey<'_>) -> Result<Position, StoreError> {
        self.interleave(At::Position);
        self.touched(key.handler, || PositionTouch::Read {
            handler: key.handler.to_string(),
            stream: key.stream.to_cover(),
        });
        self.inner.position(key).await
    }

    async fn waiting(
        &self,
        handler: &str,
    ) -> Result<Vec<(Cover, Position, Vec<LetterId>)>, StoreError> {
        self.touched(handler, || PositionTouch::Listed {
            handler: handler.to_string(),
        });
        self.inner.waiting(handler).await
    }
}

/// The store underneath's purge, as faults allow, in every build: where
/// purge is not enabled the store underneath refuses, and that refusal is
/// answered.
impl<S: crate::Purge> crate::Purge for FaultyStore<S> {
    async fn purge(&self, stream: StreamRef<'_>, expected: u64) -> Result<u64, StoreError> {
        self.interleave(At::Purge);
        let lost = judged(self.next_fault(), stream.to_cover(), expected)?;
        let purged = self.inner.purge(stream, expected).await?;
        match lost {
            true => Err(unavailable()),
            false => Ok(purged),
        }
    }
}

/// The cursors underneath, forwarded: a scripted fault is a write's, a
/// read's or the feed's, so only a medium that refuses writes
/// ([`FaultyStore::refuse_writes`]) refuses to keep one.
impl<S: FeedCursors> FeedCursors for FaultyStore<S> {
    async fn feed_cursor(&self, key: &str) -> Result<Option<ChangeCursor>, StoreError> {
        self.inner.feed_cursor(key).await
    }

    async fn keep_feed_cursor(&self, key: &str, cursor: &ChangeCursor) -> Result<(), StoreError> {
        self.medium_takes_writes()?;
        self.inner.keep_feed_cursor(key, cursor).await
    }
}

impl<S: Changes> Changes for FaultyStore<S> {
    /// The feed underneath, forwarded; it fails when
    /// [`FaultyStore::fail_changes`] says.
    async fn changes_cursor(&self) -> Result<ChangeCursor, StoreError> {
        self.changes_call()?;
        self.inner.changes_cursor().await
    }

    /// The feed underneath, forwarded, failing or answering an overflow when
    /// [`FaultyStore::fail_changes`] or [`FaultyStore::overflow_changes`]
    /// say.
    async fn changed_since(
        &self,
        since: &ChangeCursor,
        limit: usize,
    ) -> Result<Changed, StoreError> {
        let overflow = self.changes_call()?;
        if overflow {
            return Ok(Changed::Overflow {
                next: self.inner.changes_cursor().await?,
            });
        }
        self.inner.changed_since(since, limit).await
    }
}

impl<S> FaultyStore<S> {
    /// One call of the change feed: whether it overflows, or its failure.
    fn changes_call(&self) -> Result<bool, StoreError> {
        let mut script = self.script();
        let made = script.changes;
        script.changes += 1;
        if script.failing_changes.remove(&made) {
            return Err(unavailable());
        }
        Ok(script.overflowing_changes.remove(&made))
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
        self.inner.list_streams(aggregate).await
    }
}

impl<S: Processed> Processed for FaultyStore<S> {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.touched(handler, || PositionTouch::Listed {
            handler: handler.to_string(),
        });
        self.inner.processed(handler).await
    }
}

/// The relay's side, as the store underneath has it: entries are written,
/// and fail, in a [`Write`]; a clear fails as [`FaultyStore::fail_clear`]
/// says.
impl<S: Outbox> Outbox for FaultyStore<S> {
    async fn pending(&self, limit: usize) -> Result<Vec<OutboxEntry>, StoreError> {
        self.inner.pending(limit).await
    }

    async fn clear(&self, owner: &str, ids: &[Uuid]) -> Result<u64, StoreError> {
        scripted_clear(&self.script, self.inner.clear(owner, ids)).await
    }
}

/// The outbox [`EventStore::outbox`] offers, the store underneath's: it is
/// offered only where the store underneath offers one.
impl<S: EventStore> Outbox for FaultyOutbox<S> {
    async fn pending(&self, limit: usize) -> Result<Vec<OutboxEntry>, StoreError> {
        self.underneath().pending(limit).await
    }

    async fn clear(&self, owner: &str, ids: &[Uuid]) -> Result<u64, StoreError> {
        scripted_clear(&self.script, self.underneath().clear(owner, ids)).await
    }
}

impl<S: EventStore> FaultyOutbox<S> {
    /// The store underneath's outbox, which [`EventStore::outbox`] offers
    /// this one in front of.
    fn underneath(&self) -> &dyn crate::DynOutbox {
        (self.inner.outbox()).expect("offered only where the store underneath keeps an outbox")
    }
}

impl<S: DeadLetterStore> DeadLetterStore for FaultyStore<S> {
    async fn dead_letters(&self, stream: StreamRef<'_>) -> Result<Vec<DeadLetter>, StoreError> {
        self.inner.dead_letters(stream).await
    }

    async fn dead_letter(&self, key: DeadLetterKey<'_>) -> Result<Option<DeadLetter>, StoreError> {
        self.inner.dead_letter(key).await
    }

    async fn dead_lettered(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.inner.dead_lettered(aggregate).await
    }

    async fn drain_dead_letters(
        &self,
        stream: StreamRef<'_>,
    ) -> Result<Vec<DeadLetter>, StoreError> {
        self.inner.drain_dead_letters(stream).await
    }

    async fn remove_dead_letters(&self, keys: &[DeadLetterKey<'_>]) -> Result<u64, StoreError> {
        self.inner.remove_dead_letters(keys).await
    }

    async fn letter_counts(&self) -> Result<crate::LetterCounts, StoreError> {
        self.inner.letter_counts().await
    }

    async fn kept_letters(
        &self,
        after: Option<crate::LetterId>,
        limit: usize,
    ) -> Result<Vec<crate::KeptLetter>, StoreError> {
        self.inner.kept_letters(after, limit).await
    }

    async fn kept_letter(
        &self,
        id: crate::LetterId,
    ) -> Result<Option<crate::KeptLetter>, StoreError> {
        self.inner.kept_letter(id).await
    }

    async fn record_replay(
        &self,
        id: crate::LetterId,
        replay: &crate::Replay,
    ) -> Result<bool, StoreError> {
        self.replay_recorded()?;
        self.inner.record_replay(id, replay).await
    }

    async fn record_unlanded_replay(
        &self,
        id: crate::LetterId,
        replay: &crate::Replay,
    ) -> Result<crate::Unlanded, StoreError> {
        self.replay_recorded()?;
        self.inner.record_unlanded_replay(id, replay).await
    }

    async fn park_mark(
        &self,
        owner: &str,
        stream: StreamRef<'_>,
    ) -> Result<Vec<crate::LetterId>, StoreError> {
        self.inner.park_mark(owner, stream).await
    }

    async fn park_marks(&self, owner: &str) -> Result<Vec<crate::ParkMark>, StoreError> {
        let read = self.inner.park_marks(owner).await;
        let meantime = self.script().after_park_marks.take();
        if let Some(meantime) = meantime {
            meantime.await;
        }
        read
    }

    async fn feed_park_marks(&self, owner: &str) -> Result<Vec<crate::FeedParkMark>, StoreError> {
        self.inner.feed_park_marks(owner).await
    }
}

/// A read unit over a [`FaultyStore`]: as hollow as the store is, its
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
        Ok(self.store.hollowed(slice))
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<Snapshot>, StoreError> {
        self.inner.read_snapshot(stream).await
    }
}
