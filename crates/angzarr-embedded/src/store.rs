//! The storage ports are angzarr-ports': one async trait set, shared with
//! angzarr, held to one conformance suite (`angzarr_ports::contract`), with
//! an in-memory backend (`angzarr_ports::memory::MemoryStore`, feature
//! `memory`) and a SQLite one (angzarr-store-sqlite). angzarr-embedded has no store
//! trait of its own, and re-exports the shared ones here.
//!
//! **There is no unit of work.** Each handling step the kernel runs makes
//! ONE atomic [`EventStore::write`] of its stream's events at the length
//! the step loaded, landing whole or not at all. A write is one
//! component's (owner-scoped): a policy's position on its source is the
//! policy's own write, after its step's, conditional on the mark it read
//! ([`StoreError::PositionMoved`] when another instance moved it).
//! A race is caught by that length ([`StoreError::Conflict`]); nothing is
//! held open between a step's reads and its write. Every write that moves
//! a reader's position (a policy's, a process manager's, an inline
//! projector's) is made through [`step_write`], which holds the one rule
//! for a refused mark. A step's dedup lookup
//! comes before its write; a snapshot that is due is in it.
//!
//! **What the kernel needs of a store** is the base ports, [`Store`]: it
//! reads snapshots, streams and positions, looks commands up, and writes,
//! a step's dead letters in its write (kept by a store that is a
//! [`DeadLetterStore`], dropped by one that is not).
//! The rest (purge, read units, watch, the outbox, editions) is the
//! application's, through the store directly.
//!
//! **Opaque.** A store keeps angzarr's pages as written and never decodes a
//! payload; upcasting is the kernel's, on every read. A page the kernel
//! cannot replay is the kernel's [`KernelError::Unreadable`](super::KernelError::Unreadable);
//! a store's [`StoreError::Unreadable`] is bytes the store cannot return.
//!
//! **Absent is empty.** A stream with no events reads as an empty
//! [`Slice`] at 0: "no such stream" and "empty" are one answer, so a
//! snapshot whose stream has no events is never used.
//!
//! **Editions** are per-stream forks (14.32), the store's to enforce: an
//! edition stream never forked reads as main's, and a write to it is
//! refused ([`StoreError::EditionNotForked`]). The kernel reads the fork
//! from the stream it loads, and refuses every input to an unforked
//! edition stream, a client's or a reaction's, at its load, before business
//! code (`ANGZARR_REASON_EDITION_NOT_FORKED`): a client is answered, a
//! reaction is dead-lettered. The kernel creates no edition.

use angzarr_proto::v1::{Cover, EventPage, Sequence, Snapshot, Uuid};

use std::collections::HashMap;

use angzarr_ports::{Codec, Message, Page};
use angzarr_proto::Any;

use super::dead_letter::CallLetters;
use super::log::{self, Lost};
use super::publish::Publishing;
use super::route::Handed;
use super::snapshot_policy::StepState;
use super::state_cache::StateCache;

pub use angzarr_ports::{
    Append, ChangeToken, CommitNotify, CommitWait, DeadLetter, DeadLetterAt, DeadLetterKey,
    DeadLetterStore, EventStore, Head, LetterId, ListStreams, Mark, Outbox, OutboxEntry, Position,
    PositionKey, PositionStore, Processed, ReadByCorrelation, ReadStore, ReadUnit, ReadUntilTime,
    Slice, SnapshotStore, Store, StoreError, StreamRef, Waiting, Watch, Write, Written,
};

/// The purge port, in every build; without the `purge` feature every
/// store angzarr ships refuses it (`StoreError::PurgeNotEnabled`).
pub use angzarr_ports::Purge;

/// A policy's position on the stream it consumes, moved past a trigger:
/// `handler`'s on `stream`, from `held` (the position its run read when it
/// took the trigger, or last marked itself) to `next`. Its mark is
/// conditional on `held`, never on a position read again before the write:
/// one read again would take another chain's move as its own and write
/// `next` over it, moving the position back.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Advance<'a> {
    pub(crate) handler: &'a str,
    pub(crate) stream: &'a Cover,
    pub(crate) held: u64,
    pub(crate) next: u64,
    /// Whether the handler still waits on the stream once there: its waiting
    /// mark stood, and `next` is not the stream's end ([`Stands`]).
    pub(crate) unfinished: bool,
}

/// Where a step's handler stands on its trigger's stream, and what the
/// step's mark says of it once past the trigger: whether a waiting mark
/// stays, because it stood and more is owed ([`Waiting::Unfinished`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Stands {
    pub(crate) next: u64,
    pub(crate) unfinished: bool,
}

impl From<u64> for Stands {
    /// At `next`, waiting on nothing.
    fn from(next: u64) -> Stands {
        Stands {
            next,
            unfinished: false,
        }
    }
}

impl<'a> Advance<'a> {
    /// The store's mark of this advance: from `held` to `next` on its
    /// stream (a malformed one is [`StoreError::MalformedStream`]).
    pub(crate) fn mark(&self) -> Result<Mark<'a>, StoreError> {
        Ok(Mark {
            stream: StreamRef::try_from(self.stream)?,
            expected: self.held,
            next: self.next,
            waiting: self.unfinished.then_some(Waiting::Unfinished),
        })
    }
}

/// What a reader's step write came to ([`step_write`]).
#[derive(Debug)]
pub(crate) enum Stepped {
    /// The write landed whole.
    Landed,
    /// Another instance moved the position to the write's next or past
    /// ([`StoreError::covers_mark`]): it did the step. Nothing of the
    /// write landed but its dead letters, and its outputs are owed to no
    /// one: the caller relays none of them.
    Covered,
}

/// A reader's step write (a policy's, a process manager's or an inline
/// projector's: its events,
/// its marks, its outbox entries, its dead letters, all `write.owner`'s),
/// with the one rule for a refused mark:
///
/// - landed: [`Stepped::Landed`];
/// - refused [`StoreError::PositionMoved`] at the marks' next or past
///   (the greatest `next` of the write's marks): another instance did the
///   step, [`Stepped::Covered`]. The step's dead letters are its own
///   failures still, so they are kept in a write of their own;
/// - refused [`StoreError::Conflict`] on the step's events (a process
///   manager's, appended at a length another write moved) while the
///   position, read after the refusal, is at that next or past: another
///   instance did the step whole, [`Stepped::Covered`] as above. The store
///   checks the append before the mark, so the step's events lose the race
///   first; running the step again on the new head would only reach the
///   same answer;
/// - refused otherwise, a [`StoreError::PositionMoved`] short of the next
///   or a [`StoreError::Conflict`] whose position is short of it included:
///   the error, for the caller to re-read and run again or to answer.
///
/// Every refusal for contention, covered or answered, is logged at warn
/// ([`log::contention`]), naming `write.owner` as the component that lost.
pub(crate) async fn step_write<S: EventStore + PositionStore>(
    store: &S,
    write: Write<'_>,
) -> Result<Stepped, StoreError> {
    let last = write.marks.iter().max_by_key(|mark| mark.next);
    let refused = match store.write(write).await {
        Ok(_written) => return Ok(Stepped::Landed),
        Err(refused) => refused,
    };
    let covered = match (refused.first(), last) {
        (StoreError::Conflict { .. }, Some(mark)) => mark_covered(store, write.owner, mark).await?,
        (refused, Some(mark)) => refused.covers_mark(mark.next),
        (_, None) => false,
    };
    let lost = match covered {
        true => Lost::Covered,
        false => Lost::Answered,
    };
    log::contention(write.owner, &refused, lost);
    if !covered {
        return Err(refused);
    }
    write_owned_letters(store, write.dead_letters).await?;
    Ok(Stepped::Covered)
}

/// Whether `owner`'s position on `mark`'s stream, as the store holds it
/// now, is at `mark`'s next or past: another instance did the step.
async fn mark_covered<S: PositionStore>(
    store: &S,
    owner: &str,
    mark: &Mark<'_>,
) -> Result<bool, StoreError> {
    let key = PositionKey {
        handler: owner,
        stream: mark.stream,
    };
    Ok(store.position(key).await?.next >= mark.next)
}

/// `advance`'s mark alone, as `advance.handler`'s step write
/// ([`step_write`]): a reader's position past an event it is never called
/// for (a framework meta-event, a tombstone).
pub(crate) async fn step_mark<S: EventStore + PositionStore>(
    store: &S,
    advance: &Advance<'_>,
) -> Result<Stepped, StoreError> {
    let marks = [advance.mark()?];
    step_write(store, Write::marks(advance.handler, &marks)).await
}

/// Write `letters` as their components' own: one write per component,
/// none for no letters. A write holds one component's rows only.
pub(crate) async fn write_owned_letters<S: EventStore>(
    store: &S,
    letters: &[DeadLetter],
) -> Result<(), StoreError> {
    write_parking_letters(store, letters, None).await
}

/// [`write_owned_letters`], each letter of `park`'s handler parking its
/// stream in the same write (decision 14.168: PARK is state the
/// coordinator writes with the failure's letter).
pub(crate) async fn write_parking_letters<S: EventStore>(
    store: &S,
    letters: &[DeadLetter],
    park: Option<Parking<'_>>,
) -> Result<(), StoreError> {
    let component = |l: &DeadLetter| l.letter.source_component.clone();
    for run in letters.chunk_by(|a, b| component(a) == component(b)) {
        let owner = run[0].letter.source_component.as_str();
        let parks = parks_of(run.len(), owner, park)?;
        let mark = (park.filter(|park| park.handler == owner)).and_then(|park| park.mark());
        let marks: Vec<Mark<'_>> = mark.transpose()?.into_iter().collect();
        let write = Write {
            dead_letters: run,
            parks: &parks,
            marks: &marks,
            ..Write::by(owner)
        };
        let Err(refused) = store.write(write).await else {
            continue;
        };
        // Another instance went past the trigger: it has nothing to wait for
        // here, and the failure is told all the same.
        let past = |mark: &Mark<'_>| refused.covers_mark(mark.next.saturating_add(1));
        if !marks.iter().any(past) {
            return Err(refused);
        }
        log::contention(owner, &refused, Lost::Covered);
        let told = Write {
            dead_letters: run,
            ..Write::by(owner)
        };
        store.write(told).await?;
    }
    Ok(())
}

/// A handler's stream to park, by the letters its failure raised.
#[derive(Clone, Copy)]
pub(crate) struct Parking<'p> {
    pub(crate) handler: &'p str,
    pub(crate) stream: &'p Cover,
    /// Where it stays, and why, saved beside its position in the write that
    /// parks it ([`Halt`]); none for a failure found once its position is
    /// past the trigger: the stream is marked when its next event finds it
    /// parked.
    pub(crate) at: Option<Halt<'p>>,
}

/// Where a parked handler stays: from `held`, the position its step read, to
/// `next`, its trigger (past framework pages before it), waiting there for
/// the failure `code`, its stable code alone.
#[derive(Clone, Copy)]
pub(crate) struct Halt<'p> {
    pub(crate) held: u64,
    pub(crate) next: u64,
    pub(crate) code: &'p str,
}

impl<'p> Parking<'p> {
    fn mark(&self) -> Option<Result<Mark<'p>, StoreError>> {
        let Halt { held, next, code } = self.at?;
        let stream = StreamRef::try_from(self.stream);
        Some(stream.map(|stream| Mark {
            stream,
            expected: held,
            next,
            waiting: Some(Waiting::Failed(code.to_string())),
        }))
    }
}

/// The parks of `count` letters of `owner`'s: each parks `park`'s stream
/// when `owner` is its handler; none otherwise.
fn parks_of<'p>(
    count: usize,
    owner: &str,
    park: Option<Parking<'p>>,
) -> Result<Vec<angzarr_ports::Park<'p>>, StoreError> {
    let Some(park) = park.filter(|park| park.handler == owner) else {
        return Ok(Vec::new());
    };
    let stream = StreamRef::try_from(park.stream)?;
    Ok((0..count)
        .map(|letter| angzarr_ports::Park { stream, letter })
        .collect())
}

/// The store operations a step makes, keyed by the wire `Cover` the kernel
/// carries. A stream with no events reads as an empty slice at 0. A write
/// that moves a position is a policy step's last, so it keeps the dead
/// letters the step raised, placed at that step's trigger (the position
/// less one, on the stream it is on); a step that moves none keeps them in
/// a write of their own ([`StorePort::write_letters`]). It is an
/// angzarr-ports store: each `Cover` as a
/// [`StreamRef`] (a malformed one is the store's
/// [`StoreError::MalformedStream`]), a read of a stream with no events as
/// `None`, a step's write as one [`Write`], with the call's dead letters
/// ([`CallLetters`]). A store that keeps no dead letters drops them
/// ([`Write::dead_letters`]); the call answers them still.
pub(crate) struct StorePort<'s, S> {
    store: &'s S,
    letters: &'s CallLetters<'s>,
    /// Where a step's committed events are published, if anywhere.
    publish: Option<Publishing<'s>>,
    /// The streams' latest states, when the kernel keeps them.
    cache: Option<&'s StateCache>,
    /// The call's events in memory, typed: what it committed, as their
    /// handlers made them, and what it read back and decoded once.
    typed: Typed<'s>,
    /// The typed payloads of the next write's pages ([`StorePort::typing`]),
    /// kept once it lands.
    staged: Vec<Option<Message>>,
}

impl<'s, S> StorePort<'s, S> {
    pub(crate) fn new(
        store: &'s S,
        letters: &'s CallLetters<'s>,
        publish: Option<Publishing<'s>>,
    ) -> StorePort<'s, S> {
        StorePort {
            store,
            letters,
            publish,
            cache: None,
            typed: Typed::default(),
            staged: Vec::new(),
        }
    }

    /// This port, decoding what it reads back through `codec`, the
    /// application's, when it has one.
    pub(crate) fn decoding(mut self, codec: Option<&'s dyn Codec>) -> StorePort<'s, S> {
        self.typed.codec = codec;
        self
    }

    /// The next write's pages typed as `messages` (each page's in order,
    /// `None` for one held as bytes alone): kept, and published so, once
    /// the write lands; dropped if it does not, for another writer's event
    /// may then stand at those sequences.
    pub(crate) fn typing(&mut self, messages: &[Option<Message>]) {
        self.staged = messages.to_vec();
    }

    /// `pages`, committed on `stream`, kept typed as `messages` (each
    /// page's in order, `None` for one held as bytes alone).
    pub(crate) fn keep_typed(
        &mut self,
        stream: &Cover,
        pages: &[EventPage],
        messages: &[Option<Message>],
    ) {
        for (page, message) in pages.iter().zip(messages) {
            if let Some(message) = message {
                let at = page.sequence.unwrap_or_default();
                self.typed.keep(stream, &at, message.clone());
            }
        }
    }

    /// The typed payloads of `pages`, events of `stream` a handler is
    /// handed: each as the call holds it in memory, or, read back from the
    /// store, decoded once through the application's codec and kept for
    /// every other handler it is handed to. A page no codec reads (none,
    /// or bytes it refuses) is handed as bytes alone, which the handler
    /// decodes, failing as it would.
    pub(crate) fn handed(&mut self, stream: &Cover, pages: &[EventPage]) -> Handed {
        let mut handed = Handed::default();
        for page in pages {
            let Some(any) = angzarr_router::page_event(page) else {
                continue;
            };
            let at = page.sequence.unwrap_or_default();
            if let Some(message) = self.typed.read(stream, &at, any) {
                handed.push(&at, message);
            }
        }
        handed
    }

    /// This port, keeping the streams' latest states in `cache`.
    pub(crate) fn cached(mut self, cache: Option<&'s StateCache>) -> StorePort<'s, S> {
        self.cache = cache;
        self
    }

    /// `stream`'s state as the cache holds it, if it keeps one.
    pub(crate) fn cached_state(&self, stream: &Cover) -> Option<Snapshot> {
        self.cache?.get(stream)
    }

    /// `snapshot`, if any, kept as `stream`'s latest state, when the port
    /// keeps them.
    pub(crate) fn keep_state(&self, stream: &Cover, snapshot: Option<&Snapshot>) {
        if let (Some(cache), Some(snapshot)) = (self.cache, snapshot) {
            cache.put(stream, snapshot);
        }
    }

    /// `stream`'s cached state dropped: it claims events the stream does
    /// not hold.
    pub(crate) fn forget_state(&self, stream: &Cover) {
        if let Some(cache) = self.cache {
            cache.forget(stream);
        }
    }

    /// The letters a write of `positions` keeps: the step's, placed at
    /// its trigger, when it moves a position; none otherwise.
    fn placed(&self, positions: &[Advance<'_>]) -> Vec<DeadLetter> {
        match positions.first() {
            Some(advance) => self
                .letters
                .place(Some((advance.stream, advance.next.saturating_sub(1)))),
            None => Vec::new(),
        }
    }

    /// `pages`, just committed on `stream`, published, when the kernel
    /// publishes ([`Publishing::committed`]: a failed publish retried as
    /// the kernel retries). The commit stands whatever the publish
    /// answers, so here is where a publish given up is decided, and
    /// reported, once: logged ([`log::publish_given_up`]) and counted
    /// (`Metrics::publish_failed`). Its events still reach a subscription
    /// from the store (`crate::publish`). Each page is published in memory
    /// ([`Page`]): typed as the call holds it, else decoded once through the
    /// application's codec, else as its bytes.
    async fn published(&mut self, stream: &Cover, pages: &[EventPage]) {
        let (Some(publishing), Some(first), Some(last)) =
            (self.publish, pages.first(), pages.last())
        else {
            return;
        };
        let pages: Vec<Page> = (pages.iter())
            .map(|page| {
                let typed = angzarr_router::page_event(page).and_then(|any| {
                    let at = page.sequence.unwrap_or_default();
                    self.typed.read(stream, &at, any)
                });
                Page::typed(page.clone(), typed)
            })
            .collect();
        if let Err(given_up) = publishing.committed(stream, &pages).await {
            let sequences = (first.plain_sequence(), last.plain_sequence());
            let failure = &*given_up.failure;
            log::publish_given_up(stream, sequences, given_up.attempts, failure);
            (publishing.metrics).publish_failed(&stream.aggregate, failure.code());
        };
    }
}

impl<S: Store> StorePort<'_, S> {
    /// One step's write: `pages` to `stream` at `expected`, as the stream's
    /// aggregate's, with the state they leave it in when it is due to be
    /// stored; once it lands, that state kept in the cache (never before:
    /// a refused write leaves the cache as it was) and the pages published (when the kernel
    /// publishes, [`crate::Publishes`]: retried, and reported once given
    /// up, the write standing); then, when there are any, the
    /// step's `positions` ((handler,
    /// the stream it consumes, its next sequence)) as
    /// [`StorePort::write_positions`] writes them. Answers the stream's new
    /// length.
    pub(crate) async fn write(
        &mut self,
        stream: &Cover,
        expected: u64,
        (pages, state): (&[EventPage], StepState<'_>),
        positions: &[Advance<'_>],
    ) -> Result<u64, StoreError> {
        let write = Write {
            events: Some(Append {
                stream: StreamRef::try_from(stream)?,
                expected,
                pages,
                snapshot: state.stored(),
            }),
            ..Write::by(&stream.aggregate)
        };
        let staged = std::mem::take(&mut self.staged);
        let written = self.store.write(write).await?;
        self.keep_typed(stream, pages, &staged);
        self.keep_state(stream, state.snapshot);
        // Committed: the write stands whatever the publish answers.
        self.published(stream, pages).await;
        if !positions.is_empty() {
            self.write_positions(positions).await?;
        }
        Ok(written.next_sequence.unwrap_or(expected))
    }

    pub(crate) async fn read_from(
        &mut self,
        stream: &Cover,
        from: u64,
    ) -> Result<Slice, StoreError> {
        self.store
            .read(StreamRef::try_from(stream)?, from, None)
            .await
    }

    /// The one page of `stream` at `at`, if it holds one: a read bounded
    /// to it, never the stream's rest.
    pub(crate) async fn read_one(&mut self, stream: &Cover, at: u64) -> Result<Slice, StoreError> {
        let to = at.saturating_add(1);
        self.store
            .read(StreamRef::try_from(stream)?, at, Some(to))
            .await
    }

    /// `stream`'s head: its next sequence.
    pub(crate) async fn head(&mut self, stream: &Cover) -> Result<u64, StoreError> {
        let head = self.store.head(StreamRef::try_from(stream)?).await?;
        Ok(head.next_sequence)
    }

    pub(crate) async fn find_command(
        &mut self,
        stream: &Cover,
        command_id: &Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        let command_id =
            angzarr_ports::Uuid::try_from(command_id).map_err(|_| StoreError::MalformedStream {
                stream: Box::new(stream.clone()),
            })?;
        self.store
            .find_command(StreamRef::try_from(stream)?, command_id)
            .await
    }

    pub(crate) async fn read_snapshot(
        &mut self,
        stream: &Cover,
    ) -> Result<Option<Snapshot>, StoreError> {
        self.store.read_snapshot(StreamRef::try_from(stream)?).await
    }

    /// The store's identity (decision 14.172, for owner review), what a
    /// projector keeping its own position is asked under.
    pub(crate) async fn identity(&self) -> Result<Option<angzarr_proto::uuid::Uuid>, StoreError> {
        self.store.identity().await
    }

    /// `handler`'s next sequence on `stream`.
    pub(crate) async fn position(
        &mut self,
        handler: &str,
        stream: &Cover,
    ) -> Result<u64, StoreError> {
        let stream = StreamRef::try_from(stream)?;
        self.store
            .position(PositionKey { handler, stream })
            .await
            .map(|at| at.next)
    }

    /// A step's positions, each handler's in a write of its own with that
    /// handler's dead letters, each mark conditional on the position its
    /// run holds ([`Advance::held`]); the step's other letters each in
    /// their component's write. A mark another instance already moved to
    /// its next or past is covered ([`StoreError::covers_mark`]): nothing
    /// is owed, and the write is no failure. A handler's write is a step
    /// write ([`step_write`]): covered, its letters are kept on their own.
    pub(crate) async fn write_positions(
        &mut self,
        positions: &[Advance<'_>],
    ) -> Result<(), StoreError> {
        let mut letters = self.placed(positions);
        for run in positions.chunk_by(|a, b| a.handler == b.handler) {
            let handler = run[0].handler;
            let marks = run
                .iter()
                .map(Advance::mark)
                .collect::<Result<Vec<_>, StoreError>>()?;
            let (own, others) = letters
                .into_iter()
                .partition(|l: &DeadLetter| l.letter.source_component == handler);
            letters = others;
            let write = Write {
                marks: &marks,
                dead_letters: &own,
                ..Write::by(handler)
            };
            step_write(self.store, write).await?;
        }
        write_owned_letters(self.store, &letters).await
    }

    /// A projector's position moved past the events it was handed:
    /// `advance`'s mark, conditional on the position it read
    /// ([`Advance::held`]), with the dead letters its handing raised, in
    /// its one step write ([`step_write`]); the step's other letters each
    /// in their component's write, first. A mark another instance covered
    /// is no failure. A mark refused otherwise is the error, its letters
    /// kept in a write of their own first: the events stay owed below the
    /// mark. A failure to keep the other letters is the error before the
    /// mark is written: the mark and its letters are unwritten, the events
    /// owed, and every letter is still the call's answer.
    pub(crate) async fn write_mark(&mut self, advance: &Advance<'_>) -> Result<(), StoreError> {
        let marks = [advance.mark()?];
        let (own, others): (Vec<DeadLetter>, Vec<DeadLetter>) = (self.placed(&[*advance]))
            .into_iter()
            .partition(|l| l.letter.source_component == advance.handler);
        write_owned_letters(self.store, &others).await?;
        let write = Write {
            marks: &marks,
            dead_letters: &own,
            ..Write::by(advance.handler)
        };
        match step_write(self.store, write).await {
            Ok(_stepped) => Ok(()),
            Err(refused) => {
                write_owned_letters(self.store, &own).await?;
                Err(refused)
            }
        }
    }

    /// The dead letters raised since the last write that kept any, in a
    /// write of their own, placed at `trigger` where a letter names no
    /// place of its own: a step that moves no position, a projector's, a
    /// dead-lettered fact's. Nothing is written when none was raised.
    pub(crate) async fn write_letters(
        &mut self,
        trigger: Option<(&Cover, u64)>,
    ) -> Result<(), StoreError> {
        self.park_letters(trigger, None).await
    }

    /// The dead letters raised since the last write that kept any, placed
    /// where each names (none is raised on a trigger), `owner`'s parking
    /// `feed` in the same write (decision 14.173: an ingester's PARK is
    /// state written with the failure's letter): another component's each
    /// in its own write first.
    pub(crate) async fn park_feed(
        &mut self,
        owner: &str,
        feed: angzarr_ports::FeedPark<'_>,
    ) -> Result<(), StoreError> {
        let letters = self.letters.place(None);
        let (own, others): (Vec<DeadLetter>, Vec<DeadLetter>) =
            (letters.into_iter()).partition(|letter| letter.letter.source_component == owner);
        write_owned_letters(self.store, &others).await?;
        if own.is_empty() {
            return Ok(());
        }
        let parks: Vec<angzarr_ports::FeedPark<'_>> = (0..own.len())
            .map(|letter| angzarr_ports::FeedPark { letter, ..feed })
            .collect();
        let write = Write {
            dead_letters: &own,
            feed_parks: &parks,
            ..Write::by(owner)
        };
        self.store.write(write).await.map(drop)
    }

    /// [`StorePort::write_letters`] where no caller is left to answer its
    /// failure: each letter of a write the store refused, and of every
    /// write after it, which is not tried, is logged as not kept
    /// ([`log::letter_not_kept`]). The refusal is still answered.
    pub(crate) async fn keep_letters(
        &mut self,
        trigger: Option<(&Cover, u64)>,
    ) -> Result<(), StoreError> {
        let letters = self.letters.place(trigger);
        let component = |l: &DeadLetter| l.letter.source_component.clone();
        let mut runs = letters.chunk_by(|a, b| component(a) == component(b));
        while let Some(run) = runs.next() {
            if let Err(refused) = write_owned_letters(self.store, run).await {
                for letter in run.iter().chain(runs.flatten()) {
                    log::letter_not_kept(letter, &refused);
                }
                return Err(refused);
            }
        }
        Ok(())
    }

    /// [`StorePort::write_letters`], the letters of `park`'s handler
    /// parking its stream in the same write (decision 14.168).
    pub(crate) async fn park_letters(
        &mut self,
        trigger: Option<(&Cover, u64)>,
        park: Option<Parking<'_>>,
    ) -> Result<(), StoreError> {
        let letters = self.letters.place(trigger);
        write_parking_letters(self.store, &letters, park).await
    }

    /// Whether `handler`'s stream `stream` is parked: its park mark names
    /// a letter (decision 14.168; `angzarr_ports::parked`). Never, on a
    /// store that keeps no letters ([`EventStore::letter_reads`]).
    pub(crate) async fn parked(
        &mut self,
        handler: &str,
        stream: &Cover,
    ) -> Result<bool, StoreError> {
        let Some(letters) = self.store.letter_reads() else {
            return Ok(false);
        };
        let stream = StreamRef::try_from(stream)?;
        angzarr_ports::parked(letters, handler, stream).await
    }

    /// The streams of `sources` `handler` has parked
    /// (`angzarr_ports::held_by_marks`): none, on a store that keeps no
    /// letters.
    pub(crate) async fn held_streams(
        &mut self,
        handler: &str,
        sources: &[String],
    ) -> Result<Vec<Cover>, StoreError> {
        let Some(letters) = self.store.letter_reads() else {
            return Ok(Vec::new());
        };
        let sources = sources.iter().map(String::as_str);
        angzarr_ports::held_by_marks(letters, handler, sources).await
    }
    /// A process manager's step's one write (decision 14.118): `owner`'s
    /// events `pages` appended to its instance's stream at `expected`, with
    /// the state they leave it in as [`StorePort::write`] writes one, its
    /// position moved as `mark` says (conditional on the position its run
    /// holds; none for its refusal callback's answer, whose trigger it is
    /// already past) and its outputs put in the outbox, all of it or none,
    /// as [`step_write`] makes it ([`Stepped::Covered`] when another
    /// instance did the step); once it lands, the pages published (when
    /// the kernel publishes).
    pub(crate) async fn write_managed(
        &mut self,
        owner: &str,
        (stream, expected, pages, state): (&Cover, u64, &[EventPage], StepState<'_>),
        mark: Option<&Advance<'_>>,
        (outbox, claimed): (&[OutboxEntry], &[angzarr_ports::Uuid]),
    ) -> Result<Stepped, StoreError> {
        let marks = match mark {
            Some(mark) => vec![mark.mark()?],
            None => Vec::new(),
        };
        let events = match pages.is_empty() {
            true => None,
            false => Some(Append {
                stream: StreamRef::try_from(stream)?,
                expected,
                pages,
                snapshot: state.stored(),
            }),
        };
        let write = Write {
            events,
            marks: &marks,
            outbox,
            claimed,
            ..Write::by(owner)
        };
        let staged = std::mem::take(&mut self.staged);
        let stepped = step_write(self.store, write).await?;
        if matches!(stepped, Stepped::Landed) {
            self.keep_typed(stream, pages, &staged);
            self.keep_state(stream, state.snapshot);
            // Committed: the write stands whatever the publish answers.
            self.published(stream, pages).await;
        }
        Ok(stepped)
    }

    /// Clear `owner`'s outbox entry `id`, its step done, with the dead
    /// letters the step raised, placed at `trigger` where a letter names no
    /// place of its own (the entry's own letter, when it does not decode,
    /// at `id`): another component's each in its own write first,
    /// so a crash between leaves the entry pending, never a step cleared
    /// without its letter (a letter is keyed by its place: written again,
    /// it is the one letter). With no letter of `owner`'s own to keep, the
    /// clear is the store's outbox's alone ([`Outbox::clear`]); with one,
    /// a write keeping it, so the entry is never cleared without it. A
    /// `claim` (a refusal's record, decision 14.168) is a write
    /// conditional on the entry still pending ([`Write::claimed`]): one
    /// another relay cleared first writes nothing of `owner`'s, the
    /// refusal handled there.
    pub(crate) async fn clear_entry(
        &mut self,
        owner: &str,
        id: &angzarr_ports::Uuid,
        (trigger, park): (Option<(&Cover, u64)>, Option<&Cover>),
        claim: bool,
    ) -> Result<(), StoreError> {
        let letters = self.letters.place_entry(trigger, Some(*id));
        let (own, others): (Vec<DeadLetter>, Vec<DeadLetter>) =
            (letters.into_iter()).partition(|letter| letter.letter.source_component == owner);
        write_owned_letters(self.store, &others).await?;
        let ids = std::slice::from_ref(id);
        if let (true, false, Some(outbox)) = (own.is_empty(), claim, self.store.outbox()) {
            return outbox.clear(owner, ids).await.map(drop);
        }
        let (cleared, claimed): (&[_], &[_]) = match claim {
            true => (&[], ids),
            false => (ids, &[]),
        };
        let parking = park.map(|stream| Parking {
            handler: owner,
            stream,
            at: None,
        });
        let parks = parks_of(own.len(), owner, parking)?;
        let write = Write {
            cleared,
            claimed,
            dead_letters: &own,
            parks: &parks,
            ..Write::by(owner)
        };
        match self.store.write(write).await {
            Err(e) if !matches!(e.first(), StoreError::NotPending { .. }) => Err(e),
            _ => Ok(()),
        }
    }

    /// `owner`'s outbox entry `id` replaced by `outbox`, in one write: a
    /// refused command's entry by what its refusal callback answered,
    /// claimed (decision 14.168: the refusal handled once): refused
    /// [`StoreError::NotPending`] when another relay recorded it first.
    pub(crate) async fn replace_entry(
        &mut self,
        owner: &str,
        id: &angzarr_ports::Uuid,
        outbox: &[OutboxEntry],
    ) -> Result<(), StoreError> {
        let write = Write {
            outbox,
            claimed: std::slice::from_ref(id),
            ..Write::by(owner)
        };
        self.store.write(write).await.map(drop)
    }

    /// `owner`'s entries pending in the store's outbox: written, not yet
    /// cleared. None from a store that keeps no outbox.
    pub(crate) async fn owed(&mut self, owner: &str) -> Result<Vec<OutboxEntry>, StoreError> {
        let Some(outbox) = self.store.outbox() else {
            return Ok(Vec::new());
        };
        let pending = outbox.pending(usize::MAX).await?;
        Ok((pending.into_iter())
            .filter(|entry| entry.origin == owner)
            .collect())
    }
}

/// A call's events in memory, typed, by stream, sequence and type URL:
/// those it committed, as their handlers made them, and those it read back
/// and decoded once through `codec`, the application's, when it has one.
#[derive(Default)]
struct Typed<'s> {
    codec: Option<&'s dyn Codec>,
    held: HashMap<(StreamKey, (u64, u32), String), Message>,
}

/// A stream, as a key: its aggregate, edition and root.
type StreamKey = (String, Option<String>, Vec<u8>);

fn stream_key(stream: &Cover) -> StreamKey {
    let root = stream.root.as_ref().map(|root| root.value.to_vec());
    (
        stream.aggregate.clone(),
        stream.edition.clone(),
        root.unwrap_or_default(),
    )
}

impl Typed<'_> {
    /// `message`, the payload of `stream`'s event (or part) at `at`.
    fn keep(&mut self, stream: &Cover, at: &Sequence, message: Message) {
        let key = (
            stream_key(stream),
            (at.sequence, at.sub),
            message.type_url().to_string(),
        );
        self.held.insert(key, message);
    }

    /// The payload `any` of `stream`'s event (or part) at `at`, typed: as
    /// held, or decoded through the codec and held from then on.
    fn read(&mut self, stream: &Cover, at: &Sequence, any: &Any) -> Option<Message> {
        let key = (
            stream_key(stream),
            (at.sequence, at.sub),
            any.type_url.clone(),
        );
        if let Some(message) = self.held.get(&key) {
            return Some(message.clone());
        }
        let message = self.codec?.decode(any).ok()?;
        self.held.insert(key, message.clone());
        Some(message)
    }
}

#[cfg(test)]
#[path = "store.test.rs"]
mod tests;
