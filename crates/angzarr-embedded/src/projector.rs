//! Projectors: ONE port, run three ways.
//!
//! A projector is a [`ProjectorService`]: handed a book of
//! one stream's events, it answers a `Projection`. A hand-written one, a
//! generated one (through [`markup::Projected`](super::markup::Projected)) and a
//! remote one (a child's `ProjectorService`, the host's) are the same
//! port, and run any of these ways:
//!
//! - **registered** in the [`Registry`](super::Registry)
//!   ([`Registry::projector`](super::Registry::projector),
//!   [`Registry::described_projector`](super::Registry::described_projector)):
//!   the bus hands it its sources' events, an event at a time, from the
//!   position it records per stream in the store, as a policy does,
//!   driven after the call when the host serves no bus (decision 14.171);
//!   a stream no event arrives on is caught up only when an operator
//!   triggers it ([`Kernel::catch_up`](super::Kernel::catch_up), decision
//!   14.166);
//! - **catch-up**, a [`CatchUp`] the application runs, a step at a time
//!   ([`CatchUp::step`], [`CatchUp::step_if_changed`]) or as a loop
//!   ([`CatchUp::follow`]), on its own runtime: no thread of its own,
//!   following the store's change feed ([`Changes`]) so a commit costs it
//!   the streams the commit moved;
//! - **on the bus**, a [`Subscription`](super::Subscription) of a
//!   [`Bus`](super::Bus): handed one event at a time by each of a pool of
//!   instances (the bus's module).
//!
//! What a projector is handed, any way, is per stream; no order crosses
//! streams, and nothing numbers across them:
//!
//! - a book of one stream's events, in sequence order, after the last it
//!   was handed of that stream, `next_sequence` the stream's length (on
//!   the bus, one event, and out of order only when several of a stream
//!   are asked for at once);
//! - a TOMBSTONE ([`angzarr_ports::tombstone`]), the event a purge leaves
//!   of a stream, is an ordinary event in a book: it resets that stream.
//!   Whatever the projector held of it before is gone, and the events
//!   after it are the stream's again. Sequences never restart, so a
//!   projector's position on a purged stream stays valid and it is handed
//!   the tombstone, then what is written after it. A stream whose last
//!   event is a tombstone is destroyed.

use std::collections::BTreeMap;
use std::sync::Arc;

use angzarr_bus::Positions;
use angzarr_ports::{ChangeCursor, Changed, Changes, StreamChange, CHANGES_PAGE};

use angzarr_proto::v1::{event_page, Cover, EventBook, EventPage};
use angzarr_router::cpb::{ProjectRequest, ProjectorService};
use angzarr_router::Deadline;

use super::catalog::Catalog;
use super::error::KernelError;
use super::misconfigured::Misconfigured;
use super::store::{ReadStore, ReadUnit, Slice, Store, StoreError, StreamRef};
use angzarr_ports::Time;

/// A projector caught up from a store: every stream of its sources, an
/// edition's forked stream as a stream of its own, handed what it has not
/// yet been handed, one book per stream, from where the projector is on
/// that stream. An edition's stream reads main's events below its fork,
/// then its own; its fork page (a meta-event) is the system layer's and is
/// never handed, though its sequence counts.
///
/// The catch-up is the projector's driver, and keeps its record of what it
/// processed: every stream it has handed a book, and where it is on each,
/// one of two ways:
/// - **held** ([`CatchUp::new`]): in memory, a [`HeldRecord`], for a
///   projection held in memory, rebuilt by its first step from each
///   stream's start.
/// - **tracked** ([`CatchUp::tracked`]): in a [`Positions`] tracker the
///   caller supplies, under the projector's name, so a durable projection
///   resumes where the tracker's marks say in a new process. The tracker
///   decides where the marks live: the store's own
///   ([`DurablePositions`](angzarr_bus::DurablePositions)), or a
///   projector's database, which commits its rows and its marks in one
///   transaction. The catch-up reads the tracker's marks once, at its
///   first step, and again after a step ended at a store error; between
///   them it holds them, so a second writer of the same positions is not
///   seen.
///
/// A purged stream needs no special case: sequences never restart, so
/// the record stays true and the projector is handed the stream's
/// tombstone ([`angzarr_ports::tombstone`]), then what follows it, as
/// ordinary events. (A position past a stream's head, an edition stream
/// removed, is handed again from the start.)
///
/// A step reads in one read-only unit ([`ReadStore`]), its listing
/// included: what it hands is one moment of the store, and a write or a
/// purge landing meanwhile is the next step's.
///
/// **Following the change feed** ([`CatchUp::step_if_changed`],
/// [`CatchUp::follow`]): the catch-up keeps the store's change-feed cursor
/// ([`Changes`]) and the streams of its sources owed a step. A step asks the
/// feed what moved since the cursor ([`Changes::changed_through`]) and
/// steps those streams alone; with nothing owed it reads nothing more. Its
/// first step, and one after an overflow (a cursor the feed no longer
/// understands), lists the sources and steps every stream, as
/// [`CatchUp::step`] does, the cursor taken before. The cursor moves when
/// the feed is read, before the streams it names are; what it named stays
/// owed until handed (a failed book, a store error) and is stepped again
/// by the next step, so nothing the feed told is lost. A commit landing
/// after the feed is read is told by the next answer, and its stream
/// stepped then (again, harmlessly, if this step's unit saw it). A store
/// with no change feed has [`CatchUp::step`] alone: every stream, every
/// step, the caller's explicit choice.
///
/// Each page is upcast as a policy's trigger is, through its
/// aggregate's upcast port. A book the projector fails (or that does not
/// upcast) keeps the stream where it was, so the next step hands it again;
/// the other streams go on. Delivery is at least once: a tracked position
/// is recorded after its book is handed, and a failed record keeps the
/// stream owed.
pub struct CatchUp<P> {
    /// Its component name: what its positions are kept under.
    name: String,
    projector: P,
    sources: Vec<String>,
    record: Record,
    /// Where the store's change feed was last read to; `None` before the
    /// first step that follows it.
    cursor: Option<ChangeCursor>,
    /// A step must list the sources and step every stream: before the
    /// first, after an overflow, and after one that ended at a store error.
    scan: bool,
    /// The streams of the sources the feed told moved, and not yet handed
    /// what they are owed (one failed, or a step ended first), by [`key`].
    owed: BTreeMap<(String, Vec<u8>, Option<String>), Cover>,
}

/// Where a [`CatchUp`] keeps its record.
enum Record {
    Held(HeldRecord),
    Tracked(Tracked),
}

/// A tracked catch-up's record: the tracker, and the marks it listed.
struct Tracked {
    positions: Arc<dyn Positions>,
    /// The next sequence each stream is owed, by [`key`]; `None` until read
    /// (the first step, and after a step ended at a store error).
    marks: Option<Marks>,
}

/// A tracked catch-up's held marks: the next sequence each stream is owed.
type Marks = BTreeMap<(String, Vec<u8>, Option<String>), u64>;

/// A held catch-up's record, in memory: what a tracked one keeps in its
/// tracker as marks, of one projector, every stream it has handed a book
/// by [`key`], with how far it is.
#[derive(Default)]
pub struct HeldRecord {
    seen: BTreeMap<(String, Vec<u8>, Option<String>), Seen>,
}

/// One stream a catch-up has handed a book.
struct Seen {
    /// The next sequence it is owed.
    next: u64,
}

/// A stream as a catch-up tells streams apart: its aggregate, root and
/// edition (main's `None`).
pub(super) fn key(cover: &Cover) -> (String, Vec<u8>, Option<String>) {
    let root = cover.root.as_ref().map(|r| r.value.to_vec());
    (
        cover.aggregate.clone(),
        root.unwrap_or_default(),
        cover.edition.clone(),
    )
}

/// The request handing a projector `pages` read from `cover`'s stream,
/// `next_sequence` long, each upcast through its aggregate's upcast port: the
/// event arm, and an edition's `EditionEnded` in its meta-event arm (how an
/// event handler learns the edition is over, decision 14.129). A fork page
/// is the system layer's and is never handed, though its sequence counts.
/// Refused with the upcast's error.
pub(super) async fn project_request(
    catalog: &Catalog,
    cover: &Cover,
    pages: Vec<EventPage>,
    next_sequence: u64,
) -> Result<ProjectRequest, KernelError> {
    let pages = (catalog.upcast_pages(&cover.aggregate, pages).await).map_err(|error| {
        KernelError::Upcast {
            stream: Box::new(cover.clone()),
            error,
        }
    })?;
    let pages = pages
        .into_iter()
        .filter(|page| {
            matches!(page.body, Some(event_page::Body::Event(_))) || angzarr_ports::is_ended(page)
        })
        .collect();
    let book = EventBook {
        cover: Some(cover.clone()),
        pages,
        next_sequence: Some(angzarr_proto::v1::Sequence::at(next_sequence)),
        snapshot: None,
    };
    Ok(ProjectRequest {
        events: Some(book),
        resequenced: false,
    })
}

/// What one catch-up step did.
#[derive(Debug, Default)]
pub struct Caught {
    handed: Vec<Cover>,
    failures: Vec<(Cover, KernelError)>,
}

impl Caught {
    /// The streams handed a book this step, in the order handed.
    pub fn handed(&self) -> &[Cover] {
        &self.handed
    }

    /// The streams whose book failed (the projector's error, or an upcast
    /// that failed), each with why: held where they were, for the next
    /// step.
    pub fn failures(&self) -> &[(Cover, KernelError)] {
        &self.failures
    }
}

impl<P: ProjectorService> CatchUp<P> {
    /// `projector`, named `name`, over the streams of `sources`, its
    /// positions held in memory. Refused for no source, as registering one is
    /// ([`Misconfigured::NoInputAggregate`]).
    pub fn new(
        name: impl Into<String>,
        sources: &[&str],
        projector: P,
    ) -> Result<CatchUp<P>, Misconfigured> {
        Self::kept(
            name.into(),
            sources,
            projector,
            Record::Held(HeldRecord::default()),
        )
    }

    /// `projector`, named `name`, over the streams of `sources`, its
    /// positions in `tracker`, under its name. Refused for no source.
    pub fn tracked(
        name: impl Into<String>,
        sources: &[&str],
        projector: P,
        tracker: Arc<dyn Positions>,
    ) -> Result<CatchUp<P>, Misconfigured> {
        let record = Record::Tracked(Tracked {
            positions: tracker,
            marks: None,
        });
        Self::kept(name.into(), sources, projector, record)
    }

    fn kept(
        name: String,
        sources: &[&str],
        projector: P,
        record: Record,
    ) -> Result<CatchUp<P>, Misconfigured> {
        if sources.is_empty() {
            return Err(Misconfigured::NoInputAggregate {
                component: name,
                kind: angzarr_proto::v1::ComponentKind::Projector
                    .as_str_name()
                    .to_string(),
            });
        }
        Ok(CatchUp {
            name,
            projector,
            sources: sources.iter().map(|source| source.to_string()).collect(),
            record,
            cursor: None,
            scan: true,
            owed: BTreeMap::new(),
        })
    }

    /// The projector.
    pub fn projector(&self) -> &P {
        &self.projector
    }

    /// Its record of what it handed, held in memory; `None` when it keeps
    /// its record in a tracker.
    pub fn record(&self) -> Option<&HeldRecord> {
        match &self.record {
            Record::Held(held) => Some(held),
            Record::Tracked(_) => None,
        }
    }

    /// One step: every stream of the sources the store holds handed what
    /// it is owed, as one read unit saw the store. A purged stream is
    /// still one of them: its tombstone is handed like any event. A store
    /// error ends the step; what was handed before it stays handed.
    pub async fn step<S: ReadStore + Store>(
        &mut self,
        store: &S,
        catalog: &Catalog,
    ) -> Result<Caught, KernelError> {
        self.marked().await.map_err(KernelError::Store)?;
        let stepped = self.scanned(store, catalog).await;
        self.forget_marks_on_store_error(&stepped);
        stepped
    }

    /// [`CatchUp::step`] once the marks are read.
    async fn scanned<S: ReadStore + Store>(
        &mut self,
        store: &S,
        catalog: &Catalog,
    ) -> Result<Caught, KernelError> {
        let mut caught = Caught::default();
        let mut reads = store.begin_read().await.map_err(KernelError::Store)?;
        for cover in self.listed(&mut reads).await? {
            self.catch_stream(&mut reads, catalog, cover, &mut caught)
                .await?;
        }
        drop(reads);
        Ok(caught)
    }

    /// A tracked record's marks, read from the tracker if not held.
    async fn marked(&mut self) -> Result<(), StoreError> {
        let Record::Tracked(tracked) = &mut self.record else {
            return Ok(());
        };
        if tracked.marks.is_none() {
            let listed = tracked.positions.marks(&self.name).await?;
            let marks = listed.iter().map(|(cover, mark)| (key(cover), *mark));
            tracked.marks = Some(marks.collect());
        }
        Ok(())
    }

    /// A step ended at a store error: what the tracker holds may differ
    /// from the held marks (a record that failed midway), so the next step
    /// reads them again.
    fn forget_marks_on_store_error<T>(&mut self, stepped: &Result<T, KernelError>) {
        if let (Record::Tracked(tracked), Err(KernelError::Store(_))) = (&mut self.record, stepped)
        {
            tracked.marks = None;
        }
    }

    /// One step following the store's change feed: the streams of the
    /// sources the feed told moved since the last, and those still owed,
    /// each handed what it is owed, as one read unit saw the store; every
    /// stream, as [`CatchUp::step`], at the first step and after an
    /// overflow. `None` when no stream of the sources is owed a step: then
    /// nothing but the feed is read. A store error ends the step; what was
    /// handed before it stays handed, and the rest is the next step's.
    pub async fn step_if_changed<S: ReadStore + Store + Changes>(
        &mut self,
        store: &S,
        catalog: &Catalog,
    ) -> Result<Option<Caught>, KernelError> {
        self.told(store).await.map_err(KernelError::Store)?;
        if !self.scan && self.owed.is_empty() {
            return Ok(None);
        }
        self.marked().await.map_err(KernelError::Store)?;
        let stepped = self.followed(store, catalog).await;
        self.forget_marks_on_store_error(&stepped);
        stepped.map(Some)
    }

    /// [`CatchUp::step_if_changed`] once the feed is read and the marks are.
    async fn followed<S: ReadStore + Store + Changes>(
        &mut self,
        store: &S,
        catalog: &Catalog,
    ) -> Result<Caught, KernelError> {
        let mut caught = Caught::default();
        let mut reads = store.begin_read().await.map_err(KernelError::Store)?;
        let covers = match self.scan {
            true => self.listed(&mut reads).await?,
            false => self.owed.values().cloned().collect(),
        };
        for cover in covers {
            let settled = match self
                .catch_stream(&mut reads, catalog, cover.clone(), &mut caught)
                .await
            {
                // An edition gone since the feed told of its stream: no
                // stream the sources list, so it owes nothing.
                Err(KernelError::Store(e))
                    if matches!(e.first(), StoreError::UnknownEdition { .. }) =>
                {
                    true
                }
                settled => settled?,
            };
            match settled {
                true => self.owed.remove(&key(&cover)),
                false => self.owed.insert(key(&cover), cover),
            };
        }
        drop(reads);
        self.scan = false;
        Ok(caught)
    }

    /// Read what the store's change feed tells since the cursor: the
    /// streams of the sources it names owed a step, or, on an overflow,
    /// every stream. The first read takes the cursor alone: the first step
    /// steps every stream.
    async fn told<S: Changes>(&mut self, store: &S) -> Result<(), StoreError> {
        let Some(since) = &self.cursor else {
            self.cursor = Some(store.changes_cursor().await?);
            return Ok(());
        };
        let next = match store.changed_through(since, CHANGES_PAGE).await? {
            Changed::Overflow { next } => {
                self.scan = true;
                next
            }
            Changed::Streams { changes, next } => {
                changes.into_iter().for_each(|change| self.moved(change));
                next
            }
        };
        self.cursor = Some(next);
        Ok(())
    }

    /// A stream the feed told moved: owed a step if it is of a source.
    fn moved(&mut self, change: StreamChange) {
        if self.sources.contains(&change.stream.aggregate) {
            self.owed.insert(key(&change.stream), change.stream);
        }
    }

    /// Every stream of the sources, as `reads` lists them.
    async fn listed<U: ReadUnit>(&self, reads: &mut U) -> Result<Vec<Cover>, KernelError> {
        let mut listed = Vec::new();
        for source in &self.sources {
            listed.extend(reads.covers(source).await.map_err(KernelError::Store)?);
        }
        Ok(listed)
    }

    /// Follow the store: [`CatchUp::step_if_changed`], then wait `every`
    /// on `wait` (the caller's time), again and again while `more`, asked
    /// after each poll with what that step did (`None`: nothing changed),
    /// says so. Returns when it does not, or at a store error.
    pub async fn follow<S: ReadStore + Store + Changes>(
        &mut self,
        store: &S,
        catalog: &Catalog,
        wait: &dyn Time,
        every: std::time::Duration,
        mut more: impl FnMut(Option<&Caught>) -> bool,
    ) -> Result<(), KernelError> {
        loop {
            let caught = self.step_if_changed(store, catalog).await?;
            if !more(caught.as_ref()) {
                return Ok(());
            }
            wait.sleep(every).await;
        }
    }

    /// Hand `cover`'s stream what it is owed, read through `reads`: its
    /// pages from where the projector is on it, upcast, as one book.
    /// Whether it is owed nothing more: `false` for a book that failed.
    async fn catch_stream<U: ReadUnit>(
        &mut self,
        reads: &mut U,
        catalog: &Catalog,
        cover: Cover,
        caught: &mut Caught,
    ) -> Result<bool, KernelError> {
        let stream = StreamRef::try_from(&cover).map_err(KernelError::Store)?;
        let slice = self.read_owed(reads, stream, &cover).await?;
        if slice.pages.is_empty() {
            return Ok(true);
        }
        let request = match project_request(catalog, &cover, slice.pages, slice.next_sequence).await
        {
            Ok(request) => request,
            Err(error) => {
                caught.failures.push((cover, error));
                return Ok(false);
            }
        };
        if let Err(error) = self.projector.project(&request, Deadline::NONE).await {
            caught.failures.push((cover, KernelError::Router(error)));
            return Ok(false);
        }
        self.handed(&cover, slice.next_sequence)
            .await
            .map_err(KernelError::Store)?;
        caught.handed.push(cover);
        Ok(true)
    }

    /// The pages `cover`'s stream is owed, read from where the projector is
    /// on it, with the stream's head: one read, whose head is the check that
    /// the position is still on the stream. A position past the stream's
    /// head (an edition stream removed, which reads as main's again) is
    /// owed from its start, read again from 0. A purged stream's sequences
    /// never restart: it is owed from its position on, its tombstone first.
    async fn read_owed<U: ReadUnit>(
        &self,
        reads: &mut U,
        stream: StreamRef<'_>,
        cover: &Cover,
    ) -> Result<Slice, KernelError> {
        let at = self.position(cover);
        let slice = reads
            .read(stream, at, None)
            .await
            .map_err(KernelError::Store)?;
        if slice.next_sequence >= at {
            return Ok(slice);
        }
        reads
            .read(stream, 0, None)
            .await
            .map_err(KernelError::Store)
    }

    /// Where the projector is on `cover`'s stream: the next sequence it is
    /// owed. Held, where it was handed to; tracked, the tracker's mark.
    fn position(&self, cover: &Cover) -> u64 {
        match &self.record {
            Record::Tracked(tracked) => tracked
                .marks
                .as_ref()
                .and_then(|marks| marks.get(&key(cover)))
                .copied()
                .unwrap_or(0),
            Record::Held(held) => held.seen.get(&key(cover)).map_or(0, |seen| seen.next),
        }
    }

    /// Keep that `cover`'s stream was handed up to `next`: in its record,
    /// held or tracked. A tracker that fails to record leaves the held
    /// marks as they were, so the stream stays owed.
    async fn handed(&mut self, cover: &Cover, next: u64) -> Result<(), StoreError> {
        match &mut self.record {
            Record::Tracked(tracked) => {
                let name = &self.name;
                let from = (tracked.marks.as_ref())
                    .and_then(|marks| marks.get(&key(cover)).copied())
                    .unwrap_or(0);
                tracked.positions.record(name, cover, (from, next)).await?;
                if let Some(marks) = &mut tracked.marks {
                    marks.insert(key(cover), next);
                }
                Ok(())
            }
            Record::Held(held) => {
                let cover = cover.clone();
                held.seen.insert(key(&cover), Seen { next });
                Ok(())
            }
        }
    }
}

#[cfg(test)]
#[path = "projector.test.rs"]
mod tests;
