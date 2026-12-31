//! A stream: an append-only log of stamped events and the state folded from
//! it.

use crate::{Timestamp, WireTime};
use angzarr_ports::tombstone;
use angzarr_ports::{EventRead, StoredInstant, StreamRef};
use angzarr_proto::v1::event_meta::Causation;
use angzarr_proto::v1::{Cover, EventBook, EventMeta, EventPage, FactOrigin, Snapshot, Uuid};
use coded_diagnostic::Report;

use super::aggregate::{restored, Aggregate, State};
use super::check::{known_edition, Malformed};
use super::error::{unreadable, KernelError, ReplayError};
use super::outputs::AggregateRoot;
use super::payload::{pack, Payload};
use super::registry::Registry;
use angzarr_router::PageContext;

/// One recorded event, checked and decoded: an [`EventPage`] whose
/// `EventMeta` had every field a recorded event always has (so its
/// accessors are not optional) and whose payload, upcast, decoded as `E`.
/// Built only by the kernel: by stamping a decision, or by
/// [`Envelope::decode`] of a page its aggregate's upcaster has answered.
#[derive(Clone, PartialEq, Debug)]
pub struct Envelope<E> {
    /// Its identity in its stream.
    pub(crate) at: angzarr_proto::v1::Sequence,
    pub(crate) causation: Causation,
    /// The causation's command id, either arm: always well formed.
    pub(crate) command_id: Uuid,
    pub(crate) correlation_id: Uuid,
    pub(crate) recorded_at: Timestamp,
    pub(crate) program_version: String,
    pub(crate) event: E,
}

impl<E> Envelope<E> {
    /// The plain sequence of the stored event it is.
    pub fn sequence(&self) -> u64 {
        self.at.sequence
    }

    /// Its direct cause (angzarr's `EventMeta.causation`): the producing
    /// input, by its arm (decision 14.102): a command's id, or a fact's id
    /// and origin. Never absent on a recorded event.
    ///
    /// For an event of a policy's output this is the output, never the
    /// policy's trigger: events record their direct cause only (angzarr
    /// decision 13.3). The trigger is the reaction's own causation
    /// ([`Identified::causation`](super::Identified::causation)), which goes
    /// to tracing, not to the event.
    pub fn causation(&self) -> &Causation {
        &self.causation
    }

    /// The producing input's id, what deduplication finds
    /// ([`Causation::input_id`]).
    pub fn command_id(&self) -> &Uuid {
        &self.command_id
    }

    /// Never absent on a recorded event.
    pub fn correlation_id(&self) -> &Uuid {
        &self.correlation_id
    }

    /// The source, for a fact's event: its causation's origin.
    pub fn fact(&self) -> Option<&FactOrigin> {
        match &self.causation {
            Causation::Fact(cause) => match &cause.provenance {
                Some(angzarr_proto::v1::fact_cause::Provenance::External(origin)) => Some(origin),
                _ => None,
            },
            Causation::Command(_) | Causation::Request(_) => None,
        }
    }

    pub fn recorded_at(&self) -> Timestamp {
        self.recorded_at
    }

    /// The full version of the build that decided the event
    /// (`EventMeta.program_version`): it explains the decision, and is never
    /// read to fold it.
    pub fn program_version(&self) -> &str {
        &self.program_version
    }

    pub fn event(&self) -> &E {
        &self.event
    }

    /// The metadata, as angzarr's `EventMeta`.
    pub fn meta(&self) -> EventMeta {
        EventMeta {
            causation: Some(self.causation.clone()),
            correlation_id: Some(self.correlation_id.clone()),
            recorded_at: Some(WireTime::of(self.recorded_at)),
            program_version: self.program_version.clone(),
        }
    }

    /// As an `EventPage { sequence, meta, body }`, the body its event arm:
    /// what the store appends and an angzarr reader is served.
    pub fn page(&self) -> EventPage
    where
        E: Payload + Clone,
    {
        EventPage {
            meta: Some(self.meta()),
            body: Some(angzarr_proto::v1::event_page::Body::Event(
                self.event.clone().into_any(),
            )),
            sequence: Some(self.at),
            serialization: None,
        }
    }

    /// A page of `stream` as its aggregate's upcaster answered it, read back: its meta checked complete
    /// ([`ReplayError::IncompleteMeta`](super::ReplayError::IncompleteMeta)
    /// otherwise) and its payload decoded as `E`, as it is: nothing is
    /// upcast here (decision 14.39: the one upcaster is the aggregate's
    /// port, [`Catalog::upcast_pages`](super::Catalog::upcast_pages)). A
    /// type `E` does not decode is [`KernelError::Unreadable`] naming its
    /// type URL: replay is strict.
    pub fn decode(stream: &Cover, page: &EventPage) -> Result<Envelope<E>, KernelError>
    where
        E: Payload,
    {
        let sequence = page.plain_sequence();
        let meta = Envelope::stamped(sequence, page.meta.clone().unwrap_or_default(), ())
            .map_err(KernelError::Replay)?;
        let payload = angzarr_router::stream_event(page)
            .cloned()
            .unwrap_or_default();
        let event = E::from_any(&payload)
            .map_err(|error| unreadable(stream, sequence, Report::of(&error)))?;
        Ok(meta.with(event))
    }

    /// Event `sequence` of `event` with `meta`, its required fields checked
    /// present and well-formed: how the kernel stamps a decision's events
    /// ([`CommandContext::event_meta`](angzarr_router::aggregate::CommandContext::event_meta)) and reads a stored
    /// page's.
    pub(crate) fn stamped(
        sequence: u64,
        meta: EventMeta,
        event: E,
    ) -> Result<Envelope<E>, ReplayError> {
        let incomplete = |field| ReplayError::IncompleteMeta { sequence, field };
        let causation = meta.causation.ok_or_else(|| incomplete("causation"))?;
        let command_id = (causation.input_id())
            .filter(|id| id.is_well_formed())
            .cloned()
            .ok_or_else(|| incomplete("causation"))?;
        let correlation_id = meta
            .correlation_id
            .filter(Uuid::is_well_formed)
            .ok_or_else(|| incomplete("correlation_id"))?;
        let recorded_at = meta.recorded_at.ok_or_else(|| incomplete("recorded_at"))?;
        let recorded_at = recorded_at.nearest();
        Ok(Envelope {
            at: angzarr_proto::v1::Sequence::at(sequence),
            causation,
            command_id,
            correlation_id,
            recorded_at,
            program_version: meta.program_version,
            event,
        })
    }

    /// The same metadata, holding `event`.
    fn with<F>(self, event: F) -> Envelope<F> {
        Envelope {
            at: self.at,
            causation: self.causation,
            command_id: self.command_id,
            correlation_id: self.correlation_id,
            recorded_at: self.recorded_at,
            program_version: self.program_version,
            event,
        }
    }
}

/// The events of `pages`, of `stream`, in their order, each decoded as it is
/// ([`Envelope::decode`]): what angzarr itself put there is no event.
///
/// # Errors
///
/// [`KernelError`], for one that cannot be read: it is never left out.
pub fn decode_events<E: Payload>(
    stream: &Cover,
    pages: &[EventPage],
) -> Result<Vec<Envelope<E>>, KernelError> {
    (pages.iter())
        .filter(|page| angzarr_router::stream_event(page).is_some() && !tombstone::is(page))
        .map(|page| Envelope::decode(stream, page))
        .collect()
}

/// Every event of the stream that `root` names, read from `store`, each of its
/// aggregate's own type, with where and when it was recorded. A stream that nobody wrote
/// to, or that is deleted, has none.
///
/// It is for a client in another program, whose `store` (angzarr-store-remote's
/// `RemoteStore`) is answered each event in the form that it has now. A database's own
/// store has them as they were written, and nothing here upcasts them: the application
/// itself reads by its `App::read_stream`.
///
/// A connection that stays open and falls silent ends by the time limit that the host sets
/// on its channel (tonic's `Endpoint::http2_keep_alive_interval`); without one, this waits.
///
/// # Errors
///
/// The store does not answer, or an event cannot be read: it is never left out.
pub async fn read_stream<A: AggregateRoot>(
    store: &impl EventRead,
    root: &A,
) -> Result<Vec<Envelope<A::Event>>, KernelError> {
    let stream = root.stream();
    let read = store.read(StreamRef::try_from(&stream)?, 0, None).await?;
    decode_events(&stream, &read.pages)
}

/// `events` folded by `apply`, in their order, from a fresh state: what an
/// aggregate's generated `fold` is. The page that `apply` is handed names no
/// stream, for the events do not say of which they are.
pub fn fold<T: Default, E>(
    events: &[Envelope<E>],
    apply: impl Fn(&mut T, &E, &PageContext<'_>),
) -> T {
    let mut state = T::default();
    for event in events {
        let meta = event.meta();
        let page = PageContext {
            cover: None,
            sequence: event.at,
            meta: Some(&meta),
        };
        apply(&mut state, &event.event, &page);
    }
    state
}

/// What a history's pages are: as the store holds them, or as the
/// aggregate's upcast port answered them (decision 14.39: a sidecar the
/// kernel awaits, or the in-process upcaster under the same contract).
/// Only an upcast history is
/// folded; one upcast already is never upcast again.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Read {
    #[default]
    Stored,
    Upcast,
}

/// An aggregate's event log and the state folded from it, under one cover
/// whose aggregate is `D::NAME`: a stored log replayed ([`Stream::replay`],
/// [`Stream::resume`]).
///
/// A stream resumed from a snapshot ([`Stream::resume`]) holds only the
/// events after it: [`Stream::events`] starts at [`Stream::first`], and
/// [`Stream::len`] counts from 0 all the same.
pub struct Stream<D: Aggregate> {
    cover: Cover,
    /// The sequence of the first held event: 0, or the snapshot's + 1.
    first: u64,
    /// The state before the first held event: the default, or the
    /// snapshot's: what the in-memory fixture's snapshot holds.
    #[cfg(any(test, feature = "test-support"))]
    base: D::State,
    events: Vec<Envelope<D::Event>>,
    /// The next event's sequence (the head): one past the last stored
    /// event folded, a framework meta-event
    /// included, which holds a sequence and is no event.
    next: u64,
    state: D::State,
    /// The last event's `recorded_at`: the floor for the next.
    last_recorded_at: Option<Timestamp>,
}

impl<D: Aggregate> Stream<D> {
    /// An empty `D` stream: `root` in `edition` (`None`: main). Refuses a
    /// root that is not 16 bytes and a named edition, as [`check`](super::check)
    /// would.
    pub fn new(root: Uuid, edition: Option<String>) -> Result<Stream<D>, Malformed> {
        if !root.is_well_formed() {
            return Err(Malformed::BadRoot {
                len: root.value.len(),
            });
        }
        let cover = Cover {
            aggregate: D::NAME.to_string(),
            root: Some(root),
            edition,
        };
        known_edition(&cover)?;
        Ok(Stream::empty(cover))
    }

    fn empty(cover: Cover) -> Stream<D> {
        Stream::from_state(cover, D::State::default())
    }

    /// An empty stream whose state before any event is `state`.
    fn from_state(cover: Cover, state: D::State) -> Stream<D> {
        Stream {
            cover,
            first: 0,
            #[cfg(any(test, feature = "test-support"))]
            base: state.clone(),
            events: Vec::new(),
            next: 0,
            state,
            last_recorded_at: None,
        }
    }

    /// Refused unless `D` is registered: without it nothing of `D` is read.
    fn registered(registry: &Registry) -> Result<(), KernelError> {
        match registry.catalog().is_here(D::NAME) {
            true => Ok(()),
            false => Err(KernelError::UnregisteredAggregate {
                aggregate: D::NAME.to_string(),
            }),
        }
    }

    fn check_aggregate(cover: &Cover) -> Result<(), KernelError> {
        if cover.aggregate == D::NAME {
            Ok(())
        } else {
            Err(KernelError::Replay(ReplayError::WrongAggregate {
                found: cover.aggregate.clone(),
                expected: D::NAME,
            }))
        }
    }

    /// Fold `pages`, as the aggregate's upcast port answered them, onto
    /// the end of the stream, each checked as [`Stream::replay`] says. A
    /// framework meta-event holds its sequence
    /// and is never folded: business code never sees one (decision 14.106).
    fn fold(&mut self, pages: &[EventPage], registry: &Registry) -> Result<(), KernelError> {
        Self::registered(registry)?;
        for (index, page) in pages.iter().enumerate() {
            // A tombstone (a delete's) closes the stream: what was folded
            // before it is gone and the state is the factory's again,
            // before the next event; business code never sees it. It may
            // stand above the sequence folded so far (the events it
            // closed over are deleted): the stream runs on from it.
            if tombstone::is(page) && page.plain_sequence() >= self.len() {
                self.state = registry.fresh::<D>();
                #[cfg(any(test, feature = "test-support"))]
                {
                    self.base = self.state.clone();
                }
                self.events.clear();
                self.first = page.plain_sequence() + 1;
                self.next = self.first;
                self.last_recorded_at = None;
                continue;
            }
            if page.plain_sequence() != self.len() {
                return Err(KernelError::Replay(ReplayError::OutOfSequence {
                    index,
                    found: page.plain_sequence(),
                }));
            }
            self.next = page.plain_sequence() + 1;
            if angzarr_router::stream_event(page).is_none() {
                continue;
            }
            self.fold_one(Envelope::decode(&self.cover, page)?)?;
        }
        Ok(())
    }

    /// Fold one decoded event in, its `recorded_at` checked no
    /// earlier than the event's before it.
    fn fold_one(&mut self, envelope: Envelope<D::Event>) -> Result<(), KernelError> {
        if let Some(last) = self.last_recorded_at {
            if envelope.recorded_at < last {
                return Err(KernelError::Replay(ReplayError::RecordedBackwards {
                    sequence: envelope.sequence(),
                }));
            }
        }
        self.push(envelope);
        Ok(())
    }

    /// Fold one event in and hold it.
    fn push(&mut self, envelope: Envelope<D::Event>) {
        let meta = envelope.meta();
        let page = PageContext {
            cover: Some(&self.cover),
            sequence: envelope.at,
            meta: Some(&meta),
        };
        D::apply(&mut self.state, &envelope.event, &page);
        self.last_recorded_at = Some(envelope.recorded_at);
        self.events.push(envelope);
    }

    /// Rebuild a stream from its whole stored log, from a fresh state (the
    /// registry's factory for `D`, if it holds one, else the default): the
    /// pages upcast through `D`'s one upcaster, as every reader's are
    /// (decision 14.39; [`Catalog::upcast_pages`](super::Catalog::upcast_pages):
    /// a sidecar's answer awaited, a failure [`KernelError::Upcast`]), then
    /// each decoded ([`Envelope::decode`]) and folded by `D::apply`. Refuses
    /// a cover of another aggregate, a sequence out of order, a triggering
    /// event in this stream that is not earlier, and a `recorded_at` earlier
    /// than the event before.
    pub async fn replay(
        cover: Cover,
        pages: &[EventPage],
        registry: &Registry,
    ) -> Result<Stream<D>, KernelError> {
        Self::check_aggregate(&cover)?;
        let pages = Self::upcast(&cover, pages, registry).await?;
        Self::replay_upcast(cover, &pages, registry)
    }

    /// `pages` of `cover`'s stream upcast through `D`'s one upcaster: lent
    /// back as they are when no rule takes any of them.
    async fn upcast<'p>(
        cover: &Cover,
        pages: &'p [EventPage],
        registry: &Registry,
    ) -> Result<std::borrow::Cow<'p, [EventPage]>, KernelError> {
        Self::registered(registry)?;
        (registry.catalog())
            .upcast_lent(D::NAME, std::borrow::Cow::Borrowed(pages))
            .await
            .map_err(|error| KernelError::Upcast {
                stream: Box::new(cover.clone()),
                error,
            })
    }

    /// [`Stream::replay`] of `pages` its aggregate's upcast port answered.
    pub(crate) fn replay_upcast(
        cover: Cover,
        pages: &[EventPage],
        registry: &Registry,
    ) -> Result<Stream<D>, KernelError> {
        Self::check_aggregate(&cover)?;
        let mut stream = Stream::from_state(cover, registry.fresh::<D>());
        stream.fold(pages, registry)?;
        Ok(stream)
    }

    /// The events of `book`, a `D` stream's as the kernel hands it on (a
    /// projector's, or what a chain recorded): its pages current already,
    /// upcast by the kernel before it was handed, so each is decoded as it
    /// is ([`Envelope::decode`]), in order. Nothing is folded and nothing
    /// upcast: a reader of stored pages upcasts them first
    /// ([`Catalog::upcast_pages`](super::Catalog::upcast_pages)). Refuses a
    /// book of another aggregate.
    pub fn decode_book(
        book: &EventBook,
        registry: &Registry,
    ) -> Result<Vec<Envelope<D::Event>>, KernelError> {
        let cover = book.cover.clone().unwrap_or_default();
        Self::check_aggregate(&cover)?;
        Self::registered(registry)?;
        decode_events(&cover, &book.pages)
    }

    /// Rebuild a stream from a snapshot and the pages after it, upcast and
    /// checked as [`Stream::replay`] upcasts and checks them. The caller has
    /// checked the snapshot is usable
    /// ([`Catalog::snapshot_usable`](super::Catalog::snapshot_usable));
    /// `last_recorded_at` is the snapshot's last event's, the floor for the
    /// next. The state is a fresh one (as [`Stream::replay`]'s)
    /// [restored](State::restore) from the snapshot, so what the snapshot
    /// does not hold is the factory's.
    pub async fn resume(
        cover: Cover,
        snapshot: &Snapshot,
        last_recorded_at: Option<Timestamp>,
        pages: &[EventPage],
        registry: &Registry,
    ) -> Result<Stream<D>, KernelError> {
        Self::check_aggregate(&cover)?;
        let pages = Self::upcast(&cover, pages, registry).await?;
        Self::resume_upcast(cover, snapshot, last_recorded_at, &pages, registry)
    }

    /// [`Stream::resume`] with `pages` its aggregate's upcast port answered.
    pub(crate) fn resume_upcast(
        cover: Cover,
        snapshot: &Snapshot,
        last_recorded_at: Option<Timestamp>,
        pages: &[EventPage],
        registry: &Registry,
    ) -> Result<Stream<D>, KernelError> {
        Self::check_aggregate(&cover)?;
        let any = snapshot.state.clone().unwrap_or_default();
        let state = restored(registry.fresh::<D>(), &any)
            .map_err(|e| unreadable(&cover, snapshot.plain_sequence(), Report::of(&e)))?;
        let mut stream = Stream {
            cover,
            first: snapshot.plain_sequence() + 1,
            #[cfg(any(test, feature = "test-support"))]
            base: state.clone(),
            events: Vec::new(),
            next: snapshot.plain_sequence() + 1,
            state,
            last_recorded_at,
        };
        stream.fold(pages, registry)?;
        Ok(stream)
    }

    /// The stream's state as an angzarr `Snapshot`: the last sequence, the
    /// state's anchor packed as `Any` (its type URL is what a load
    /// compares), the registered program version. `None` for an empty stream,
    /// and for a state that offers none ([`State::snapshot`]).
    pub fn snapshot(&self, registry: &Registry) -> Option<Snapshot> {
        let sequence = self.len().checked_sub(1)?;
        Some(Snapshot {
            sequence: Some(angzarr_proto::v1::Sequence::at(sequence)),
            state: Some(pack(&self.state.snapshot()?)),
            program_version: registry.catalog().program_version(D::NAME)?,
            serialization: None,
        })
    }

    /// The held events command `command_id` produced: what deduplication
    /// finds in memory. Empty if none (never applied, or applied with no
    /// events).
    pub fn find_command(&self, command_id: &Uuid) -> &[Envelope<D::Event>] {
        &self.events[self.command_run(command_id)]
    }

    /// Where the held events of command `command_id` are: one contiguous
    /// run, or empty.
    fn command_run(&self, command_id: &Uuid) -> std::ops::Range<usize> {
        let produced = |e: &Envelope<D::Event>| e.command_id() == command_id;
        let Some(start) = self.events.iter().position(produced) else {
            return 0..0;
        };
        let run = self.events[start..]
            .iter()
            .take_while(|e| produced(e))
            .count();
        start..start + run
    }

    pub fn cover(&self) -> &Cover {
        &self.cover
    }

    /// The events held, from [`Stream::first`].
    pub fn events(&self) -> &[Envelope<D::Event>] {
        &self.events
    }

    /// The sequence of the first held event: 0 unless resumed from a
    /// snapshot.
    pub fn first(&self) -> u64 {
        self.first
    }

    pub fn state(&self) -> &D::State {
        &self.state
    }

    /// The number of stored pages, which is also the next event's sequence
    /// (the head): the events, and any meta-event.
    pub fn len(&self) -> u64 {
        self.next
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The last event's `recorded_at`: no later event is recorded before it.
    pub fn last_recorded_at(&self) -> Option<Timestamp> {
        self.last_recorded_at
    }

    pub fn into_parts(self) -> (Cover, Vec<Envelope<D::Event>>, D::State) {
        (self.cover, self.events, self.state)
    }
}

#[cfg(test)]
#[path = "stream.test.rs"]
mod tests;

// The whole pipeline on one stream in memory, with no store: the kernel's
// tests' fixture (feature `test-support`).
#[cfg(any(test, feature = "test-support"))]
#[path = "execute.test.rs"]
pub(crate) mod execute;
