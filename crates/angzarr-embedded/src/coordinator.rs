//! Steps 3 to 5 of the pipeline: the in-process coordinator, over
//! angzarr-router.
//!
//! angzarr's aggregate coordinator is a service that loads a stream, checks
//! the command's expected sequence and hands both to business
//! code. angzarr-embedded has no service and sends nothing: the chain does
//! the same steps in process, through the store, business-blind (it sees
//! `Cover`s, pages and the [`Registry`], never an aggregate's types), and hands
//! a `HandleCall` to the aggregate's router (its `CommandHandlerService`), which
//! owns the business rules (docs/design/pipeline.md §2):
//!
//! 3. [`deduplicate`]: **load the stream first** (the newest usable
//!    snapshot, of the registered state type and made under the
//!    registered program version,
//!    [`Catalog::snapshot_usable`](super::Catalog::snapshot_usable), and that
//!    its state restores (the registry's check), below
//!    the head, then the events after it),
//!    refuse whatever a deleted stream is sent, FAILED_PRECONDITION
//!    `ANGZARR_REASON_STREAM_DELETED`,
//!    **then** look the command id up (the store's `find_command`). Events
//!    found are answered
//!    [`Deduplicated::Duplicate`], and nothing below runs. A new input to a
//!    stream that ended is refused, FAILED_PRECONDITION
//!    `ANGZARR_REASON_STREAM_ENDED`. The load comes
//!    first so that a concurrent commit of the same command (a retry
//!    racing its original) can never slip between the two reads unseen.
//! 4. [`load`]: a command's expected sequence judged by its command's
//!    conflict mode, as its descriptor declares it (decision 14.122;
//!    pipeline.md §5): STRICT answers anything but the head ABORTED
//!    `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`, before its handler runs;
//!    AGGREGATE_HANDLES and COMMUTATIVE read the window, the events from
//!    the expected sequence to the head; in every mode a window ahead of
//!    the head or longer than the window cap is the mismatch.
//! 5. [`decide`]: the `HandleCall` (the stream's snapshot and events,
//!    upcast; the input with its ids, its payload upcast through the
//!    aggregate's port before step 3 decided anything by its type, decision
//!    14.39; the instant it was accepted; a reaction's causation) through
//!    the router, whose handler decides or records; the kernel stamps every
//!    event it answers with
//!    [`CommandContext::event_meta`](angzarr_router::aggregate::CommandContext::event_meta)
//!    of the request's context and the program version the answer reports,
//!    which must be the registered one, as its state's type must be the
//!    registered state's. The router catches a panicking handler.
//!    A refusal its command does not declare is the handler's bug, INTERNAL
//!    `ANGZARR_REASON_UNDECLARED_REFUSAL`, and so is an event that its answer
//!    has after the stream's end, `ANGZARR_REASON_TERMINAL_EVENT_NOT_LAST`; a stale COMMUTATIVE command's
//!    events must be declared commuting with every event of the window, or
//!    it is ABORTED as the mismatch.

use crate::{Timestamp, WireTime};
use std::pin::pin;
use std::sync::Arc;

use angzarr_proto::v1::{
    event_page, ConflictMode, Cover, DeliveryOutcome, EventBook, EventMeta, EventPage, Sequence,
    Serialization, Snapshot, StreamEnded,
};
use angzarr_router::cpb;
use angzarr_router::error::{AngzarrReason, CodedError};
use angzarr_router::Deadline;

use angzarr_coordinator_base::Written;
use angzarr_ports::trace::{brought, Traces};
use angzarr_ports::{tombstone, BoxFuture, StoreError};
use angzarr_proto::v1::reason_args as args;
use angzarr_proto::{payload, Any};
use angzarr_proto_transport_distributed::v1::{
    command_result, Accepted, CommandHandlerCoordinatorService, CommandResult,
};
use prost::Name as _;

use super::aggregate::Aggregate;
use super::catalog::Declares;
use super::check::{Identified, Input, Malformed};
use super::error::{cover_text, Failure, KernelError, UpcastError};
use super::handle::ends;
use super::log;
use super::payload::type_name;
use super::registry::Registry;
use super::route::{self, Rejected};
use super::store::{Store, StorePort};
use super::stream::{Read, Stream};
use super::trace_steps;
use super::watched::{watched, within, Watch};

/// What step 3 found.
pub(crate) enum Deduplicated<N = Novel> {
    /// The stream holds this command's events already: they are the
    /// answer (angzarr's DUPLICATE), in sequence order, in an `EventBook`
    /// for the addressed stream.
    Duplicate { events: Box<EventBook> },
    /// Nothing found: the command goes on to [`load`]. A command whose
    /// earlier decision emitted nothing lands here again (an accepted cost:
    /// it is decided again, against the stream as it is now).
    Novel(Box<N>),
}

/// An [`Identified`] command that deduplication did not find, with the
/// stream it loaded first: the only thing [`load`] takes.
pub(crate) struct Novel {
    command: Identified,
    loaded: Loaded,
}

/// What step 3 read, before its lookup: the input's payload upcast, the
/// stream's history and its head.
pub(crate) struct Loaded {
    /// The input's payload upcast (decision 14.39), or why it could not be.
    current: Result<Written, UpcastError>,
    history: History,
    head: u64,
}

/// A stream as a load reads it, business-blind: the newest usable snapshot,
/// the events after it (every event, with none), and the last event's
/// `recorded_at`, the floor for the next. Its pages are as the store holds
/// them, or as its aggregate's upcast port answered them ([`History::upcast`]).
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct History {
    pub(crate) snapshot: Option<Snapshot>,
    /// The sequence of the stream's stored snapshot, if it has one that fits:
    /// `snapshot`'s own, or an earlier one's when that is the cached state.
    pub(crate) stored: Option<u64>,
    pub(crate) pages: Vec<EventPage>,
    pub(crate) last_recorded_at: Option<Timestamp>,
    /// What the pages are: stored, or upcast.
    pub(crate) read: Read,
}

impl History {
    /// This history, its pages as `stream`'s aggregate's upcast port
    /// answers them (decision 14.39): what every reader of the stream is
    /// handed, a sidecar's answer awaited. A history upcast already is
    /// kept as it is.
    pub(crate) async fn upcast(
        self,
        registry: &Registry,
        stream: &Cover,
    ) -> Result<History, KernelError> {
        if self.read == Read::Upcast {
            return Ok(self);
        }
        let pages = (registry.catalog())
            .upcast_pages(&stream.aggregate, self.pages)
            .await
            .map_err(|error| KernelError::Upcast {
                stream: Box::new(stream.clone()),
                error,
            })?;
        Ok(History {
            pages,
            read: Read::Upcast,
            ..self
        })
    }

    /// The stream this history is, its pages upcast already
    /// ([`History::upcast`]), folded as `D`'s under `cover`: resumed from
    /// its snapshot, or replayed from its first event, each event checked
    /// as replay checks it ([`Stream::resume`], [`Stream::replay`]).
    pub(crate) fn stream<D: Aggregate>(
        &self,
        cover: Cover,
        registry: &Registry,
    ) -> Result<Stream<D>, KernelError> {
        match &self.snapshot {
            Some(snapshot) => {
                // The last event's instant is the snapshot's own only when
                // no event follows it.
                let floor = self.last_recorded_at.filter(|_| self.pages.is_empty());
                Stream::resume_upcast(cover, snapshot, floor, &self.pages, registry)
            }
            None => Stream::replay_upcast(cover, &self.pages, registry),
        }
    }
}

/// A command with its stream's history, at the head its expected sequence
/// (if any) named: what step 5 hands business code, in process.
/// Aggregate-blind: the history is pages.
pub(crate) struct Contextual {
    pub(crate) command: Identified,
    /// The command's payload upcast (decision 14.39): what the router is
    /// handed in its place.
    pub(crate) current: Written,
    /// The newest usable snapshot.
    pub(crate) snapshot: Option<Snapshot>,
    /// The sequence of the stream's stored snapshot, if it has one that fits:
    /// what the snapshot policy counts a write's events from.
    pub(crate) stored: Option<u64>,
    /// The events after the snapshot (or from 0) to the head.
    pub(crate) pages: Vec<EventPage>,
    /// The stream's next sequence.
    pub(crate) head: u64,
    /// The last event's `recorded_at`: the floor for the next.
    pub(crate) last_recorded_at: Option<Timestamp>,
    /// The command's conflict mode, as its descriptor declares it.
    pub(crate) conflict: ConflictMode,
    /// The window (pipeline.md §5): a stale command's events from
    /// its expected sequence to the head, their event arm only, upcast.
    /// Empty at the head, and for any other input.
    pub(crate) window: Vec<EventPage>,
}

impl Contextual {
    /// The stream's next sequence.
    pub fn head(&self) -> u64 {
        self.head
    }

    /// The business logic's own word, in what it `decided`, that it cannot
    /// decode the snapshot it was handed (the router's, or the same from
    /// another process or language), when it was handed one.
    pub(crate) fn snapshot_undecoded(
        &self,
        decided: &Result<Decided, Failure<Rejected>>,
    ) -> Option<KernelError> {
        let Err(Failure::Kernel(KernelError::Router(error))) = decided else {
            return None;
        };
        let snapshot = angzarr_router::error::PayloadKind::Snapshot.as_str();
        let undecoded = error.key == AngzarrReason::PayloadUndecodable.as_str_name()
            && error.args.get(args::KIND).is_some_and(|k| k == snapshot);
        (self.snapshot.is_some() && undecoded).then(|| KernelError::Router(error.clone()))
    }

    /// Whether it holds a snapshot that `registry` has no more use for: its
    /// component has been replaced since the load, by a build of another version,
    /// which may work the state out differently (ruling 249). Asked once the
    /// logic has answered, since a component is registered anew before it gets
    /// work, and whichever build answered is registered by then.
    pub(crate) fn snapshot_superseded(&self, registry: &Registry) -> bool {
        let catalog = registry.catalog();
        (self.snapshot.as_ref())
            .is_some_and(|held| !catalog.snapshot_usable(self.command.aggregate(), held))
    }

    /// This command, to be decided again on its stream's events alone: the
    /// state cache forgets the stream, and its
    /// events are read from the first, up to the head that the command was
    /// judged at. One that landed since is met as any other is, at the write.
    /// The stream then counts as having no stored snapshot, so a new one comes
    /// due.
    pub(crate) async fn without_its_snapshot<S: Store>(
        self,
        port: &mut StorePort<'_, S>,
    ) -> Result<Contextual, Failure<Rejected>> {
        let stream = self.command.cover();
        port.forget_state(stream);
        let read = port.read_from(stream, 0).await;
        let mut pages = read
            .map_err(|error| Failure::Kernel(KernelError::Store(error)))?
            .pages;
        pages.retain(|page| page.plain_sequence() < self.head);
        Ok(Contextual {
            snapshot: None,
            stored: None,
            pages,
            ..self
        })
    }

    /// The stream as this command's step left it: `upcast`, the history
    /// it was decided on as its aggregate's port answered it
    /// ([`Decided::history`]), then `written`, the events it wrote.
    pub(crate) fn into_history(self, upcast: Vec<EventPage>, written: &[EventPage]) -> History {
        let mut pages = upcast;
        pages.extend_from_slice(written);
        History {
            snapshot: self.snapshot,
            stored: self.stored,
            pages,
            last_recorded_at: self.last_recorded_at,
            read: Read::Upcast,
        }
    }
}

/// The refusal for an incoming book whose aggregate the registry does not
/// hold: the caller's.
pub(crate) fn unknown_aggregate(aggregate: &str) -> KernelError {
    KernelError::Malformed(Malformed::UnknownAggregate {
        aggregate: aggregate.to_string(),
    })
}

/// The router's (or a remote coordinator's) failure `error` for
/// `command`, in the kernel's terms: a handler that could not be reached,
/// [`KernelError::HandlerUnavailable`]; anything else,
/// [`KernelError::Router`]. A typed refusal is never a failure: it is the
/// refused arm of an answer (decision 14.124).
pub(crate) fn router_failure(command: &Identified, error: CodedError) -> Failure<Rejected> {
    if error.key == AngzarrReason::HandlerUnavailable.as_str_name() {
        return Failure::Kernel(KernelError::HandlerUnavailable {
            stream: Box::new(command.cover().clone()),
            cause: error.args.get(args::CAUSE).cloned().unwrap_or_default(),
            ext_err_txt: error.args.get(args::EXT_ERR_TXT).cloned(),
        });
    }
    Failure::Kernel(KernelError::Router(error))
}

/// Step 3 over `port`: load the stream, and look the command up.
pub(crate) async fn deduplicate<S: Store>(
    port: &mut StorePort<'_, S>,
    registry: &Registry,
    command: Identified,
) -> Result<Deduplicated, Failure<Rejected>> {
    let loaded = read(port, registry, &command)
        .await
        .map_err(Failure::Kernel)?;
    not_deleted(command.cover(), &loaded.history).map_err(Failure::Kernel)?;
    let recorded = port
        .find_command(command.cover(), command.command_id())
        .await
        .map_err(|e| Failure::Kernel(KernelError::Store(e)))?;
    if !recorded.is_empty() {
        let events = Box::new(EventBook {
            cover: Some(command.cover().clone()),
            pages: recorded,
        });
        return Ok(Deduplicated::Duplicate { events });
    }
    not_ended(command.cover(), &loaded.history).map_err(Failure::Kernel)?;
    Ok(Deduplicated::Novel(Box::new(Novel { command, loaded })))
}

/// A deleted root is spent: its stream takes nothing more, whatever the input
/// is, and also one it had before the delete (C-1316).
fn not_deleted(stream: &Cover, history: &History) -> Result<(), KernelError> {
    match history.pages.last().is_some_and(tombstone::is) {
        true => Err(deleted(stream)),
        false => Ok(()),
    }
}

/// An ended stream takes nothing new, whatever it states that it expects of the
/// stream; what it had taken before is answered as a repeat first (C-0728). The
/// end is among the pages read: no snapshot covers it ([`ends`]).
fn not_ended(stream: &Cover, history: &History) -> Result<(), KernelError> {
    match history.pages.last().is_some_and(ends::is) {
        true => Err(over(AngzarrReason::StreamEnded, stream)),
        false => Ok(()),
    }
}

/// `ANGZARR_REASON_STREAM_DELETED`: `stream` was deleted.
pub(crate) fn deleted(stream: &Cover) -> KernelError {
    over(AngzarrReason::StreamDeleted, stream)
}

/// `stream` is over, for `reason`.
fn over(reason: AngzarrReason, stream: &Cover) -> KernelError {
    let stream = (args::STREAM.to_string(), cover_text(stream));
    KernelError::Router(route::spec_coded(reason, [stream]))
}

/// `command`'s payload upcast through its aggregate's one upcaster
/// (decision 14.39), before the kernel decides anything by its type: as
/// sent when the aggregate has none, or no rule takes its type (decision
/// 14.155).
pub(crate) async fn upcast(
    registry: &Registry,
    command: &Identified,
) -> Result<Written, UpcastError> {
    (registry.catalog())
        .upcast_input(command.aggregate(), command.written())
        .await
}

/// The read half of step 3: the input's payload upcast, then the stream's
/// history ([`read_history`]), its snapshot usable by the registry's rules
/// and read only for an aggregate declaring its state.
pub(crate) async fn read<S: Store>(
    port: &mut StorePort<'_, S>,
    registry: &Registry,
    command: &Identified,
) -> Result<Loaded, KernelError> {
    let current = upcast(registry, command).await;
    let usable = |s: &Snapshot| registry.snapshot_usable(command.cover(), s);
    let snapshotted = registry.catalog().snapshotted(command.aggregate());
    let (history, head) = read_history(port, command.cover(), snapshotted, usable).await?;
    Ok(Loaded {
        current,
        history,
        head,
    })
}

/// `stream`'s history and its head, as step 3 loads it: the state the
/// port's cache holds of it, else the newest snapshot the store holds,
/// either only if `usable` takes it, and the events after it. A component
/// not `snapshotted` (one declaring no state, decision 14.170) has none:
/// neither the cache nor the store is asked, and its stream is read from
/// its first event. A snapshot
/// at or past the head is not usable: the stream is read from 0, and the
/// cache forgets it. One that the store cannot read is logged and is none.
/// A usable snapshot the store answered is kept in the
/// cache (filled on demand, decision 14.166). Of a stream that is deleted, by another
/// program perhaps, the cache keeps nothing, and no state is loaded.
pub(crate) async fn read_history<S: Store>(
    port: &mut StorePort<'_, S>,
    stream: &Cover,
    snapshotted: bool,
    usable: impl Fn(&Snapshot) -> bool,
) -> Result<(History, u64), KernelError> {
    let cached = snapshotted.then(|| port.cached_state(stream)).flatten();
    let held = match cached.filter(|(s, _)| usable(s)) {
        Some(cached) => Some(cached),
        None if !snapshotted => None,
        None => {
            let stored = match port.read_snapshot(stream).await {
                Err(unread @ StoreError::Unreadable { .. }) => {
                    log::snapshot_unread(stream, &unread);
                    None
                }
                read => read.map_err(KernelError::Store)?.filter(|s| usable(s)),
            };
            let stored = stored.map(|s| (s.plain_sequence(), s));
            if let Some((at, stored)) = &stored {
                port.keep_state(stream, Some(stored), Some(*at));
            }
            stored.map(|(at, stored)| (stored, Some(at)))
        }
    };
    // The snapshot's own event is read with those after it: where it is not there the
    // snapshot is at or past the head.
    let from = held.as_ref().map_or(0, |(s, _)| s.plain_sequence());
    let mut slice = port
        .read_from(stream, from)
        .await
        .map_err(KernelError::Store)?;
    let held = match (held, &slice) {
        // Deleted: what it was is told to nobody.
        (_, read) if read.pages.last().is_some_and(tombstone::is) => {
            port.state_deleted(stream);
            None
        }
        // At or past the head: it claims events the stream does not hold
        // (a delete left it, or it was written ahead of them), so it is
        // unusable, like one under another program version, and the stream is read
        // from its events.
        (Some(_), read) if read.pages.first().map(EventPage::plain_sequence) != Some(from) => {
            port.forget_state(stream);
            slice = port
                .read_from(stream, 0)
                .await
                .map_err(KernelError::Store)?;
            None
        }
        (held, _) => held,
    };
    let head = slice
        .pages
        .last()
        .map_or(0, |last| last.plain_sequence() + 1);
    if held.is_some() {
        slice.pages.remove(0);
    }
    let (snapshot, stored) = held.map_or((None, None), |(s, stored)| (Some(s), stored));
    let history = History {
        snapshot,
        stored,
        pages: slice.pages,
        last_recorded_at: slice.last_recorded_at,
        read: Read::Stored,
    };
    Ok((history, head))
}

/// Step 4: a client's command whose expected sequence is set is judged by its
/// conflict mode (decision 14.122; docs/design/pipeline.md §5), each
/// answer a status, never a refusal, before its handler runs: STRICT
/// answers anything but the head ABORTED
/// `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH` (expected, actual);
/// AGGREGATE_HANDLES and COMMUTATIVE are decided at the head with the
/// window read; in every mode an expected sequence ahead of the head, or a
/// window longer than `window_cap` events, is the mismatch. One with none,
/// an event handler's and a fact are decided on the current state.
pub(crate) async fn load<S: Store>(
    port: &mut StorePort<'_, S>,
    novel: Novel,
    registry: &Registry,
    window_cap: u64,
) -> Result<Contextual, Failure<Rejected>> {
    let Novel { command, loaded } = novel;
    let current = loaded.current.map_err(|error| {
        Failure::Kernel(KernelError::Upcast {
            stream: Box::new(command.cover().clone()),
            error,
        })
    })?;
    let conflict =
        (registry.catalog()).conflict(command.aggregate(), type_name(&current.payload.type_url));
    let window = match command.expected_sequence() {
        None => Vec::new(),
        Some(expected) => {
            angzarr_coordinator_base::rules::judge(expected, loaded.head, conflict, window_cap)
                .map_err(|stale| Failure::Kernel(KernelError::Router(route::verdict(stale))))?;
            window(port, registry, &command, &loaded.history, expected)
                .await
                .map_err(Failure::Kernel)?
        }
    };
    let History {
        snapshot,
        stored,
        pages,
        last_recorded_at,
        ..
    } = loaded.history;
    Ok(Contextual {
        command,
        current,
        snapshot,
        stored,
        pages,
        head: loaded.head,
        last_recorded_at,
        conflict,
        window,
    })
}

/// `command`'s window: its stream's events from `expected` on, their event
/// arm only (a meta-event is the system layer's), upcast as the history
/// is. Taken from `history` when it holds them, else read from the store
/// (a snapshot past `expected`).
async fn window<S: Store>(
    port: &mut StorePort<'_, S>,
    registry: &Registry,
    command: &Identified,
    history: &History,
    expected: u64,
) -> Result<Vec<EventPage>, KernelError> {
    let held = (history.pages.first()).is_some_and(|first| first.plain_sequence() <= expected)
        || (history.snapshot.is_none() && expected == 0);
    let pages = match held {
        true => history.pages.clone(),
        false => {
            (port.read_from(command.cover(), expected).await)
                .map_err(KernelError::Store)?
                .pages
        }
    };
    let pages: Vec<EventPage> = (pages.into_iter())
        .filter(|page| page.plain_sequence() >= expected)
        .filter(|page| matches!(page.body, Some(event_page::Body::Event(_))))
        .collect();
    upcast_window(registry, command, pages).await
}

/// `pages` of `command`'s stream through its aggregate's upcaster, if any.
async fn upcast_window(
    registry: &Registry,
    command: &Identified,
    pages: Vec<EventPage>,
) -> Result<Vec<EventPage>, KernelError> {
    (registry.catalog())
        .upcast_pages(command.aggregate(), pages)
        .await
        .map_err(|error| KernelError::Upcast {
            stream: Box::new(command.cover().clone()),
            error,
        })
}

/// A command's expected sequence `expected` that is not the stream's
/// `actual` head: ABORTED `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`
/// (decision 14.122), whether behind, ahead or past the window cap
/// ([`angzarr_coordinator_base::rules::mismatch`]): what [`load`]'s
/// judgement answers, and a COMMUTATIVE command whose events do not commute
/// with its window ([`commuting`]).
pub(crate) fn mismatch(expected: u64, actual: u64) -> KernelError {
    KernelError::Router(route::verdict(angzarr_coordinator_base::rules::mismatch(
        expected, actual,
    )))
}

/// Step 5: `command` through its aggregate's router, against its stream's
/// history: the events it answers, stamped at the instant the input was
/// accepted, `recorded_at = max(now, the stream's last)` (the
/// `HandleCall.recorded_at` its handler read), with the program version
/// the answer reports, in full, from the head on. An answer reporting
/// another version than the registered one (C-0558:
/// [`KernelError::ProgramVersionMismatch`]), or a state of another type
/// (C-0818: [`KernelError::StateTypeMismatch`]), is a handler bug: nothing
/// kept. The router catches a handler's panic, which may
/// pass (UNAVAILABLE, ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, cause
/// ANGZARR_REASON_HANDLER_PANICKED). A bug ([`route::is_handler_fault`])
/// fails it as [`KernelError::Router`]. The handler's call is held to the limit
/// of `watch`, if any.
pub(crate) async fn decide(
    command: &Contextual,
    now: Timestamp,
    registry: &Registry,
    (watch, traces): (Option<Watch<'_>>, &dyn Traces),
) -> Result<Decided, Failure<Rejected>> {
    let identified = &command.command;
    let aggregate = identified.aggregate();
    let kernel = Failure::Kernel;
    let handler = registry
        .handler(aggregate)
        .ok_or_else(|| kernel(unknown_aggregate(aggregate)))?;
    let history = upcast_history(command, registry).await.map_err(kernel)?;
    let request = Arc::new(handle_request(command, &history, now));
    let answered = {
        let (request, handler) = (Arc::clone(&request), Arc::clone(handler));
        let place = trace_steps::present(traces);
        let call = move || async move {
            let answer = pin!(request.dispatch(&*handler));
            brought(place, answer).await
        };
        watched(watch, identified.cover(), call).await
    };
    let answered = answered
        .map_err(route::from_handler)
        .map_err(|error| failed(command, error))?;
    // The version first: the declarations an answer is checked against
    // are the registered build's (decision 14.146). Read after the answer:
    // a child described again is registered by its new descriptor before
    // it gets work, so its answer meets its version.
    let registered = registry
        .catalog()
        .program_version(aggregate)
        .unwrap_or_default();
    if answered.program_version() != registered {
        return Err(kernel(KernelError::ProgramVersionMismatch {
            stream: Box::new(identified.cover().clone()),
            registered,
            reported: answered.program_version().to_string(),
        }));
    }
    let (
        Kept {
            answer,
            serialization,
        },
        program_version,
    ) = match answered {
        Answer::Accepted(accepted, program_version) => (accepted, program_version),
        Answer::Refused(refusal, _) => {
            if let Err(undeclared) = declared(command, registry, &refusal.payload) {
                return Err(failed(command, undeclared));
            }
            return Err(Failure::Rejected(Rejected::of(refusal)));
        }
    };
    if let Err(undeclared) = emitted(command, &request, registry, &answer.events) {
        return Err(failed(command, undeclared));
    }
    commuting(command, registry, &answer.events).map_err(kernel)?;
    let mut accepted = answer;
    match registry.catalog().state(aggregate) {
        // Declaring no state, it is never snapshotted: a state answered
        // anyway is not checked, written or cached (decision 14.170).
        None => accepted.state = None,
        Some(registered) => {
            if let Some(state) = &accepted.state {
                if type_name(&state.type_url) != registered.type_name {
                    return Err(kernel(KernelError::StateTypeMismatch {
                        stream: Box::new(identified.cover().clone()),
                        registered: registered.type_name,
                        state_type: type_name(&state.type_url).to_string(),
                    }));
                }
            }
        }
    }
    let meta = request.context().event_meta(&program_version);
    let accepted = Kept {
        answer: accepted,
        serialization,
    };
    let mut decided = stamped(accepted, program_version, command.head, &meta);
    decided.history = history;
    Ok(decided)
}

/// `refusal`, a typed refusal answered for `command`: one its command's
/// descriptor declares, or the handler's bug, INTERNAL
/// `ANGZARR_REASON_UNDECLARED_REFUSAL` naming both types (decision 14.124;
/// [`angzarr_coordinator_base::rules::refusal`]).
fn declared(command: &Contextual, registry: &Registry, refusal: &Any) -> Result<(), CodedError> {
    angzarr_coordinator_base::rules::refusal(
        &Declares(registry.catalog()),
        command.command.aggregate(),
        type_name(&command.current.payload.type_url),
        type_name(&refusal.type_url),
    )
    .map_err(route::verdict)
}

/// `events`, answered for `command` (a fact when `request` records one): each
/// one its input's emits declares, or the handler's bug, INTERNAL
/// `ANGZARR_REASON_UNDECLARED_EVENT` naming the component, the input and the
/// first undeclared event (decision 14.146;
/// [`angzarr_coordinator_base::rules::events`]).
fn emitted(
    command: &Contextual,
    request: &Request,
    registry: &Registry,
    events: &[Any],
) -> Result<(), CodedError> {
    angzarr_coordinator_base::rules::events(
        &Declares(registry.catalog()),
        command.command.aggregate(),
        type_name(&command.current.payload.type_url),
        matches!(request, Request::Record(_)),
        events.iter().map(|event| type_name(&event.type_url)),
    )
    .map_err(route::verdict)
}

/// A stale COMMUTATIVE `command`'s answered `events` against its window
/// (pipeline.md §5; [`angzarr_coordinator_base::rules::commuting`]): accepted when
/// every pair of a window event's type and an answered event's type is
/// declared commuting; otherwise the [`mismatch`]. An acceptance is logged
/// ([`log::commutative_accepted`]), never recorded on its events. Any other mode, and an empty
/// window, has nothing to check.
fn commuting(command: &Contextual, registry: &Registry, events: &[Any]) -> Result<(), KernelError> {
    let types = |payloads: &mut dyn Iterator<Item = &Any>| {
        angzarr_coordinator_base::rules::distinct(
            payloads.map(|payload| type_name(&payload.type_url)),
        )
    };
    let window = types(&mut command.window.iter().filter_map(angzarr_router::page_event));
    let answered = types(&mut events.iter());
    let expected = command.command.expected_sequence().unwrap_or_default();
    let checked = angzarr_coordinator_base::rules::commuting(
        &Declares(registry.catalog()),
        command.command.aggregate(),
        command.conflict,
        (expected, command.head),
        &window,
        &answered,
    )
    .map_err(|_| mismatch(expected, command.head))?;
    if let Some(pairs) = checked {
        log::commutative_accepted(command.command.cover(), expected, command.head, &pairs);
    }
    Ok(())
}

/// What a handler answered: accepted (its events and state, under the
/// program version it reported) or, for a command, refused.
enum Answer {
    Accepted(Kept, String),
    Refused(Written, String),
}

/// An answer's events and state, and how the bytes of all of them were made.
struct Kept {
    answer: cpb::Accepted,
    serialization: Option<Serialization>,
}

impl Answer {
    /// The program version the answer reports.
    fn program_version(&self) -> &str {
        match self {
            Answer::Accepted(_, version) | Answer::Refused(_, version) => version,
        }
    }
}

/// What step 5 hands business code: a command's `HandleCall` or a
/// fact's `RecordCall` (decision 14.121).
pub(crate) enum Request {
    Handle(cpb::HandleCall),
    Record(cpb::RecordCall),
}

impl Request {
    /// The context the handler is handed with it, whose `event_meta`
    /// stamps every event it answers.
    pub(crate) fn context(&self) -> angzarr_router::aggregate::CommandContext {
        match self {
            Request::Handle(request) => angzarr_router::aggregate::command_context(request),
            Request::Record(request) => angzarr_router::aggregate::fact_context(request),
        }
    }

    /// The request through `handler`'s verb, its answer as accepted or
    /// refused, its events encoded: a panic of that is the handler's.
    async fn dispatch(
        &self,
        handler: &dyn cpb::CommandHandlerService,
    ) -> Result<Answer, CodedError> {
        let answer = match self {
            Request::Handle(request) => {
                let response = handler.handle(request, Deadline::NONE).await;
                let response = response.map_err(|error| {
                    error.of_required(cpb::command_handler_service_calls::HANDLE)
                })?;
                let (serialization, version) = (response.serialization, response.program_version);
                let answer = match response.answer {
                    Some(cpb::handle_response::Answer::Refused(payload)) => {
                        let refusal = Written {
                            payload,
                            serialization,
                        };
                        return Ok(Answer::Refused(refusal, version));
                    }
                    Some(cpb::handle_response::Answer::Accepted(accepted)) => accepted,
                    None => cpb::Accepted::default(),
                };
                let accepted = Kept {
                    answer,
                    serialization,
                };
                Answer::Accepted(accepted, version)
            }
            Request::Record(request) => {
                let response = handler.record(request, Deadline::NONE).await?;
                let accepted = Kept {
                    answer: response.accepted.unwrap_or_default(),
                    serialization: response.serialization,
                };
                Answer::Accepted(accepted, response.program_version)
            }
        };
        if let Answer::Accepted(accepted, _) = &answer {
            payload::encode(&accepted.answer.events);
        }
        Ok(answer)
    }
}

/// The router's `error` for `command`, as the kernel fails it: a type the
/// aggregate does not read named as sent (decision 14.39); else a router
/// error.
fn failed(command: &Contextual, error: CodedError) -> Failure<Rejected> {
    let identified = &command.command;
    let error = match AngzarrReason::from_str_name(&error.key) {
        Some(AngzarrReason::UnknownCommandType | AngzarrReason::NoFactHandler) => {
            as_sent(error, identified.payload(), &command.current.payload)
        }
        _ => error,
    };
    router_failure(identified, error)
}

/// The answer's events, kept from the stream's `head` on, each an aggregate
/// event stamped with `meta`, and its state as the snapshot at the last of
/// them, under the program version it reported. The one that ends the stream,
/// always the last ([`emitted`]), is recorded as an end is, and no snapshot
/// covers it.
fn stamped(accepted: Kept, program_version: String, head: u64, meta: &EventMeta) -> Decided {
    let Kept {
        answer,
        serialization,
    } = accepted;
    let pages: Vec<EventPage> = (head..)
        .zip(answer.events)
        .map(|(sequence, event)| match type_name(&event.type_url) {
            name if name == StreamEnded::full_name() => ends::page(sequence, meta.clone()),
            _ => EventPage {
                body: Some(angzarr_proto::v1::event_page::Body::Event(event)),
                meta: Some(meta.clone()),
                sequence: Some(Sequence::at(sequence)),
                serialization: serialization.clone(),
            },
        })
        .collect();
    let snapshot = match (pages.last(), answer.state) {
        (Some(last), Some(state)) if !ends::is(last) => Some(Snapshot {
            sequence: last.sequence,
            state: Some(state),
            program_version,
            serialization,
        }),
        _ => None,
    };
    Decided {
        pages,
        snapshot,
        history: Vec::new(),
    }
}

/// What step 5 decided: the events, stamped, and the snapshot to write
/// with them.
pub(crate) struct Decided {
    /// The events, from the head on.
    pub(crate) pages: Vec<EventPage>,
    /// The state the router returned with them, as the snapshot at the last
    /// event under the program version they were stamped with (decision 14.40);
    /// `None` with no events, or for a state that offers none.
    pub(crate) snapshot: Option<Snapshot>,
    /// The history it was decided on, as its aggregate's upcast port
    /// answered it: every page, meta-events among them.
    pub(crate) history: Vec<EventPage>,
}

/// The router's unknown-type refusal `error`, as the caller is answered
/// (decision 14.39): `type_url` the type `sent`, `upcast_type_url` the type
/// the router was handed, `current`. The same with no rule applied.
fn as_sent(mut error: CodedError, sent: &Any, current: &Any) -> CodedError {
    error
        .args
        .insert(args::TYPE_URL.to_string(), sent.type_url.clone());
    error
        .args
        .insert(args::UPCAST_TYPE_URL.to_string(), current.type_url.clone());
    error
}

/// `command`'s history, its pages upcast through its aggregate's port
/// (decision 14.39): what step 5 decides on, and the call's state of the
/// stream is folded from.
async fn upcast_history(
    command: &Contextual,
    registry: &Registry,
) -> Result<Vec<EventPage>, KernelError> {
    let identified = &command.command;
    (registry.catalog())
        .upcast_pages(identified.aggregate(), command.pages.clone())
        .await
        .map_err(|error| KernelError::Upcast {
            stream: Box::new(identified.cover().clone()),
            error,
        })
}

/// The request step 5 hands `command`'s aggregate (decision 14.121): the
/// input, its payload upcast and its provenance as sent; its stream's
/// history, `upcast` ([`upcast_history`]), at the head; and the instant the
/// input is accepted at, `max(now, the stream's last)`, what its events
/// are recorded at (decision 14.37).
pub(crate) fn handle_request(
    command: &Contextual,
    upcast: &[EventPage],
    now: Timestamp,
) -> Request {
    let identified = &command.command;
    // Business code is handed the event arm only: a meta-event
    // is the system layer's, never the router's.
    let pages = (upcast.iter())
        .filter(|page| matches!(page.body, Some(event_page::Body::Event(_))))
        .cloned()
        .collect();
    let history = cpb::History {
        cover: Some(identified.cover().clone()),
        snapshot: command.snapshot.clone(),
        pages,
    };
    let floor = command.last_recorded_at;
    let recorded_at = Some(WireTime::of(floor.map_or(now, |floor| floor.max(now))));
    match identified.with_payload(command.current.clone()).to_input() {
        Input::Command(book) => Request::Handle(cpb::HandleCall {
            command: book,
            history,
            recorded_at,
            // Only an AGGREGATE_HANDLES handler resolves the window
            // (the conflict-modes review, a1): a COMMUTATIVE one is
            // checked by its answer's event types.
            window: match command.conflict {
                ConflictMode::AggregateHandles => command.window.clone(),
                _ => Vec::new(),
            },
        }),
        Input::Fact(book) => Request::Record(cpb::RecordCall {
            fact: book,
            history,
            recorded_at,
        }),
    }
}

#[cfg(test)]
#[path = "steps.test.rs"]
pub(crate) mod steps;

/// What a remote coordinator's answer came to: the events it persisted for
/// the command's stream (perhaps none), or the ones it had already, a
/// duplicate; a book of no stream where the answer came without them.
pub(crate) enum Forwarded {
    Applied(EventBook),
    Duplicate(EventBook),
}

/// `command`, identified here, handed to the coordinator `elsewhere` that owns
/// its stream (a command by `Handle`, a fact by `Record`, either
/// provenance), and its answer in the kernel's terms: its events, under
/// their delivery; its refusal, as a local handler's; or its failure. An
/// answer whose events name no stream is for the command's. The command is
/// encoded as it leaves: a panic of that is a crash of this call. It is given up where `limit`,
/// if any, ends first ([`Remote::limit`](crate::Remote::limit)).
pub(crate) async fn forward(
    elsewhere: &dyn CommandHandlerCoordinatorService,
    command: &Identified,
    limit: Option<BoxFuture<'_, ()>>,
    traces: &dyn Traces,
) -> Result<Forwarded, Failure<Rejected>> {
    let sending = || async {
        match command.to_remote_input() {
            Input::Command(book) => elsewhere.handle(&book, Deadline::NONE).await,
            Input::Fact(book) => {
                let recorded = elsewhere.record(&book, Deadline::NONE).await;
                recorded.map(|accepted| CommandResult {
                    answer: Some(command_result::Answer::Accepted(accepted)),
                    serialization: None,
                })
            }
        }
    };
    let sent = trace_steps::sent(traces, route::guarded(sending));
    let answered = within(limit, command.cover(), sent).await;
    match answered.map(|result| (result.answer, result.serialization)) {
        Ok((Some(command_result::Answer::Refused(payload)), serialization)) => {
            Err(Failure::Rejected(Rejected::of(Written {
                payload,
                serialization,
            })))
        }
        Ok((answer, _)) => {
            // An answer with neither arm is accepted with nothing.
            let accepted = match answer {
                Some(command_result::Answer::Accepted(accepted)) => accepted,
                _ => Accepted {
                    events: Some(EventBook::default()),
                    ..Accepted::default()
                },
            };
            let delivery = accepted.delivery();
            let of_the_stream = |mut events: EventBook| {
                events.cover.get_or_insert_with(|| command.cover().clone());
                events
            };
            let events = accepted.events.map(of_the_stream).unwrap_or_default();
            Ok(match delivery {
                DeliveryOutcome::Duplicate => Forwarded::Duplicate(events),
                _ => Forwarded::Applied(events),
            })
        }
        Err(error) => Err(router_failure(command, error)),
    }
}

#[cfg(test)]
#[path = "coordinator.test.rs"]
mod tests;

/// An aggregate whose coordinator is elsewhere ([`Registry::remote`]).
#[cfg(test)]
#[path = "elsewhere.test.rs"]
mod elsewhere_tests;

#[cfg(test)]
#[path = "declarations.test.rs"]
mod declarations_tests;
#[cfg(test)]
#[path = "roots.test.rs"]
mod roots_tests;

#[cfg(test)]
#[path = "conflict.test.rs"]
mod conflict_tests;
