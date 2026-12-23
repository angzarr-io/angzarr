//! Steps 3 to 5 of the pipeline: the in-process coordinator, over
//! angzarr-router.
//!
//! angzarr's aggregate coordinator is a service that loads a stream, checks
//! the command's expected sequence and hands a `HandleRequest` to business
//! code. angzarr-embedded has no service and sends nothing: the chain does
//! the same steps in process, through the store, business-blind (it sees
//! `Cover`s, pages and the [`Registry`], never an aggregate's types), and hands
//! the `HandleRequest` to the aggregate's router (its `CommandHandlerService`), which
//! owns the business rules (docs/design/pipeline.md §2):
//!
//! 3. [`deduplicate`]: **load the stream first** (the newest usable
//!    snapshot, of the registered state type and its rules version
//!    compatible with the registered one,
//!    [`Catalog::snapshot_usable`](super::Catalog::snapshot_usable), and that
//!    its state restores (the registry's check), below
//!    the head, then the events after it), refuse an input to an edition
//!    stream not forked there (the not-forked rule, decision 14.107),
//!    **then** look the command id up (the store's `find_command`), and
//!    [`admit`] the input (deduplication by the events found, a marked
//!    `(root)` on its own stream). Events found are answered
//!    [`Deduplicated::Duplicate`], and nothing below runs. The load comes
//!    first so that a concurrent commit of the same command (a retry
//!    racing its original) can never slip between the two reads unseen.
//! 4. [`load`]: a command's expected sequence judged by its command's
//!    conflict mode, as its descriptor declares it (decision 14.122;
//!    pipeline.md §5): STRICT answers anything but the head ABORTED
//!    `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`, before its handler runs;
//!    AGGREGATE_HANDLES and COMMUTATIVE read the window, the events from
//!    the expected sequence to the head; in every mode a window ahead of
//!    the head or longer than the window cap is the mismatch.
//! 5. [`decide`]: the `HandleRequest` (the stream's snapshot and events,
//!    upcast; the input with its ids, its payload upcast through the
//!    aggregate's port before step 3 decided anything by its type, decision
//!    14.39; the instant it was accepted; a reaction's causation) through
//!    the router, whose handler decides or records; the kernel stamps every
//!    event it answers with
//!    [`CommandContext::event_meta`](angzarr_router::aggregate::CommandContext::event_meta)
//!    of the request's context and the rules version the answer reports,
//!    which must be the registered one, as its state's type must be the
//!    registered state's. The router catches a panicking handler, a bug.
//!    A refusal its command does not declare is the handler's bug, INTERNAL
//!    `ANGZARR_REASON_UNDECLARED_REFUSAL`; a stale COMMUTATIVE command's
//!    events must be declared commuting with every event of the window, or
//!    it is ABORTED `ANGZARR_REASON_CONFLICT_NOT_COMMUTATIVE`.

use angzarr_proto::v1::{
    event_page, ComponentKind, ConflictMode, Cover, DeliveryOutcome, EventBook, EventMeta,
    EventPage, Sequence, Snapshot,
};
use angzarr_router::cpb;
use angzarr_router::error::{AngzarrReason, CodedError};
use angzarr_router::Deadline;

use angzarr_coordinator_base::store;
use angzarr_ports::Message;
use angzarr_proto::v1::reason_args as args;
use angzarr_proto::Any;
use angzarr_proto_transport_distributed::v1::{
    command_result, Accepted, CommandHandlerCoordinatorService, CommandResult,
};
use prost_types::Timestamp;

use super::aggregate::Aggregate;
use super::catalog::Declares;
use super::check::{Identified, Input, Malformed, Sampled};
use super::dead_letter::{self, Cause, Component, DeadLetterLog};
use super::error::{Failure, KernelError, UpcastError};
use super::log;
use super::payload::type_name;
use super::policy::cause_not_in_book;
use super::registry::Registry;
use super::route::{self, Rejected};
use super::store::{Store, StorePort};
use super::stream::{Read, Stream};

/// What step 3 found.
pub(crate) enum Deduplicated {
    /// The stream holds this command's events already: they are the
    /// answer (angzarr's DUPLICATE), in sequence order, in an `EventBook`
    /// for the addressed stream.
    Duplicate { events: Box<EventBook> },
    /// Nothing found: the command goes on to [`load`]. A command whose
    /// earlier decision emitted nothing lands here again (an accepted cost:
    /// it is decided again, against the stream as it is now).
    Novel(Box<Novel>),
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
    current: Result<Any, UpcastError>,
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
    pub(crate) pages: Vec<EventPage>,
    pub(crate) last_recorded_at: Option<Timestamp>,
    /// What the pages are: stored, or upcast.
    pub(crate) read: Read,
}

impl History {
    /// Whether `stream`, as this history of it reads, is forked into its
    /// edition (decisions 14.32 and 14.107), as the store's per-stream forks
    /// say: main always is; an edition stream is once it holds its fork
    /// ([`angzarr_ports::is_fork`]), read here, or a snapshot, which never
    /// falls through to main. An edition stream never forked reads as
    /// main's, with neither.
    pub(crate) fn forked_in(&self, stream: &Cover) -> bool {
        stream.edition.is_none()
            || self.snapshot.is_some()
            || self.pages.iter().any(angzarr_ports::is_fork)
    }

    /// Whether this history's stream has ended: its `EditionEnded` read
    /// (decision 14.129). Nothing is written after it, so it is among the
    /// pages past any snapshot.
    pub(crate) fn ended(&self) -> bool {
        self.pages.iter().any(angzarr_ports::is_ended)
    }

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
    pub(crate) current: Any,
    /// The newest usable snapshot.
    pub(crate) snapshot: Option<Snapshot>,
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

    /// The sequence of the snapshot the load started from, if it started
    /// from one: what the snapshot policy counts a write's events from.
    pub(crate) fn snapshot_sequence(&self) -> Option<u64> {
        self.snapshot.as_ref().map(Snapshot::plain_sequence)
    }

    /// The stream as this command's step left it: `upcast`, the history
    /// it was decided on as its aggregate's port answered it
    /// ([`Decided::history`]), then `written`, the events it wrote.
    pub(crate) fn into_history(self, upcast: Vec<EventPage>, written: &[EventPage]) -> History {
        let mut pages = upcast;
        pages.extend_from_slice(written);
        History {
            snapshot: self.snapshot,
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
        });
    }
    Failure::Kernel(KernelError::Router(error))
}

/// Step 3 over `port`: load the stream, refuse an input to an edition
/// stream not forked there ([`not_forked`]), look the command up, and
/// [`admit`] it.
pub(crate) async fn deduplicate<S: Store>(
    port: &mut StorePort<'_, S>,
    registry: &Registry,
    command: Identified,
) -> Result<Deduplicated, Failure<Rejected>> {
    let loaded = read(port, registry, &command)
        .await
        .map_err(Failure::Kernel)?;
    if !loaded.history.forked_in(command.cover()) {
        return Err(not_forked(&command));
    }
    if loaded.history.ended() {
        return Err(edition_refused(&command, AngzarrReason::EditionEnded));
    }
    let recorded = port
        .find_command(command.cover(), command.command_id())
        .await
        .map_err(|e| Failure::Kernel(KernelError::Store(e)))?;
    match admit(registry, &command, &loaded.current, recorded)? {
        Admitted::Duplicate(pages) => Ok(Deduplicated::Duplicate {
            events: Box::new(EventBook {
                cover: Some(command.cover().clone()),
                snapshot: None,
                next_sequence: Some(Sequence::at(
                    pages.last().map_or(0, |p| p.plain_sequence() + 1),
                )),
                pages,
            }),
        }),
        Admitted::Dispatch => Ok(Deduplicated::Novel(Box::new(Novel { command, loaded }))),
    }
}

/// An input (a client's or a policy's, a command or a fact) to `command`'s
/// stream, in an edition it is not forked into: the not-forked rule
/// (decision 14.107; docs/design/edition-meta-events.md §2), refused before
/// business code, FAILED_PRECONDITION `ANGZARR_REASON_EDITION_NOT_FORKED`,
/// naming the stream and the edition, and nothing is written. The caller
/// forks the stream; nothing propagates. It is the framework's key, never a
/// typed refusal, so a policy's reaction so refused is dead-lettered and
/// never reaches its HandleRefusal.
fn not_forked(command: &Identified) -> Failure<Rejected> {
    edition_refused(command, AngzarrReason::EditionNotForked)
}

/// An input to `command`'s stream refused for its edition under `reason`
/// (FAILED_PRECONDITION), naming the stream and, apart, the edition: not forked
/// ([`not_forked`]), or ended (`ANGZARR_REASON_EDITION_ENDED`, decision
/// 14.129; the owner's ruling Q4, checked per stream), before business code
/// either way, and nothing written.
fn edition_refused(command: &Identified, reason: AngzarrReason) -> Failure<Rejected> {
    Failure::Kernel(KernelError::Router(store::edition_refused(
        reason,
        command.cover(),
    )))
}

/// What admission decided.
#[derive(Debug, PartialEq)]
pub(crate) enum Admitted {
    /// The stream holds the input's events already: these.
    Duplicate(Vec<EventPage>),
    /// On to its handler.
    Dispatch,
}

/// Admission, the kernel's own (decision 14.42; the router admits
/// nothing): what an input meets before its handler runs, from what
/// step 3 read (`recorded`, the events found under its id), in order:
/// 1. events found under its id are [`Admitted::Duplicate`];
/// 2. an input whose type marks a `(root)` field, upcast, must be on the
///    stream the field names, else INVALID_ARGUMENT
///    `ANGZARR_REASON_NOT_ITS_STREAM` (decision 14.150; `root::its_stream`).
///
/// A payload whose upcast failed is not read here: its dispatch is the
/// upcast's failure.
pub(crate) fn admit(
    registry: &Registry,
    command: &Identified,
    current: &Result<Any, UpcastError>,
    recorded: Vec<EventPage>,
) -> Result<Admitted, Failure<Rejected>> {
    if !recorded.is_empty() {
        return Ok(Admitted::Duplicate(recorded));
    }
    if let Ok(current) = current {
        let marked = registry
            .catalog()
            .root_field(command.aggregate(), type_name(&current.type_url));
        if let Some(root) = marked {
            super::root::its_stream(command.cover(), current, &root)?;
        }
    }
    Ok(Admitted::Dispatch)
}

/// `command`'s payload upcast through its aggregate's one upcaster
/// (decision 14.39), before the kernel decides anything by its type: as
/// sent when the aggregate has none, or no rule takes its type (decision
/// 14.155).
pub(crate) async fn upcast(registry: &Registry, command: &Identified) -> Result<Any, UpcastError> {
    (registry.catalog())
        .upcast_input(command.aggregate(), command.payload())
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
    let usable = |s: &Snapshot| registry.snapshot_usable(command.aggregate(), s);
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
/// cache forgets it. A usable snapshot the store answered is kept in the
/// cache (filled on demand, decision 14.166).
pub(crate) async fn read_history<S: Store>(
    port: &mut StorePort<'_, S>,
    stream: &Cover,
    snapshotted: bool,
    usable: impl Fn(&Snapshot) -> bool,
) -> Result<(History, u64), KernelError> {
    let cached = snapshotted.then(|| port.cached_state(stream)).flatten();
    let snapshot = match cached.filter(|s| usable(s)) {
        Some(cached) => Some(cached),
        None if !snapshotted => None,
        None => {
            let stored = port.read_snapshot(stream).await;
            let stored = stored.map_err(KernelError::Store)?.filter(|s| usable(s));
            if let Some(stored) = &stored {
                port.keep_state(stream, Some(stored));
            }
            stored
        }
    };
    let from = snapshot.as_ref().map_or(0, |s| s.plain_sequence() + 1);
    let mut slice = port
        .read_from(stream, from)
        .await
        .map_err(KernelError::Store)?;
    let snapshot = match (snapshot, &slice) {
        // At or past the head: it claims events the stream does not hold
        // (a purge left it, or it was written ahead of them), so it is
        // unusable, like one under other rules, and the stream is read
        // from its events.
        (Some(s), read) if s.plain_sequence() >= read.next_sequence => {
            port.forget_state(stream);
            slice = port
                .read_from(stream, 0)
                .await
                .map_err(KernelError::Store)?;
            None
        }
        (snapshot, _) => snapshot,
    };
    let history = History {
        snapshot,
        pages: slice.pages,
        last_recorded_at: slice.last_recorded_at,
        read: Read::Stored,
    };
    Ok((history, slice.next_sequence))
}

/// Step 4: a command whose expected sequence is set, a client's or an event
/// handler's (decision 14.196), is judged by its conflict mode (decision
/// 14.122; docs/design/pipeline.md §5), each
/// answer a status, never a refusal, before its handler runs: STRICT
/// answers anything but the head ABORTED
/// `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH` (expected, actual);
/// AGGREGATE_HANDLES and COMMUTATIVE are decided at the head with the
/// window read; in every mode an expected sequence ahead of the head, or a
/// window longer than `window_cap` events, is the mismatch. One with none
/// and a fact are decided on the current state.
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
    let conflict = (registry.catalog()).conflict(command.aggregate(), type_name(&current.type_url));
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
        pages,
        last_recorded_at,
        ..
    } = loaded.history;
    Ok(Contextual {
        command,
        current,
        snapshot,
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
/// judgement answers, and a produced command whose window it does not
/// commute with ([`commuting`]).
pub(crate) fn mismatch(expected: u64, actual: u64) -> KernelError {
    KernelError::Router(route::verdict(angzarr_coordinator_base::rules::mismatch(
        expected, actual,
    )))
}

/// Step 5: `command` through its aggregate's router, against its stream's
/// history: the events it answers, stamped at the instant the input was
/// accepted, `recorded_at = max(sampled now, the stream's last)` (the
/// `HandleRequest.recorded_at` its handler read), with the rules version
/// the answer reports, in full, from the head on. An answer reporting
/// another version than the registered one (C-0558:
/// [`KernelError::RulesVersionMismatch`]), or a state of another type
/// (C-0818: [`KernelError::StateTypeMismatch`]), is a handler bug: nothing
/// kept, dead-lettered. The router catches a handler's panic, a bug
/// (ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, cause
/// ANGZARR_REASON_HANDLER_PANICKED). A bug ([`route::is_handler_fault`])
/// fails it as [`KernelError::Router`], and `dead_letters` gets a line of
/// its code and args.
pub(crate) async fn decide(
    command: &Contextual,
    sampled: &Sampled,
    registry: &Registry,
    dead_letters: &dyn DeadLetterLog,
) -> Result<Decided, Failure<Rejected>> {
    let identified = &command.command;
    let aggregate = identified.aggregate();
    let kernel = Failure::Kernel;
    let handler = registry
        .handler(aggregate)
        .ok_or_else(|| kernel(unknown_aggregate(aggregate)))?;
    let history = upcast_history(command, registry).await.map_err(kernel)?;
    let request = handle_request(command, &history, sampled.now);
    // The handler's own refusal and events, as it made them, when it is in
    // process: the refusal kept beside its object for the caller to
    // match, the events beside their bytes for the handlers they are
    // handed to.
    let (answered, caught) = route::catching(|| request.dispatch(handler)).await;
    let answered = answered
        .map_err(route::from_handler)
        .map_err(|error| failed(command, error, registry, dead_letters))?;
    let dead_letter = |error: KernelError| {
        dead_letter::write_command(dead_letters, registry.catalog(), identified, &error);
        Err(Failure::Kernel(error))
    };
    // The version first: the declarations an answer is checked against
    // are the registered build's (decision 14.146). Read after the answer:
    // a child described again is registered by its new descriptor before
    // it gets work, so its answer meets its version.
    let registered = registry
        .catalog()
        .rules_version(aggregate)
        .unwrap_or_default();
    if answered.rules_version() != registered {
        return dead_letter(KernelError::RulesVersionMismatch {
            stream: Box::new(identified.cover().clone()),
            registered,
            reported: answered.rules_version().to_string(),
        });
    }
    let (accepted, rules_version) = match answered {
        Answer::Accepted(accepted, rules_version) => (accepted, rules_version),
        Answer::Refused(refusal, _) => {
            if let Err(undeclared) = declared(command, registry, &refusal) {
                return Err(failed(command, undeclared, registry, dead_letters));
            }
            return Err(Failure::Rejected(
                Rejected::of(refusal).kept(caught.refusal),
            ));
        }
    };
    if let Err(undeclared) = emitted(command, &request, registry, &accepted.events) {
        return Err(failed(command, undeclared, registry, dead_letters));
    }
    if let Err(undeclared) = sends_nothing(aggregate, &accepted.outputs) {
        return Err(failed(command, undeclared, registry, dead_letters));
    }
    if !accepted.causes.is_empty() {
        // An aggregate's events are caused by its input: it was handed no
        // book to name a cause in (`Accepted.causes` is a process manager's).
        let caused = cause_not_in_book(aggregate, &EventBook::default(), None);
        return Err(failed(command, caused, registry, dead_letters));
    }
    commuting(command, registry, &accepted.events).map_err(kernel)?;
    let mut accepted = accepted;
    match registry.catalog().state(aggregate) {
        // Declaring no state, it is never snapshotted: a state answered
        // anyway is not checked, written or cached (decision 14.170).
        None => accepted.state = None,
        Some(registered) => {
            if let Some(state) = &accepted.state {
                if type_name(&state.type_url) != registered.type_name {
                    return dead_letter(KernelError::StateTypeMismatch {
                        stream: Box::new(identified.cover().clone()),
                        registered: registered.type_name,
                        state_type: type_name(&state.type_url).to_string(),
                    });
                }
            }
        }
    }
    let meta = request.context().event_meta(&rules_version);
    let typed = typed_as(&accepted.events, caught.events);
    let mut decided = stamped(accepted, rules_version, command.head, &meta);
    decided.history = history;
    decided.typed = typed;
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
        type_name(&command.current.type_url),
        type_name(&refusal.type_url),
    )
    .map_err(route::verdict)
}

/// `events`, answered for `command` (a fact when `request` records one):
/// each one its input's emits declares, or a process manager's own events
/// do, or the handler's bug, INTERNAL `ANGZARR_REASON_UNDECLARED_EVENT`
/// naming the component, the input and the first undeclared event
/// (decision 14.146; [`angzarr_coordinator_base::rules::events`]).
fn emitted(
    command: &Contextual,
    request: &Request,
    registry: &Registry,
    events: &[Any],
) -> Result<(), CodedError> {
    angzarr_coordinator_base::rules::events(
        &Declares(registry.catalog()),
        command.command.aggregate(),
        type_name(&command.current.type_url),
        matches!(request, Request::Record(_)),
        events.iter().map(|event| type_name(&event.type_url)),
    )
    .map_err(route::verdict)
}

/// An aggregate's answered `outputs`: none, since an aggregate has no
/// sends; any output is its bug, INTERNAL `ANGZARR_REASON_UNDECLARED_OUTPUT`
/// naming the aggregate and the first output's type (decision 14.168:
/// `Accepted.outputs` is a process manager's only).
fn sends_nothing(aggregate: &str, outputs: &[cpb::Output]) -> Result<(), CodedError> {
    use cpb::output::Body;
    let Some(first) = outputs.first() else {
        return Ok(());
    };
    let output_type = match &first.body {
        Some(Body::Command(any) | Body::Fact(any)) => type_name(&any.type_url),
        None => "",
    };
    angzarr_coordinator_base::rules::output(aggregate, &[], output_type).map_err(route::verdict)
}

/// A stale COMMUTATIVE `command`'s answered `events` against its window
/// (pipeline.md §5; [`angzarr_coordinator_base::rules::commuting`]): accepted when
/// every pair of a window event's type and an answered event's type is
/// declared commuting; otherwise ABORTED
/// `ANGZARR_REASON_CONFLICT_NOT_COMMUTATIVE` naming the window's types and
/// the answered ones, each once, in order; but for an event handler's, the
/// [`mismatch`], whatever its mode: it is told one thing, that its target
/// has moved (decision 14.196). An acceptance is logged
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
        &window,
        &answered,
    )
    .map_err(|refused| match command.command.is_reaction() {
        true => mismatch(expected, command.head),
        false => KernelError::Router(route::verdict(refused)),
    })?;
    if let Some(pairs) = checked {
        log::commutative_accepted(command.command.cover(), expected, command.head, &pairs);
    }
    Ok(())
}

/// What a handler answered: accepted (its events and state, under the
/// rules version it reported) or, for a command, refused.
enum Answer {
    Accepted(cpb::Accepted, String),
    Refused(Any, String),
}

impl Answer {
    /// The rules version the answer reports.
    fn rules_version(&self) -> &str {
        match self {
            Answer::Accepted(_, version) | Answer::Refused(_, version) => version,
        }
    }
}

/// What step 5 hands business code: a command's `HandleRequest` or a
/// fact's `RecordRequest` (decision 14.121).
pub(crate) enum Request {
    Handle(cpb::HandleRequest),
    Record(cpb::RecordRequest),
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
    /// refused.
    async fn dispatch(
        &self,
        handler: &dyn cpb::CommandHandlerService,
    ) -> Result<Answer, CodedError> {
        match self {
            Request::Handle(request) => {
                let response = handler.handle(request, Deadline::NONE).await;
                let response = response.map_err(|error| {
                    error.of_required(cpb::command_handler_service_calls::HANDLE)
                })?;
                Ok(match response.answer {
                    Some(cpb::handle_response::Answer::Refused(refusal)) => {
                        Answer::Refused(refusal, response.rules_version)
                    }
                    Some(cpb::handle_response::Answer::Accepted(accepted)) => {
                        Answer::Accepted(accepted, response.rules_version)
                    }
                    None => Answer::Accepted(cpb::Accepted::default(), response.rules_version),
                })
            }
            Request::Record(request) => {
                let response = handler.record(request, Deadline::NONE).await?;
                Ok(Answer::Accepted(
                    response.accepted.unwrap_or_default(),
                    response.rules_version,
                ))
            }
        }
    }
}

/// The router's `error` for `command`, as the kernel fails it: a type the
/// aggregate does not read named as sent (decision 14.39); else a router
/// error, dead-lettered when it is a handler's bug.
fn failed(
    command: &Contextual,
    error: CodedError,
    registry: &Registry,
    dead_letters: &dyn DeadLetterLog,
) -> Failure<Rejected> {
    let identified = &command.command;
    let error = match AngzarrReason::from_str_name(&error.key) {
        Some(AngzarrReason::UnknownCommandType | AngzarrReason::NoFactHandler) => {
            as_sent(error, identified.payload(), &command.current)
        }
        _ => error,
    };
    match router_failure(identified, error) {
        Failure::Kernel(KernelError::Router(coded)) if route::is_handler_fault(&coded) => {
            let error = KernelError::Router(coded);
            dead_letter::write_command(dead_letters, registry.catalog(), identified, &error);
            Failure::Kernel(error)
        }
        failure => failure,
    }
}

/// The answer's events, kept from the stream's `head` on, each an aggregate
/// event stamped with `meta`, and its state as the snapshot at the last of
/// them, under the rules version it reported.
fn stamped(accepted: cpb::Accepted, rules_version: String, head: u64, meta: &EventMeta) -> Decided {
    let pages: Vec<EventPage> = (head..)
        .zip(accepted.events)
        .map(|(sequence, event)| EventPage {
            body: Some(angzarr_proto::v1::event_page::Body::Event(event)),
            meta: Some(meta.clone()),
            sequence: Some(Sequence::at(sequence)),
        })
        .collect();
    let snapshot = match (pages.last(), accepted.state) {
        (Some(last), Some(state)) => Some(Snapshot {
            sequence: last.sequence,
            state: Some(state),
            rules_version,
        }),
        _ => None,
    };
    Decided {
        pages,
        snapshot,
        history: Vec::new(),
        typed: Vec::new(),
    }
}

/// `typed`, the events a handler in this process made, as the answer's
/// `events` list them: each its own, when they are the same events in the
/// same order (each typed one under its packed one's type URL); else none
/// (a handler in another process, or a hand-written one that offers
/// none), each event handed on as bytes.
fn typed_as(events: &[Any], typed: Vec<Message>) -> Vec<Option<Message>> {
    let same = typed.len() == events.len()
        && (events.iter().zip(&typed)).all(|(any, message)| any.type_url == message.type_url());
    match same {
        true => typed.into_iter().map(Some).collect(),
        false => Vec::new(),
    }
}

/// What step 5 decided: the events, stamped, and the snapshot to write
/// with them.
pub(crate) struct Decided {
    /// The events, from the head on.
    pub(crate) pages: Vec<EventPage>,
    /// The state the router returned with them, as the snapshot at the last
    /// event under the rules version they were stamped with (decision 14.40);
    /// `None` with no events, or for a state that offers none.
    pub(crate) snapshot: Option<Snapshot>,
    /// The history it was decided on, as its aggregate's upcast port
    /// answered it: every page, meta-events among them.
    pub(crate) history: Vec<EventPage>,
    /// The events as their handler made them, typed, each page's in order;
    /// empty when it made none here.
    pub(crate) typed: Vec<Option<Message>>,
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
    // Business code is handed the event arm only: a meta-event (an
    // edition's EditionCreated) is the system layer's, never the router's.
    // The head still counts it.
    let pages = (upcast.iter())
        .filter(|page| matches!(page.body, Some(event_page::Body::Event(_))))
        .cloned()
        .collect();
    let history = Some(EventBook {
        cover: Some(identified.cover().clone()),
        snapshot: command.snapshot.clone(),
        pages,
        next_sequence: Some(Sequence::at(command.head)),
    });
    let recorded_at = Some(crate::not_before(command.last_recorded_at.as_ref(), now));
    match identified.with_payload(command.current.clone()).to_input() {
        Input::Command(book) => Request::Handle(cpb::HandleRequest {
            command: Some(book),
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
        Input::Fact(book) => Request::Record(cpb::RecordRequest {
            fact: Some(book),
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
/// duplicate.
pub(crate) enum Forwarded {
    Applied(EventBook),
    Duplicate(EventBook),
}

/// `command`, identified here, handed to the coordinator `elsewhere` that owns
/// its stream (a command by `Handle`, a fact by `Record`, either
/// provenance), and its answer in the kernel's terms: its events, under
/// their delivery; its refusal, as a local handler's; or its failure, a
/// handler's bug dead-lettered by its code and args as a local one is. An
/// answer naming no stream is for the command's.
pub(crate) async fn forward(
    elsewhere: &dyn CommandHandlerCoordinatorService,
    command: &Identified,
    dead_letters: &dyn DeadLetterLog,
) -> Result<Forwarded, Failure<Rejected>> {
    let answered = match command.to_remote_input() {
        Input::Command(book) => elsewhere.handle(&book, Deadline::NONE).await,
        Input::Fact(book) => {
            let recorded = elsewhere.record(&book, Deadline::NONE).await;
            recorded.map(|accepted| CommandResult {
                answer: Some(command_result::Answer::Accepted(accepted)),
            })
        }
    };
    match answered.map(|result| result.answer) {
        Ok(Some(command_result::Answer::Refused(refusal))) => {
            Err(Failure::Rejected(Rejected::of(refusal)))
        }
        Ok(answer) => {
            // An answer with neither arm is accepted with nothing.
            let accepted = match answer {
                Some(command_result::Answer::Accepted(accepted)) => accepted,
                _ => Accepted::default(),
            };
            let delivery = accepted.delivery();
            let mut events = accepted.events.unwrap_or_default();
            if events.cover.is_none() {
                events.cover = Some(command.cover().clone());
            }
            Ok(match delivery {
                DeliveryOutcome::Duplicate => Forwarded::Duplicate(events),
                _ => Forwarded::Applied(events),
            })
        }
        Err(error) => {
            let failure = router_failure(command, error);
            if let Failure::Kernel(error @ KernelError::Router(coded)) = &failure {
                let payload = dead_letter::rejected(command);
                if let (true, Some(payload)) = (route::is_handler_fault(coded), payload) {
                    dead_letter::write(
                        dead_letters,
                        payload,
                        // Its kind is its coordinator's to say: unknown here.
                        Component {
                            name: command.aggregate(),
                            kind: ComponentKind::Unspecified,
                        },
                        Cause::Kernel(error),
                    );
                }
            }
            Err(failure)
        }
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
