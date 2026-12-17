//! The dead-letter admin, in process (angzarr-project's
//! `docs/design/dlq-admin.md`; decision 14.132: every runtime that keeps
//! dead letters serves it): the letters the store keeps listed store-wide
//! and read by their id, deleted and replayed, each as DlqAdminService's
//! method of its name answers it.
//!
//! A letter that holds its handler (one at which the handler's position
//! stays, decision 14.165) is released by its delete, which moves the
//! position past its events without handing them, and by a replay that
//! lands (APPLIED or DUPLICATE), which hands them; a replay that fails
//! again, or is still pending, releases nothing. A letter its handler was
//! moved past (SKIP) is handed to that handler alone once more, its
//! position left past it; a refusal callback's letter runs that callback
//! again, handed the refused command as it was. A halt is the runtime's
//! memory ([`RuntimeMemory`]): re-derived once a letter is released, it
//! lifts when no letter holds the handler any more, and the handler is
//! then caught up on the released letter's stream ([`Released`]).

use std::fmt;

use crate::driver::Driver;
use crate::Outbox;

use angzarr_ports::{
    Against, CountsAgainst, DeadLetterAt, DeadLetterStore, KeptLetter, LetterId, ListStreams, Mark,
    Processed, Replay, ReplayOutcome, Write,
};
use angzarr_proto::v1::angzarr_dead_letter::Why;
use angzarr_proto::v1::{reason_args as args, AngzarrDeadLetter, AngzarrReason, ComponentKind};
use coded_diagnostic::{code, Arg, Diagnostic};

use super::catch_up::{CatchUpError, CatchUpScope, StreamCaughtUp};
use super::*;
use crate::diagnostic::{DiagnosticToWire, WireDiagnosticExt};

/// What a delete came to: DeleteDeadLetterResponse's outcome. A delete is
/// idempotent: an id with no letter is [`Deleted::NoEntry`], never a
/// failure.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Deleted {
    /// The letter was kept, and is removed.
    Removed,
    /// No letter has the id: nothing was removed.
    NoEntry,
}

/// What a replay came to: ReplayDeadLetterResponse, the letter's original
/// correlation id and the replay as recorded beside the letter.
#[derive(Clone, PartialEq, Debug)]
pub struct Replayed {
    pub correlation_id: Option<angzarr_proto::v1::Uuid>,
    pub replay: Replay,
}

/// An admin call's answer, and what ran because of it: a letter that held
/// its handler released, the handler is caught up at once
/// ([`Kernel::catch_up`]), its waiting events handed in order: on the
/// letter's stream, or, when the release lifted its halt, on every stream
/// it is behind on (an event of each may have arrived while it was
/// halted). Each stream's answer in `caught_up`; `None` when the call
/// released nothing, its handler is halted still, or a bus serves it (the
/// bus hands a stream when an event of it next arrives).
#[derive(Debug)]
pub struct Released<T> {
    pub answer: T,
    pub caught_up: Option<Result<Vec<StreamCaughtUp>, CatchUpError>>,
}

/// Why an admin call failed, under the spec's keys (dlq-admin.md).
#[derive(Clone, PartialEq, Debug)]
pub enum DlqAdminError {
    /// The store failed to answer, or to keep what the call changed:
    /// UNAVAILABLE `ANGZARR_REASON_DEAD_LETTER_STORE_UNAVAILABLE`, the
    /// store's error its `cause`.
    StoreUnavailable { cause: StoreError },
    /// A get or a replay of an id with no letter: NOT_FOUND
    /// `ANGZARR_REASON_DEAD_LETTER_NOT_FOUND`.
    NotFound { id: LetterId },
    /// A replay of an outbox entry that does not decode (decision 14.160):
    /// it has no message to send, so it is refused under the key that
    /// dead-lettered it, the letter's own reason (DATA_LOSS
    /// `ANGZARR_REASON_PAYLOAD_UNDECODABLE`), and no replay is recorded.
    Undecodable { why: Box<Report> },
    /// A replay that would hand its handler what it has not reached yet:
    /// a letter ahead of its handler's position, neither holding it nor
    /// passed, so its handler would be handed it twice. `payload` names
    /// the letter's arm. Nothing is replayed and no replay is recorded.
    NotReplayable { id: LetterId, payload: String },
}

impl fmt::Display for DlqAdminError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for DlqAdminError {}

impl Diagnostic for DlqAdminError {
    fn code(&self) -> &str {
        match self {
            DlqAdminError::StoreUnavailable { .. } => {
                AngzarrReason::DeadLetterStoreUnavailable.as_str_name()
            }
            DlqAdminError::NotFound { .. } => AngzarrReason::DeadLetterNotFound.as_str_name(),
            DlqAdminError::Undecodable { why } => why.code(),
            DlqAdminError::NotReplayable { .. } => code!("dead-letter-not-replayable"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            DlqAdminError::StoreUnavailable { cause } => {
                vec![(args::CAUSE, Arg::nested(cause))]
            }
            DlqAdminError::NotFound { id } => vec![(args::ID, id.0.into())],
            DlqAdminError::Undecodable { why } => why.args(),
            DlqAdminError::NotReplayable { id, payload } => {
                vec![("id", id.0.into()), ("payload", payload.as_str().into())]
            }
        }
    }
}

/// Each [`DlqAdminError`] variant, for the catalog parity test.
pub(crate) fn dlq_admin_samples() -> Vec<DlqAdminError> {
    let undecodable = angzarr_router::error::CodedError::undecodable(
        angzarr_router::error::PayloadKind::Command,
        "type.googleapis.com/inventory.v1.ReserveStock",
        "inventory.v1.ReserveStock",
        "failed to decode Protobuf message: invalid wire type",
    );
    vec![
        DlqAdminError::StoreUnavailable {
            cause: StoreError::PurgeNotEnabled,
        },
        DlqAdminError::NotFound { id: LetterId(99) },
        DlqAdminError::Undecodable {
            why: Box::new(Report::of(&KernelError::Router(undecodable))),
        },
        DlqAdminError::NotReplayable {
            id: LetterId(7),
            payload: "rejected_refusal".to_string(),
        },
    ]
}

/// The store's failure, as the admin answers it.
fn unavailable(cause: StoreError) -> DlqAdminError {
    DlqAdminError::StoreUnavailable { cause }
}

impl<'k> Kernel<'k> {
    /// ListDeadLetters: the letters `store` keeps, on every stream and the
    /// no-origin place, in id order, those after `after` (from the first
    /// with none), at most `limit`.
    pub async fn list_dead_letters<S: DeadLetterStore>(
        &self,
        store: &S,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<KeptLetter>, DlqAdminError> {
        store.kept_letters(after, limit).await.map_err(unavailable)
    }

    /// GetDeadLetter: letter `id`, with its replays.
    pub async fn dead_letter<S: DeadLetterStore>(
        &self,
        store: &S,
        id: LetterId,
    ) -> Result<KeptLetter, DlqAdminError> {
        (store.kept_letter(id).await.map_err(unavailable)?).ok_or(DlqAdminError::NotFound { id })
    }

    /// DeleteDeadLetter: letter `id` removed, in its handler's write
    /// (`Write::removed_letters`); a letter that holds its handler's
    /// position moves the position past its events in the same write,
    /// never handing them (dlq-admin.md: the parked stream moves past
    /// without the event). Then what it held is released ([`Released`]).
    /// Idempotent: an id with no letter is [`Deleted::NoEntry`].
    pub async fn delete_dead_letter<S: Store + DeadLetterStore + ListStreams + Processed>(
        &self,
        store: &S,
        id: LetterId,
        sampled: &Sampled,
    ) -> Result<Released<Deleted>, DlqAdminError> {
        let Some(kept) = store.kept_letter(id).await.map_err(unavailable)? else {
            return Ok(Released {
                answer: Deleted::NoEntry,
                caught_up: None,
            });
        };
        let handler = kept.letter.letter.source_component.as_str();
        let held = held_at(store, &kept).await.map_err(unavailable)?;
        let ids = [id];
        let marks: Vec<Mark<'_>> = (held.iter())
            .map(|held| Mark {
                stream: held.stream,
                expected: held.position,
                next: held.past,
            })
            .collect();
        let write = Write {
            marks: &marks,
            removed_letters: &ids,
            ..Write::by(handler)
        };
        store.write(write).await.map_err(unavailable)?;
        let caught_up = match held {
            Some(_) => {
                self.released(store, handler, &kept.letter.stream, sampled)
                    .await
            }
            None => None,
        };
        Ok(Released {
            answer: Deleted::Removed,
            caught_up,
        })
    }

    /// ReplayDeadLetter: letter `id` redelivered to its source component,
    /// the replay recorded beside it (decision 14.162, keep-first: the
    /// letter itself never changes, a failure again is the replay's why).
    /// Events that hold their handler are handed to it once more at its
    /// position, past its park and its halt for that step alone; events
    /// its handler was moved past (SKIP) are handed to it alone, its
    /// position left where it is; a refusal callback's letter runs that
    /// callback again on the refused command as it was, its answer sent
    /// (its outputs' ids the refused command's, so nothing is sent twice);
    /// a command or a fact is sent to its stream again (DUPLICATE when its
    /// id is there already). A component that is not running is no
    /// receiver, nor, for events or a refusal, one running as another
    /// kind than the letter records ([`receiver`]): the replay is
    /// recorded FAILED,
    /// `ANGZARR_REASON_DEAD_LETTER_RECEIVER_UNKNOWN`, and the call
    /// succeeds. A replay that lands releases what the letter held
    /// ([`Released`]).
    pub async fn replay_dead_letter<
        S: Store + Outbox + DeadLetterStore + ListStreams + Processed,
    >(
        &self,
        store: &S,
        id: LetterId,
        sampled: &Sampled,
    ) -> Result<Released<Replayed>, DlqAdminError> {
        let kept = self.dead_letter(store, id).await?;
        let letter = &kept.letter.letter;
        if let Some(why) = undecodable(letter) {
            return Err(DlqAdminError::Undecodable { why });
        }
        let handler = letter.source_component.as_str();
        let replay = match self.registry.kind_of(handler) {
            None => receiver_unknown(letter, sampled),
            Some(_) => self.redeliver(store, &kept, sampled).await?,
        };
        let recorded = store.record_replay(id, &replay).await;
        if !recorded.map_err(unavailable)? {
            return Err(DlqAdminError::NotFound { id });
        }
        let caught_up = match replay.outcome.landed() {
            true => {
                self.released(store, handler, &kept.letter.stream, sampled)
                    .await
            }
            false => None,
        };
        let answer = Replayed {
            correlation_id: correlation_of(letter),
            replay,
        };
        Ok(Released { answer, caught_up })
    }

    /// `kept` redelivered, by its payload: the replay it came to.
    async fn redeliver<S: Store + Outbox + DeadLetterStore>(
        &self,
        store: &S,
        kept: &KeptLetter,
        sampled: &Sampled,
    ) -> Result<Replay, DlqAdminError> {
        let letter = &kept.letter.letter;
        let not_replayable = |payload: &str| DlqAdminError::NotReplayable {
            id: kept.id,
            payload: payload.to_string(),
        };
        match &letter.payload {
            Some(Payload::RejectedEvents(book)) => {
                let Some(receiver) = receiver(self.registry, letter) else {
                    return Ok(receiver_unknown(letter, sampled));
                };
                match held_at(store, kept).await.map_err(unavailable)? {
                    Some(held) => self.rehand(store, kept, &held, sampled).await,
                    None => {
                        let again = Again::Events(book, receiver);
                        self.hand_again(store, kept, again, sampled).await
                    }
                }
            }
            Some(Payload::RejectedCommand(book)) => {
                let resent = self.any(store, book.clone().into(), sampled).await;
                Ok(resent_as(resent, sampled))
            }
            Some(Payload::RejectedFact(book)) => {
                let resent = self.any(store, book.clone().into(), sampled).await;
                Ok(resent_as(resent, sampled))
            }
            Some(Payload::RejectedRefusal(request)) => {
                let Some(callback) = receiver(self.registry, letter).and_then(Receiver::callback)
                else {
                    return Ok(receiver_unknown(letter, sampled));
                };
                let again = Again::Refusal(request, callback);
                self.hand_again(store, kept, again, sampled).await
            }
            Some(Payload::Undecodable(_)) | None => Err(not_replayable("none")),
        }
    }

    /// The events `kept` holds its handler at, `held`, handed to it once
    /// more: run as owed work is, with its park and halt passed for that
    /// one step ([`Replaying`]). APPLIED when its position moved past
    /// them; else FAILED, with the failure the run raised again, kept-first
    /// under the letter's key and so only the replay's.
    async fn rehand<S: Store + Outbox>(
        &self,
        store: &S,
        kept: &KeptLetter,
        held: &Held<'_>,
        sampled: &Sampled,
    ) -> Result<Replay, DlqAdminError> {
        let handler = kept.letter.letter.source_component.as_str();
        let stream = kept.letter.stream.clone();
        let replaying = self.replaying(Replaying {
            handler: handler.to_string(),
            stream: stream.clone(),
            position: held.position,
        });
        let letters = CallLetters::new(self.dead_letters, Some(sampled.now));
        let mut port = self.port(store, &letters);
        let projector = (self.registry.projectors().iter()).any(|entry| entry.name == handler);
        let ran = match self.fed && !projector {
            // A policy or process manager the bus feeds steps as the bus
            // steps it (decision 14.171): there is no inline chain.
            true => (replaying.owed_served(store, handler, &stream, sampled)).await,
            false => {
                let owed = replaying.run_owed(&mut port, &letters, handler, &stream, sampled);
                owed.await
            }
        };
        let position = (port.position(handler, &stream).await).map_err(unavailable)?;
        if position >= held.past {
            return Ok(landed(ReplayOutcome::Applied, sampled));
        }
        Ok(Replay {
            why: why_again(&letters, kept, ran.err()),
            ..landed(ReplayOutcome::Failed, sampled)
        })
    }

    /// `kept`, a letter holding no position, handed to its source
    /// component once more (dlq-admin.md §4): events its handler was moved
    /// past (SKIP), or a refusal callback's request. Nothing is moved but
    /// a refusal's trigger its policy's position stays at: a landed replay
    /// moves that past it. Refused [`DlqAdminError::NotReplayable`] for
    /// what its handler has not reached yet. APPLIED once it ran, what it
    /// sent settled; else FAILED, the failure it raised again its why
    /// ([`why_again`]).
    async fn hand_again<S: Store>(
        &self,
        store: &S,
        kept: &KeptLetter,
        again: Again<'_>,
        sampled: &Sampled,
    ) -> Result<Replay, DlqAdminError> {
        let handler = kept.letter.letter.source_component.as_str();
        let stream = &kept.letter.stream;
        let empty = EventBook::default();
        let (first, past) = span(again.book().unwrap_or(&empty));
        let at = StreamRef::try_from(stream).map_err(unavailable)?;
        let key = angzarr_ports::PositionKey {
            handler,
            stream: at,
        };
        let position = store.position(key).await.map_err(unavailable)?;
        let stays = matches!(again, Again::Refusal(..)) && position == first;
        if position < past && !stays {
            return Err(DlqAdminError::NotReplayable {
                id: kept.id,
                payload: again.arm().to_string(),
            });
        }
        let advance = [Advance {
            handler,
            stream,
            held: position,
            next: past,
        }];
        let moved: &[Advance<'_>] = if stays { &advance } else { &[] };
        let letters = CallLetters::new(self.dead_letters, Some(sampled.now));
        let mut port = self.port(store, &letters);
        let mut run = Run::new(self, sampled, &letters);
        let ran = match again {
            Again::Events(book, receiver) => {
                let run = (&mut run, &letters);
                self.events_again(&mut port, run, receiver, book).await
            }
            Again::Refusal(request, callback) => {
                run.refusal_again(&mut port, callback, request, moved).await
            }
        };
        let settled = run.settle(&mut port).await.map_err(|(_, e)| Report::of(&e));
        let written = port.write_letters(Some((stream, first))).await;
        let ran = ran.and(settled).and(written.map_err(|e| Report::of(&e)));
        Ok(match ran {
            Ok(()) => landed(ReplayOutcome::Applied, sampled),
            Err(failure) => Replay {
                why: why_again(&letters, kept, Some(failure)),
                ..landed(ReplayOutcome::Failed, sampled)
            },
        })
    }

    /// `book` handed once more to `receiver`, its position not moved: a
    /// projector's projection ([`Kernel::project_book`]), a policy's
    /// reaction ([`Run::react_at`]) or a process manager's step
    /// ([`Run::manage_at`]). Its failure, as a report.
    async fn events_again<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        (run, letters): (&mut Run<'_>, &CallLetters<'_>),
        receiver: Receiver<'_>,
        book: &EventBook,
    ) -> Result<(), Report> {
        let failed = |(_, error): Failed| Report::of(&error);
        match receiver {
            Receiver::Projector(entry) => {
                (self.project_book(&entry.name, &*entry.handler, book, letters)).await
            }
            Receiver::Policy(policy) => {
                (run.react_at(port, policy, book, &[], &[]).await).map_err(failed)
            }
            Receiver::Manager(manager) => {
                let source = book.cover.clone().unwrap_or_default();
                let parts = (&source, book.pages.as_slice());
                (run.manage_at(port, manager, parts, &[], &[]).await).map_err(failed)
            }
        }
    }

    /// This kernel, its run re-delivering `replaying`'s letter.
    fn replaying(&self, replaying: Replaying) -> Kernel<'k> {
        Kernel {
            registry: self.registry,
            dead_letters: self.dead_letters,
            failure: self.failure,
            failures: self.failures,
            memory: Arc::clone(&self.memory),
            retry: self.retry,
            time: self.time,
            sync_deadline: self.sync_deadline,
            timed: self.timed,
            snapshots: self.snapshots,
            cache: self.cache.clone(),
            publish: self.publish,
            window_cap: self.window_cap,
            metrics: self.metrics,
            replaying: Some(replaying),
            fed: self.fed,
        }
    }

    /// `handler`'s owed work on `stream`'s events: a projector's catch-up
    /// of the stream, or the stream settled for its policies and process
    /// managers. Its failure, as a report.
    async fn run_owed<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        letters: &CallLetters<'_>,
        handler: &str,
        stream: &Cover,
        sampled: &Sampled,
    ) -> Result<(), Report> {
        let projector = (self.registry.projectors().iter()).find(|entry| entry.name == handler);
        if let Some(entry) = projector {
            let held = (port.position(handler, stream).await).map_err(|e| Report::of(&e))?;
            let pages = (port.read_from(stream, held).await).map_err(|e| Report::of(&e))?;
            let mut via = Via::Inline;
            let caught =
                self.caught_up(port, entry, (stream, held), pages.pages, letters, &mut via);
            return caught.await.map(drop);
        }
        let mut run = Run::new(self, sampled, letters);
        run.queue.push_back((stream.clone(), Vec::new()));
        let settled = run.settle(port).await;
        let kept = port.write_letters(None).await;
        settled.map_err(|(_, error)| Report::of(&error))?;
        kept.map_err(|e| Report::of(&e))
    }

    /// `handler`'s owed work on `stream`, a policy or process manager the
    /// bus feeds: each event from its position handed to its served step
    /// ([`Kernel::react_served`], [`Kernel::manage_served`]), the one the
    /// bus runs, in order, until one fails. Its failure, as a report.
    async fn owed_served<S: Store + Outbox>(
        &self,
        store: &S,
        handler: &str,
        stream: &Cover,
        sampled: &Sampled,
    ) -> Result<(), Report> {
        let at = StreamRef::try_from(stream).map_err(|e| Report::of(&e))?;
        let key = angzarr_ports::PositionKey {
            handler,
            stream: at,
        };
        let held = store.position(key).await.map_err(|e| Report::of(&e))?;
        let pages = store
            .read(at, held, None)
            .await
            .map_err(|e| Report::of(&e))?;
        let policy = self
            .registry
            .all_policies()
            .find(|entry| entry.name() == handler);
        let manager = self
            .registry
            .all_managers()
            .find(|entry| entry.name == handler);
        let mut recorded = held;
        for page in &pages.pages {
            let step = (sampled.clone(), Driver::Served);
            let stepped = match (policy, manager) {
                (Some(entry), _) => {
                    self.react_served(store, entry, (stream, recorded), page, step)
                        .await
                }
                (None, Some(entry)) => {
                    self.manage_served(store, entry, (stream, recorded), page, step)
                        .await
                }
                (None, None) => return Ok(()),
            };
            stepped.map_err(|failure| Report::of(&failure))?;
            recorded = page.plain_sequence() + 1;
        }
        Ok(())
    }

    /// What a letter of `handler`'s on `stream` released: its halt
    /// re-derived from the letters still holding it (decision 14.165;
    /// lifted at none, the memory's waiters woken), then, unless it is
    /// halted still, `handler` caught up: on `stream`, the events that
    /// waited behind the letter handed in order, or, when its halt lifted,
    /// on every stream it is behind on. A handler the registry does not
    /// run (a bus serves it) is left to its bus.
    async fn released<S: Store + ListStreams + Processed>(
        &self,
        store: &S,
        handler: &str,
        stream: &Cover,
        sampled: &Sampled,
    ) -> Option<Result<Vec<StreamCaughtUp>, CatchUpError>> {
        let letters = CallLetters::new(self.dead_letters, None);
        let mut port = self.port(store, &letters);
        let sources = self.registry.sources_of(handler);
        let held = match port.held_streams(handler, &sources).await {
            Ok(held) => held,
            Err(cause) => return Some(Err(CatchUpError::StoreUnavailable { cause })),
        };
        let setting = self.failure_setting(handler);
        let was_halted = self.memory.is_halted(handler);
        if (self.memory).halted(handler, (setting, held.len()), self.metrics) {
            return None;
        }
        self.handler_named(handler).ok()?;
        let scope = match was_halted {
            true => CatchUpScope::Behind(None),
            false => CatchUpScope::Stream(stream.clone()),
        };
        Some(self.catch_up(store, handler, scope, sampled).await)
    }
}

/// The running event handler a letter of events or of a refusal is
/// redelivered to: the component it names, running as the kind it
/// records (dlq-admin.md §4; decision 14.162).
#[derive(Clone, Copy)]
enum Receiver<'r> {
    Projector(&'r ProjectorEntry),
    Policy(&'r PolicyEntry),
    Manager(&'r ProcessManagerEntry),
}

impl<'r> Receiver<'r> {
    /// It, as the refusal callback it runs: none for a projector, which
    /// has none.
    fn callback(self) -> Option<Callback<'r>> {
        match self {
            Receiver::Projector(_) => None,
            Receiver::Policy(policy) => Some(Callback::Policy(policy)),
            Receiver::Manager(manager) => Some(Callback::Manager(manager)),
        }
    }
}

/// The running policy or process manager a refusal letter's request is
/// handed to again.
#[derive(Clone, Copy)]
enum Callback<'r> {
    Policy(&'r PolicyEntry),
    Manager(&'r ProcessManagerEntry),
}

/// `letter`'s receiver in `registry`: the event handler of its
/// source_component's name and its source_component_kind; none when no
/// running component is both (a component removed or renamed since the
/// letter was kept).
fn receiver<'r>(registry: &'r Registry, letter: &AngzarrDeadLetter) -> Option<Receiver<'r>> {
    let name = letter.source_component.as_str();
    match ComponentKind::try_from(letter.source_component_kind).ok()? {
        ComponentKind::Projector => (registry.projectors().iter())
            .find(|entry| entry.name == name)
            .map(Receiver::Projector),
        ComponentKind::Policy => (registry.all_policies())
            .find(|policy| policy.name() == name)
            .map(Receiver::Policy),
        ComponentKind::ProcessManager => (registry.all_managers())
            .find(|manager| manager.name == name)
            .map(Receiver::Manager),
        _ => None,
    }
}

/// What a replay hands its receiver again when the letter holds no
/// position: its events, or a refusal callback's request.
#[derive(Clone, Copy)]
enum Again<'a> {
    Events(&'a EventBook, Receiver<'a>),
    Refusal(&'a angzarr_router::pb::RefusedCommand, Callback<'a>),
}

impl Again<'_> {
    /// The events it is about: its own, or the refused command's trigger.
    fn book(&self) -> Option<&EventBook> {
        match self {
            Again::Events(book, _) => Some(book),
            Again::Refusal(request, _) => request.trigger.as_ref(),
        }
    }

    /// The letter's arm, as a refusal names it.
    fn arm(&self) -> &'static str {
        match self {
            Again::Events(..) => "rejected_events",
            Again::Refusal(..) => "rejected_refusal",
        }
    }
}

impl Run<'_> {
    /// `request`, the request a refusal callback failed on, handed to
    /// `callback` once more as it was (dlq-admin.md §4, refusal entries;
    /// decision 14.151): a policy's ReactToRefusal, its answer delivered
    /// as any is ([`Run::deliver`]), `moved` written with it; a process
    /// manager's, its instance's history loaded afresh
    /// ([`Run::refused_managed`]). Its failure, as a report: one raised
    /// again is dead-lettered under the letter's key.
    async fn refusal_again<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        callback: Callback<'_>,
        request: &angzarr_router::pb::RefusedCommand,
        moved: &[Advance<'_>],
    ) -> Result<(), Report> {
        let trigger = request.trigger.clone().unwrap_or_default();
        let refusal = request.refusal.clone().unwrap_or_default();
        let command = request.command.clone().unwrap_or_default();
        let checked = check(command, self.registry.catalog());
        let checked = checked.map_err(|m| Report::of(&KernelError::Malformed(m)))?;
        let refused = (&refusal, &checked.identify(self.sampled));
        match callback {
            Callback::Policy(policy) => {
                let orders = self.react_to_refusal(policy, &trigger, refused).await;
                let orders = orders.map_err(|e| Report::of(&e))?;
                let delivered = self.deliver(port, (policy, &trigger), orders, moved, &[]);
                (Box::pin(delivered).await).map_err(|((_, e), _)| Report::of(&e))
            }
            Callback::Manager(manager) => {
                let (_, failed) = self.refused_managed(port, manager, &trigger, refused).await;
                failed.map_or(Ok(()), |e| Err(Report::of(&e)))
            }
        }
    }
}

/// The first sequence of `book` and the one past its last: an empty span
/// at 0 for a book of no event.
fn span(book: &EventBook) -> (u64, u64) {
    let first = book.pages.first().map_or(0, EventPage::plain_sequence);
    let past = (book.pages.last()).map_or(first, |last| last.plain_sequence() + 1);
    (first, past)
}

/// The why of a replay of `kept` that failed with `failure`: the letter
/// its run raised again under `kept`'s key (keep-first: only the
/// replay's), else the failure itself.
fn why_again(letters: &CallLetters<'_>, kept: &KeptLetter, failure: Option<Report>) -> Option<Why> {
    let handler = kept.letter.letter.source_component.as_str();
    let again = (letters.take().into_iter()).find(|placed| {
        placed.letter.source_component == handler
            && placed.stream == kept.letter.stream
            && placed.at == kept.letter.at
    });
    match (again, failure) {
        (Some(placed), _) => placed.letter.why,
        (None, Some(failure)) => Some(Why::Reason(failure.to_wire())),
        (None, None) => None,
    }
}

/// No running component is `letter`'s source component, of its kind:
/// `ANGZARR_REASON_DEAD_LETTER_RECEIVER_UNKNOWN`, naming the component
/// and its kind as the letter records them.
fn unknown_receiver(letter: &AngzarrDeadLetter) -> Report {
    let kind =
        ComponentKind::try_from(letter.source_component_kind).unwrap_or(ComponentKind::Unspecified);
    Report::new(
        AngzarrReason::DeadLetterReceiverUnknown
            .as_str_name()
            .to_string(),
    )
    .arg(args::COMPONENT, letter.source_component.as_str())
    .arg(args::COMPONENT_KIND, kind.as_str_name())
}

/// Where a kept letter holds its handler: the stream, the position it
/// stays at, and the position past the letter's events.
struct Held<'a> {
    stream: StreamRef<'a>,
    position: u64,
    past: u64,
}

/// Where `kept` holds its source component, if it does: a letter of
/// events it failed on as their receiver, sitting at its position
/// (`angzarr_ports::letter_holds`).
async fn held_at<'a, S: Store>(
    store: &S,
    kept: &'a KeptLetter,
) -> Result<Option<Held<'a>>, StoreError> {
    let letter = &kept.letter;
    let handler = letter.letter.source_component.as_str();
    let receiver = letter.letter.counts_against() == Some(Against::Receiver(handler));
    let (DeadLetterAt::Sequence(first), Some(Payload::RejectedEvents(book)), true) =
        (letter.at, &letter.letter.payload, receiver)
    else {
        return Ok(None);
    };
    let stream = StreamRef::try_from(&letter.stream)?;
    let key = angzarr_ports::PositionKey { handler, stream };
    let position = store.position(key).await?;
    let past = book.pages.last().map_or(first, EventPage::plain_sequence) + 1;
    Ok((position == first).then_some(Held {
        stream,
        position,
        past,
    }))
}

/// The reason an undecodable outbox entry's letter was kept under, as the
/// refusal of its replay: none for any other letter.
fn undecodable(letter: &AngzarrDeadLetter) -> Option<Box<Report>> {
    let Some(Payload::Undecodable(_)) = &letter.payload else {
        return None;
    };
    let reason = match &letter.why {
        Some(Why::Reason(reason)) => reason.to_report(),
        _ => Report::new(AngzarrReason::PayloadUndecodable.as_str_name().to_string()),
    };
    Some(Box::new(reason))
}

/// A replay to no running component: FAILED,
/// `ANGZARR_REASON_DEAD_LETTER_RECEIVER_UNKNOWN` naming the component and
/// its kind as the letter records them.
fn receiver_unknown(letter: &AngzarrDeadLetter, sampled: &Sampled) -> Replay {
    Replay {
        why: Some(Why::Reason(unknown_receiver(letter).to_wire())),
        ..landed(ReplayOutcome::Failed, sampled)
    }
}

/// A command or fact sent again, as its replay: APPLIED, DUPLICATE when
/// its id was on its stream already, else FAILED with its refusal or its
/// failure.
fn resent_as(resent: Result<Handled, Failure<Rejected>>, sampled: &Sampled) -> Replay {
    let (outcome, why) = match resent {
        Ok(Handled::Applied(_)) => (ReplayOutcome::Applied, None),
        Ok(Handled::Duplicate(..)) => (ReplayOutcome::Duplicate, None),
        Err(Failure::Rejected(rejected)) => (
            ReplayOutcome::Failed,
            Some(Why::Refusal(rejected.refusal_object().clone())),
        ),
        Err(failure) => (ReplayOutcome::Failed, Some(Why::Reason(failure.to_wire()))),
    };
    Replay {
        why,
        ..landed(outcome, sampled)
    }
}

/// A replay decided now: requested and decided at the call's instant.
fn landed(outcome: ReplayOutcome, sampled: &Sampled) -> Replay {
    Replay {
        replayed_at: sampled.now,
        outcome,
        outcome_at: Some(sampled.now),
        why: None,
    }
}

/// The correlation of what `letter` holds: its first event's, its
/// command's, its fact's, or its refused request trigger's.
fn correlation_of(letter: &AngzarrDeadLetter) -> Option<angzarr_proto::v1::Uuid> {
    let of_events = |book: &EventBook| {
        (book.pages.first())
            .and_then(|page| page.meta.as_ref())
            .and_then(|meta| meta.correlation_id.clone())
    };
    match letter.payload.as_ref()? {
        Payload::RejectedEvents(book) => of_events(book),
        Payload::RejectedCommand(book) => book.page.as_ref()?.correlation_id.clone(),
        Payload::RejectedFact(book) => book.page.as_ref()?.correlation_id.clone(),
        Payload::RejectedRefusal(request) => of_events(request.trigger.as_ref()?),
        Payload::Undecodable(_) => None,
    }
}

#[cfg(test)]
#[path = "dlq_admin.test.rs"]
mod tests;
