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
//! again, or is still pending, releases nothing. A letter a replay of
//! which landed is handled: a second replay is recorded DUPLICATE and
//! delivers nothing (decision 14.168). A letter whose events are below
//! its handler's position (a failure found after an outbox write) is resequenced: validated against the handler's state as it is
//! now and reattempted on it, the handler alone, its position left past
//! it, the replay warned that it ran out of order; a projector is handed
//! it only when it declares accepts_resequenced. One of a stream another
//! letter parks is held PENDING, and runs once the stream is released and
//! caught up, the held replays in the order they were asked for. A
//! refusal callback's letter runs that callback
//! again, handed the refused command as it was. A halt is read from the
//! park marks (decision 14.176): once a letter is released the handler is
//! caught up on the released letter's stream, or, when the release lifted
//! its halt, on every stream it is behind on, before the call answers;
//! what it hands is the handler's, no part of the answer. A letter
//! leaves its park mark when a replay of it lands or when it is deleted
//! (decision 14.168). An ingester's letter that parks its feed (decision
//! 14.173) moves the ingester past its record first, by its delete or by a
//! replay that lands, so the record is never read again; then the feed's
//! mark goes with it, and a serve holding the feed reads it again. A
//! letter a self-positioned projector applied before a crash lost its
//! replay's record is settled from the projector's position
//! (`Kernel::settle_replays`). Each call answers DlqAdminService's
//! message of its name (`dlq_answer.rs`).

use std::fmt;

use crate::driver::Driver;
use crate::kept::KeptPositions;
use crate::Outbox;
use angzarr_bus::event_hub::{StreamKey, Turned};
use angzarr_bus::Positions as _;

use angzarr_ports::{
    Against, CountsAgainst, DeadLetterAt, DeadLetterStore, FeedParkMark, KeptLetter, LetterId,
    ListStreams, Mark, Processed, Replay, ReplayOutcome, ReplayWarning, Unlanded, Waiting, Write,
};
use angzarr_proto::v1::angzarr_dead_letter::Why;
use angzarr_proto::v1::{reason_args as args, AngzarrDeadLetter, AngzarrReason, ComponentKind};
use angzarr_proto::Any;
use coded_diagnostic::{code, Arg, Diagnostic};

use super::*;
use crate::error::cover_text;
use angzarr_coordinator_base::{DiagnosticToWire, WireDiagnosticExt};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::delete_dead_letter_response::Outcome;
use angzarr_proto_transport_distributed::v1::{
    CatchUpBehind, DeadLetterRemoved, DeadLetterReplay, DeleteDeadLetterResponse, NoDeadLetter,
    ReplayDeadLetterResponse, StoredDeadLetter,
};
use answer::{DeadLetterReplayExt as _, StoredDeadLetterExt as _};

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

impl Kernel {
    /// ListDeadLetters: the letters `store` keeps, on every stream and the
    /// no-origin place, in id order, those after `after` (from the first
    /// with none), at most `limit`; each the StoredDeadLetter
    /// GetDeadLetter answers.
    pub async fn list_dead_letters<S: DeadLetterStore>(
        &self,
        store: &S,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<StoredDeadLetter>, DlqAdminError> {
        let kept = store
            .kept_letters(after, limit)
            .await
            .map_err(unavailable)?;
        Ok(kept.iter().map(StoredDeadLetter::of_kept).collect())
    }

    /// GetDeadLetter: letter `id`, with its replays, as a StoredDeadLetter.
    pub async fn dead_letter<S: DeadLetterStore>(
        &self,
        store: &S,
        id: LetterId,
    ) -> Result<StoredDeadLetter, DlqAdminError> {
        let kept = self.kept_letter(store, id).await?;
        Ok(StoredDeadLetter::of_kept(&kept))
    }

    /// Letter `id` as the store keeps it; NOT_FOUND when none is.
    async fn kept_letter<S: DeadLetterStore>(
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
    /// without the event), or, for a projector keeping its own position,
    /// tells it to move past them (`ProjectorService.Advance`) before the
    /// write. Then what it held is released (`Kernel::released`). Its
    /// answer is DeleteDeadLetterResponse: `removed`, or, idempotent,
    /// `no_entry` for an id with no letter, never a failure.
    pub async fn delete_dead_letter<
        S: Store + Outbox + DeadLetterStore + ListStreams + Processed,
    >(
        &self,
        store: &S,
        id: LetterId,
        sampled: &Sampled,
    ) -> Result<DeleteDeadLetterResponse, DlqAdminError> {
        let Some(kept) = store.kept_letter(id).await.map_err(unavailable)? else {
            return Ok(deleted(Outcome::NoEntry(NoDeadLetter {})));
        };
        let handler = kept.letter.letter.source_component.as_str();
        let held = self.held_at(store, &kept).await.map_err(unavailable)?;
        let ids = [id];
        // A projector keeping its own position (decision 14.172) has none
        // in the store to move: it is told to move past the letter's events
        // itself, before the letter goes (a failure between the two leaves
        // the letter; the delete asked again finds the projector past it,
        // which its advance answers as done), and the letter is removed
        // alone.
        let tracked = self.kept(handler).is_none();
        // An ingester's parked feed (decision 14.173): the ingester moved
        // past the letter's record before the letter, and the feed's mark
        // with it, goes, so the record is never read again.
        let feed = self.parked_feed(store, &kept).await?;
        if let Some(mark) = &feed {
            self.pass_feed(store, handler, mark).await?;
        }
        if let (Some(kept_by), Some(held)) = (self.kept(handler), &held) {
            let identity = store.identity().await.map_err(unavailable)?;
            let moved = (held.position, held.past);
            let kept_by = kept_by.under(identity);
            let advanced = kept_by.record(handler, &kept.letter.stream, moved);
            advanced.await.map_err(unavailable)?;
        }
        let marks: Vec<Mark<'_>> = (held.iter().filter(|_| tracked))
            .map(|held| Mark {
                stream: held.stream,
                expected: held.position,
                next: held.past,
                // What came while it was parked is owed still: the next turn
                // that reads to the end says that nothing is.
                waiting: Some(Waiting::Unfinished),
            })
            .collect();
        let write = Write {
            marks: &marks,
            removed_letters: &ids,
            ..Write::by(handler)
        };
        store.write(write).await.map_err(unavailable)?;
        if feed.is_some() {
            self.memory.feed_released();
        }
        // The letter left its park mark with it (decision 14.168): the
        // stream it parked is released, as is one its position stayed at.
        if held.is_some() || kept.parks.is_some() {
            let stream = kept.parks.as_ref().unwrap_or(&kept.letter.stream);
            self.released(store, handler, stream, sampled).await;
        }
        Ok(deleted(Outcome::Removed(DeadLetterRemoved {})))
    }

    /// ReplayDeadLetter: letter `id` redelivered to its source component,
    /// the replay recorded beside it (decision 14.162, keep-first: the
    /// letter itself never changes, a failure again is the replay's why).
    /// Events that hold their handler are handed to it once more at its
    /// position, past its park and its halt for that step alone; events
    /// below its position (it was moved past them) are RESEQUENCED
    /// (decision 14.168, event-receivers.md §4.1): validated against its
    /// state as it is now, reattempted on it, its position left where it
    /// is, the replay warned [`ReplayWarning::Resequenced`] and a
    /// projector's handed only if it declares accepts_resequenced, and one
    /// of a stream another letter parks held PENDING until the stream is
    /// released, asked again answering that record; a refusal callback's
    /// letter runs that
    /// callback again on the refused command as it was, its answer sent
    /// (its outputs' ids the refused command's, so nothing is sent twice);
    /// a command or a fact is sent to its stream again (DUPLICATE when its
    /// id is there already). A component that is not running is no
    /// receiver, nor, for events or a refusal, one running as another
    /// kind than the letter records ([`receiver`]): the replay is
    /// recorded FAILED,
    /// `ANGZARR_REASON_DEAD_LETTER_RECEIVER_UNKNOWN`, and the call
    /// succeeds. A replay that lands releases what the letter held
    /// (`Kernel::released`). Its answer is ReplayDeadLetterResponse: the
    /// letter's original correlation id and the replay as recorded.
    pub async fn replay_dead_letter<
        S: Store + Outbox + DeadLetterStore + ListStreams + Processed,
    >(
        &self,
        store: &S,
        id: LetterId,
        sampled: &Sampled,
    ) -> Result<ReplayDeadLetterResponse, DlqAdminError> {
        let kept = self.kept_letter(store, id).await?;
        let letter = &kept.letter.letter;
        if let Some(why) = undecodable(letter) {
            return Err(DlqAdminError::Undecodable { why });
        }
        let handler = letter.source_component.as_str();
        let handled = kept.replayed();
        // A self-positioned projector holding the letter's events already
        // applied a replay of it whose record a crash lost (decision
        // 14.172; `reconcile.rs`): it is settled APPLIED, nothing handed.
        let applied = self.applied_before(store, &kept).await;
        let applied = applied.map_err(unavailable)?;
        let replay = match self.registry().kind_of(handler) {
            None => receiver_unknown(letter, sampled),
            // A letter a replay of which landed is handled: the new replay
            // is recorded DUPLICATE and nothing is delivered (decision
            // 14.168; event-receivers.md §4).
            Some(_) if handled => landed(ReplayOutcome::Duplicate, sampled),
            Some(_) if applied => landed(ReplayOutcome::Applied, sampled),
            Some(_) => self.redeliver(store, &kept, sampled).await?,
        };
        // A landed replay of an ingester's parked feed's letter: the
        // ingester moved past its record before the mark is let go of.
        let feed = match replay.outcome.landed() && !handled {
            true => self.parked_feed(store, &kept).await?,
            false => None,
        };
        if let Some(mark) = &feed {
            self.pass_feed(store, handler, mark).await?;
        }
        let (replay, first) = recorded_once(store, id, (replay, handled), sampled).await?;
        if feed.is_some() {
            self.memory.feed_released();
        }
        // A second replay released nothing: the first one did. A landed
        // one took its letter out of its park mark (decision 14.168).
        if replay.outcome.landed() && first {
            let stream = kept.parks.as_ref().unwrap_or(&kept.letter.stream);
            self.released(store, handler, stream, sampled).await;
        }
        Ok(ReplayDeadLetterResponse {
            correlation_id: correlation_of(letter),
            replay: Some(DeadLetterReplay::of_replay(&replay)),
        })
    }

    /// The feed park mark `kept` is in, its component's (an ingester's,
    /// decision 14.173), if it parks a feed.
    async fn parked_feed<S: DeadLetterStore>(
        &self,
        store: &S,
        kept: &KeptLetter,
    ) -> Result<Option<FeedParkMark>, DlqAdminError> {
        let owner = kept.letter.letter.source_component.as_str();
        let marks = store.feed_park_marks(owner).await.map_err(unavailable)?;
        Ok((marks.into_iter()).find(|mark| mark.letters.contains(&kept.id)))
    }

    /// Ingester `name` moved past the record its parked feed's letter is
    /// about (`mark`; [`crate::ingester::pass_parked`]), asked under the
    /// store's identity. An ingester this runtime does not run is asked
    /// nothing: it reads the record again once its feed is released.
    async fn pass_feed<S: Store>(
        &self,
        store: &S,
        name: &str,
        mark: &FeedParkMark,
    ) -> Result<(), DlqAdminError> {
        let Some(entry) = self.registry().ingester(name) else {
            return Ok(());
        };
        let identity = store.identity().await.map_err(unavailable)?;
        let passed = crate::ingester::pass_parked(entry, mark, identity).await;
        passed.map_err(unavailable)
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
                let Some(receiver) = receiver(self.registry(), letter) else {
                    return Ok(receiver_unknown(letter, sampled));
                };
                match self.held_at(store, kept).await.map_err(unavailable)? {
                    Some(held) => self.rehand(store, kept, &held, sampled).await,
                    None => {
                        // A held replay keeps the instant it was asked
                        // for, the order held replays run in (§4.2).
                        let held = (kept.replays.last())
                            .filter(|replay| replay.outcome == ReplayOutcome::Pending);
                        let replay = self.resequence(store, kept, (book, receiver), sampled);
                        Ok(Replay {
                            warnings: vec![ReplayWarning::Resequenced],
                            replayed_at: held.map_or(sampled.now, |held| held.replayed_at),
                            ..replay.await?
                        })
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
                let Some(callback) = receiver(self.registry(), letter).and_then(Receiver::callback)
                else {
                    return Ok(receiver_unknown(letter, sampled));
                };
                self.refusal_again(store, kept, (request, callback), sampled)
                    .await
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
        let letters = CallLetters::new(self.settings.dead_letters(), Some(sampled.now));
        let mut port = self.port(store, &letters);
        let projector = (self.registry().projectors().iter()).any(|entry| entry.name == handler);
        let ran = match projector {
            true => {
                let projected =
                    replaying.replay_projected(store, &mut port, &letters, handler, &stream);
                projected.await
            }
            // A policy or process manager steps as the bus steps it
            // (decision 14.171).
            false => (replaying.owed_served(store, handler, &stream, sampled)).await,
        };
        let position = self.position_of(store, handler, &stream).await?;
        if position >= held.past {
            return Ok(landed(ReplayOutcome::Applied, sampled));
        }
        Ok(Replay {
            why: why_again(&letters, kept, ran.err()),
            ..landed(ReplayOutcome::Failed, sampled)
        })
    }

    /// `kept`'s refusal callback request handed to `callback` once more
    /// (dlq-admin.md §4, refusal entries). Nothing is moved but the
    /// trigger its policy's position stays at: a landed replay moves that
    /// past it. Refused [`DlqAdminError::NotReplayable`] for a trigger its
    /// handler has not reached yet. APPLIED once it ran, what it sent
    /// settled; else FAILED, the failure it raised again its why
    /// ([`why_again`]).
    async fn refusal_again<S: Store>(
        &self,
        store: &S,
        kept: &KeptLetter,
        (request, callback): (&angzarr_router::pb::RefusedCommand, Callback<'_>),
        sampled: &Sampled,
    ) -> Result<Replay, DlqAdminError> {
        let handler = kept.letter.letter.source_component.as_str();
        let stream = &kept.letter.stream;
        let empty = EventBook::default();
        let (first, past) = span(request.trigger.as_ref().unwrap_or(&empty));
        let position = self.position_of(store, handler, stream).await?;
        let stays = position == first;
        if position < past && !stays {
            return Err(DlqAdminError::NotReplayable {
                id: kept.id,
                payload: "rejected_refusal".to_string(),
            });
        }
        let advance = [Advance {
            handler,
            stream,
            held: position,
            next: past,
            // As a deleted letter's: what came since is owed still.
            unfinished: true,
        }];
        let moved: &[Advance<'_>] = if stays { &advance } else { &[] };
        let letters = CallLetters::new(self.settings.dead_letters(), Some(sampled.now));
        let mut port = self.port(store, &letters);
        let mut run = Run::new(self, sampled, &letters);
        let ran = run.refusal_again(&mut port, callback, request, moved).await;
        let written = port.write_letters(Some((stream, first))).await;
        let ran = ran.and(written.map_err(|e| Report::of(&e)));
        Ok(match ran {
            Ok(()) => landed(ReplayOutcome::Applied, sampled),
            Err(failure) => Replay {
                why: why_again(&letters, kept, Some(failure)),
                ..landed(ReplayOutcome::Failed, sampled)
            },
        })
    }

    /// `kept`'s events, `book`, below its handler's position (it was moved
    /// past them: a failure found after an outbox write),
    /// RESEQUENCED (decision 14.168, event-receivers.md §4.1): validated
    /// against `receiver`'s current state ([`Kernel::resequence_refused`]),
    /// then reattempted on it as a new input, its position left where it
    /// is. Refused [`DlqAdminError::NotReplayable`] for events its handler
    /// has not reached yet. APPLIED once it ran, what it sent settled, with
    /// a projector's preview; else FAILED, the check that refused it or
    /// the failure it raised again its why ([`why_again`]). A failed
    /// reattempt parks nothing: its run writes no position. A stream
    /// another letter parks HOLDS it (event-receivers.md §4.2): PENDING,
    /// held_by the oldest letter in the park mark, nothing handed, until
    /// the stream is released ([`Kernel::run_held`]).
    async fn resequence<S: Store + DeadLetterStore>(
        &self,
        store: &S,
        kept: &KeptLetter,
        (book, receiver): (&EventBook, Receiver<'_>),
        sampled: &Sampled,
    ) -> Result<Replay, DlqAdminError> {
        let handler = kept.letter.letter.source_component.as_str();
        let stream = &kept.letter.stream;
        let (first, past) = span(book);
        if self.position_of(store, handler, stream).await? < past {
            return Err(DlqAdminError::NotReplayable {
                id: kept.id,
                payload: "rejected_events".to_string(),
            });
        }
        let letters = CallLetters::new(self.settings.dead_letters(), Some(sampled.now));
        let mut port = self.port(store, &letters);
        let refused = |report: Report| Replay {
            why: Some(Why::Reason(report.to_wire())),
            ..landed(ReplayOutcome::Failed, sampled)
        };
        let at = StreamRef::try_from(stream).map_err(unavailable)?;
        let mark = store.park_mark(handler, at).await.map_err(unavailable)?;
        let parked_by = mark.iter().min().copied();
        let checked =
            self.resequence_refused(&mut port, (handler, stream, parked_by), (book, receiver));
        let book = match checked.await.map_err(unavailable)? {
            Checked::Ready(book) => book,
            Checked::Refused(report) => return Ok(refused(report)),
            Checked::Held(by) => {
                return Ok(Replay {
                    outcome_at: None,
                    held_by: Some(by),
                    ..landed(ReplayOutcome::Pending, sampled)
                })
            }
        };
        let mut run = Run::new(self, sampled, &letters);
        let ran = (self.events_again(&mut port, (&mut run, &letters), receiver, &book)).await;
        let written = port.write_letters(Some((stream, first))).await;
        let ran = written.map_err(|e| Report::of(&e)).and(ran);
        Ok(match ran {
            Ok(preview) => Replay {
                preview,
                ..landed(ReplayOutcome::Applied, sampled)
            },
            Err(failure) => Replay {
                why: why_again(&letters, kept, Some(failure)),
                ..landed(ReplayOutcome::Failed, sampled)
            },
        })
    }

    /// Why `book`, events of `stream` below `handler`'s position, may not
    /// be resequenced to `receiver` now, in the order event-receivers.md
    /// §4.1 checks: a projector that does not declare accepts_resequenced
    /// (`ANGZARR_REASON_REPLAY_NOT_RESEQUENCEABLE`, check "projector"); a
    /// stream purged past the events (the same key, check "purged") or
    /// whose edition has ended (`ANGZARR_REASON_EDITION_ENDED`), or
    /// parked by another letter (`parked_by`), which holds it; events its
    /// aggregate's upcaster refuses now; a process manager's start rule
    /// ([`start_refused`](super::process_manager::start_refused)). Else
    /// the book as the receiver is handed it: upcast now.
    async fn resequence_refused<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        (handler, stream, parked_by): (&str, &Cover, Option<LetterId>),
        (book, receiver): (&EventBook, Receiver<'_>),
    ) -> Result<Checked, StoreError> {
        let not_resequenceable = |check: &str| {
            Report::new(
                AngzarrReason::ReplayNotResequenceable
                    .as_str_name()
                    .to_string(),
            )
            .arg(args::COMPONENT, handler)
            .arg(args::STREAM, cover_text(stream).as_str())
            .arg(args::CHECK, check)
        };
        if matches!(receiver, Receiver::Projector(entry) if !entry.accepts_resequenced) {
            return Ok(Checked::Refused(not_resequenceable("projector")));
        }
        let (first, _) = span(book);
        let slice = port.read_from(stream, first).await?;
        if slice.pages.first().map(EventPage::plain_sequence) != Some(first) {
            return Ok(Checked::Refused(not_resequenceable("purged")));
        }
        if slice.pages.iter().any(angzarr_ports::is_ended) {
            return Ok(Checked::Refused(edition_ended(stream)));
        }
        if let Some(by) = parked_by {
            return Ok(Checked::Held(by));
        }
        let pages = (self.registry().catalog())
            .upcast_pages(&stream.aggregate, book.pages.clone())
            .await;
        let pages = match pages {
            Ok(pages) => pages,
            Err(error) => {
                let stream = Box::new(stream.clone());
                let upcast = KernelError::Upcast { stream, error };
                return Ok(Checked::Refused(Report::of(&upcast)));
            }
        };
        let book = EventBook {
            pages,
            ..book.clone()
        };
        if let (Receiver::Manager(manager), Some(trigger)) = (receiver, book.pages.first()) {
            let refused = super::process_manager::start_refused(port, manager, stream, trigger);
            match refused.await {
                Ok(Some(report)) => return Ok(Checked::Refused(report)),
                Ok(None) => {}
                Err(KernelError::Store(e)) => return Err(e),
                Err(error) => return Ok(Checked::Refused(Report::of(&error))),
            }
        }
        Ok(Checked::Ready(book))
    }

    /// The replays of `handler`'s letters on `stream` the stream's park
    /// held (event-receivers.md §4.2), run once it is released and caught
    /// up: oldest request first (replayed_at, then letter id), each
    /// validated again on the state the catch-up left and recorded in
    /// place of its PENDING record. One the stream holds still (a catch-up
    /// parked it again) is held again, held_by naming the letter parking
    /// it now.
    async fn run_held<S: Store + Outbox + DeadLetterStore>(
        &self,
        store: &S,
        handler: &str,
        stream: &Cover,
        sampled: &Sampled,
    ) -> Result<(), StoreError> {
        let mut held = held_on(store, handler, stream).await?;
        held.sort_by_key(|kept| {
            let at = kept.replays.last().map(|replay| replay.replayed_at);
            (at.map(|at| (at.seconds, at.nanos)), kept.id)
        });
        for kept in held {
            let replay = match self.redeliver(store, &kept, sampled).await {
                Ok(replay) => replay,
                Err(DlqAdminError::StoreUnavailable { cause }) => return Err(cause),
                // Its letter's events not reached yet: never held.
                Err(_) => continue,
            };
            // Recorded once: a replay of it landing meanwhile (another
            // release's run of it) leaves this one DUPLICATE, and a letter
            // removed meanwhile has nothing to record.
            let recorded = recorded_once(store, kept.id, (replay, false), sampled).await;
            if let Err(DlqAdminError::StoreUnavailable { cause }) = recorded {
                return Err(cause);
            }
        }
        Ok(())
    }

    /// `book` handed once more to `receiver`, its position not moved: a
    /// projector's projection, resequenced ([`Kernel::project_book`]; its
    /// preview the answer), a policy's reaction ([`Run::react_at`]) or a
    /// process manager's step ([`Run::manage_at`]). Its failure, as a
    /// report.
    async fn events_again<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        (run, letters): (&mut Run<'_>, &CallLetters<'_>),
        receiver: Receiver<'_>,
        book: &EventBook,
    ) -> Result<Option<Any>, Report> {
        let failed = |(_, error): Failed| Report::of(&error);
        match receiver {
            Receiver::Projector(entry) => {
                let typed = book
                    .cover
                    .as_ref()
                    .map(|cover| port.handed(cover, &book.pages));
                let projected = (book, &typed.unwrap_or_default(), true);
                (self.project_book(&entry.name, entry.handler.service(), projected, letters)).await
            }
            Receiver::Policy(policy) => {
                let reacted = run.react_at(port, policy, book, &[], &[]).await;
                reacted.map(|()| None).map_err(failed)
            }
            Receiver::Manager(manager) => {
                let source = book.cover.clone().unwrap_or_default();
                let parts = (&source, book.pages.as_slice());
                let managed = run.manage_at(port, manager, parts, &[], &[]).await;
                managed.map(|()| None).map_err(failed)
            }
        }
    }

    /// This kernel, its run re-delivering `replaying`'s letter.
    fn replaying(&self, replaying: Replaying) -> Kernel {
        Kernel {
            replaying: Some(replaying),
            ..self.clone()
        }
    }

    /// Projector `handler`'s owed work on `stream`: the stream handed
    /// from its position, which moves past it once it is applied. Its
    /// failure, as a report, its letter in `letters` alone.
    async fn replay_projected<S: Store>(
        &self,
        store: &S,
        port: &mut StorePort<'_, S>,
        letters: &CallLetters<'_>,
        handler: &str,
        stream: &Cover,
    ) -> Result<(), Report> {
        let projector = (self.registry().projectors().iter()).find(|entry| entry.name == handler);
        let Some(entry) = projector else {
            return Ok(());
        };
        let held = self.position_in(store, handler, stream).await;
        let held = held.map_err(|e| Report::of(&e))?;
        let pages = (port.read_from(stream, held).await).map_err(|e| Report::of(&e))?;
        let Some(next) = pages.pages.last().map(|page| page.plain_sequence() + 1) else {
            return Ok(());
        };
        let catalog = self.registry().catalog();
        let request = crate::projector::project_request(catalog, stream, pages.pages, next);
        let book = (request.await.map_err(|e| Report::of(&e))?.events).unwrap_or_default();
        if !book.pages.is_empty() {
            let typed = port.handed(stream, &book.pages);
            let handed = (&book, &typed, false);
            let service = entry.handler.service();
            (self.project_book(handler, service, handed, letters)).await?;
        }
        if entry.handler.keeper().is_some() {
            return Ok(());
        }
        let advance = Advance {
            handler,
            stream,
            held,
            next,
            unfinished: false,
        };
        let marked = port.write_mark(&advance).await;
        marked.map_err(|e| Report::of(&e))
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
        let held = store
            .position(key)
            .await
            .map(|at| at.next)
            .map_err(|e| Report::of(&e))?;
        let pages = store
            .read(at, held, None)
            .await
            .map_err(|e| Report::of(&e))?;
        let policy = self
            .registry()
            .all_policies()
            .find(|entry| entry.name() == handler);
        let manager = self
            .registry()
            .all_managers()
            .find(|entry| entry.name == handler);
        let mut recorded = held;
        for page in &pages.pages {
            let step = (sampled.clone(), Driver::Served);
            let stepped = match (policy, manager) {
                (Some(entry), _) => {
                    self.react_served(store, entry, (stream, recorded), (page, None), step)
                        .await
                }
                (None, Some(entry)) => {
                    self.manage_served(store, entry, (stream, recorded), (page, None), step)
                        .await
                }
                (None, None) => return Ok(()),
            };
            stepped.map_err(|failure| Report::of(&failure))?;
            recorded = page.plain_sequence() + 1;
        }
        Ok(())
    }

    /// What a letter of `handler`'s on `stream` released: its halt read
    /// from the park marks left (decisions 14.168 and 14.176) and gauged,
    /// then, unless it is halted still, `handler` caught up at once: on
    /// `stream`, the events dropped while it was parked handed in order
    /// (none while another letter still parks it), or, when the release
    /// lifted its halt (one more parked stream would halt it), on every
    /// stream it is behind on, the events of each dropped while it was
    /// halted; then the resequenced replays the park held run
    /// ([`Kernel::run_held`]). A handler the registry does not run (a bus
    /// serves it) is left to its bus. A catch-up that fails leaves what it
    /// did not hand owed, as any failed catch-up does: handed by the
    /// stream's next event or the next catch-up, never part of the admin
    /// call's answer.
    async fn released<S>(&self, store: &S, handler: &str, stream: &Cover, sampled: &Sampled)
    where
        S: Store + Outbox + DeadLetterStore + ListStreams + Processed,
    {
        let letters = CallLetters::new(self.settings.dead_letters(), None);
        let mut port = self.port(store, &letters);
        let sources = self.registry().sources_of(handler);
        let Ok(held) = port.held_streams(handler, &sources).await else {
            return;
        };
        let setting = self.failure_setting(handler);
        let halted = setting.halts_at(held.len());
        self.measured_by().handler_halted(handler, halted);
        if halted || self.handler_named(handler).is_err() {
            return;
        }
        if let Some(runs) = self.memory.on_tasks(handler) {
            if self.gone_on(&mut port, &*runs, stream).await {
                let _held_ran = self.run_held(store, handler, stream, sampled).await;
            }
            return;
        }
        let scope = match setting.halts_at(held.len() + 1) {
            true => Scope::Behind(CatchUpBehind { aggregate: None }),
            false => Scope::Stream(stream.clone()),
        };
        if self.catch_up(store, handler, scope, sampled).await.is_ok() {
            let _held_ran = self.run_held(store, handler, stream, sampled).await;
        }
    }

    /// A handler that runs on tasks of its own, `runs`, going on with every
    /// stream its marks name, and waited for on `stream`: whether it handled
    /// that to its end.
    async fn gone_on<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        runs: &dyn crate::event_handlers::Runs,
        stream: &Cover,
    ) -> bool {
        let (Ok(()), Ok(head), Ok(stream)) = (
            runs.take_up().await,
            port.head(stream).await,
            StreamKey::try_from(stream),
        ) else {
            return false;
        };
        matches!(runs.tell(&stream, head).await, Turned::To { .. })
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
        kind @ (ComponentKind::Policy | ComponentKind::Reactor) => (registry.all_policies())
            .find(|policy| policy.name() == name && policy.kind == kind)
            .map(Receiver::Policy),
        ComponentKind::ProcessManager => (registry.all_managers())
            .find(|manager| manager.name == name)
            .map(Receiver::Manager),
        _ => None,
    }
}

impl Run<'_> {
    /// `request`, the request a refusal callback failed on, handed to
    /// `callback` once more as it was (dlq-admin.md §4, refusal entries;
    /// decision 14.151): a policy's HandleRefusal, its answer delivered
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
        let returned = Returned::of(request);
        let command = request.command.clone().unwrap_or_default();
        let checked = check(command, self.kernel.registry().catalog());
        let checked = checked.map_err(|m| Report::of(&KernelError::Malformed(m)))?;
        let refused = (&returned, &checked.identify(self.sampled));
        match callback {
            Callback::Policy(policy) => {
                let orders = self.handle_refusal(policy, &trigger, refused).await;
                let orders = orders.map_err(|e| Report::of(&e))?;
                let delivered = self.deliver(port, (policy, &trigger), orders, moved, &[]);
                (Box::pin(delivered).await).map_err(|((_, e), _)| Report::of(&e))
            }
            Callback::Manager(manager) => {
                let refused_managed =
                    self.refused_managed(port, manager, (&trigger, None), refused);
                let (_, failed, _) = refused_managed.await;
                failed.map_or(Ok(()), |e| Err(Report::of(&e)))
            }
        }
    }
}

/// What a resequenced replay's validation came to (event-receivers.md
/// §4.1).
enum Checked {
    /// The book to hand, upcast now.
    Ready(EventBook),
    /// Refused, by the check's key: the replay recorded FAILED.
    Refused(Report),
    /// Held by the letter that parks the stream: the replay PENDING.
    Held(LetterId),
}

/// `handler`'s letters on `stream` whose latest replay is held, PENDING.
async fn held_on<S: DeadLetterStore>(
    store: &S,
    handler: &str,
    stream: &Cover,
) -> Result<Vec<KeptLetter>, StoreError> {
    const PAGE: usize = 256;
    let mut held = Vec::new();
    let mut after = None;
    loop {
        let page = store.kept_letters(after, PAGE).await?;
        after = page.last().map(|kept| kept.id);
        let ended = page.len() < PAGE;
        held.extend(page.into_iter().filter(|kept| {
            kept.letter.letter.source_component == handler
                && kept.letter.stream == *stream
                && (kept.replays.last()).is_some_and(|r| r.outcome == ReplayOutcome::Pending)
        }));
        if ended {
            return Ok(held);
        }
    }
}

impl Kernel {
    /// The positions projector `handler` keeps itself (decision 14.172),
    /// its own tracker ([`KeptPositions`]); `None` for any other handler,
    /// whose positions the store keeps.
    fn kept(&self, handler: &str) -> Option<KeptPositions> {
        let projector = (self.registry().projectors().iter()).find(|entry| entry.name == handler);
        KeptPositions::of(projector?.handler.clone())
    }

    /// `handler`'s next sequence on `stream`: what its own tracker
    /// answers, asked under `store`'s identity, for a projector keeping
    /// its own position, the store never asked for one it holds none of;
    /// else its position in `store`.
    async fn position_in<S: Store>(
        &self,
        store: &S,
        handler: &str,
        stream: &Cover,
    ) -> Result<u64, StoreError> {
        match self.kept(handler) {
            Some(kept) => {
                let identity = store.identity().await?;
                kept.under(identity).mark(handler, stream).await
            }
            None => {
                let stream = StreamRef::try_from(stream)?;
                let key = angzarr_ports::PositionKey { handler, stream };
                store.position(key).await.map(|at| at.next)
            }
        }
    }

    /// [`Kernel::position_in`], its failure the admin's.
    async fn position_of<S: Store>(
        &self,
        store: &S,
        handler: &str,
        stream: &Cover,
    ) -> Result<u64, DlqAdminError> {
        self.position_in(store, handler, stream)
            .await
            .map_err(unavailable)
    }

    /// Where `kept` holds its source component, if it does: a letter of
    /// events it failed on as their receiver, sitting at its position
    /// (`angzarr_ports::letter_holds`), as [`Kernel::position_in`] reads
    /// it.
    async fn held_at<'a, S: Store>(
        &self,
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
        let position = self.position_in(store, handler, &letter.stream).await?;
        let past = book.pages.last().map_or(first, EventPage::plain_sequence) + 1;
        Ok((position == first).then_some(Held {
            stream,
            position,
            past,
        }))
    }
}

/// `stream`'s edition has ended: `ANGZARR_REASON_EDITION_ENDED`, naming
/// the stream and its edition.
fn edition_ended(stream: &Cover) -> Report {
    route::report(&angzarr_coordinator_base::store::edition_refused(
        AngzarrReason::EditionEnded,
        stream,
    ))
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

/// DeleteDeadLetter's answer: `outcome`.
fn deleted(outcome: Outcome) -> DeleteDeadLetterResponse {
    DeleteDeadLetterResponse {
        outcome: Some(outcome),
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

/// `replay` recorded as letter `id`'s, unless a replay of it landed since
/// it was read (another writer's, a replay asked or a readiness read
/// settling it, decision 14.172): then it is recorded DUPLICATE, as a
/// second replay is (decision 14.168), and releases nothing. One of a
/// letter read as `handled` (a replay of it landed) is recorded as it is.
/// The replay as recorded, and whether it is the letter's first to land
/// (or one that failed) rather than a second.
async fn recorded_once<S: DeadLetterStore>(
    store: &S,
    id: LetterId,
    (replay, handled): (Replay, bool),
    sampled: &Sampled,
) -> Result<(Replay, bool), DlqAdminError> {
    let unlanded = match handled {
        true => Unlanded::Landed,
        false => {
            let recorded = store.record_unlanded_replay(id, &replay).await;
            recorded.map_err(unavailable)?
        }
    };
    let second = match unlanded {
        Unlanded::Recorded => return Ok((replay, true)),
        Unlanded::NoLetter => return Err(DlqAdminError::NotFound { id }),
        Unlanded::Landed if handled => replay,
        Unlanded::Landed => landed(ReplayOutcome::Duplicate, sampled),
    };
    match store
        .record_replay(id, &second)
        .await
        .map_err(unavailable)?
    {
        true => Ok((second, false)),
        false => Err(DlqAdminError::NotFound { id }),
    }
}

/// A replay decided now: requested and decided at the call's instant.
fn landed(outcome: ReplayOutcome, sampled: &Sampled) -> Replay {
    Replay {
        replayed_at: sampled.now,
        outcome,
        outcome_at: Some(sampled.now),
        why: None,
        held_by: None,
        preview: None,
        warnings: Vec::new(),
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

#[path = "reconcile.rs"]
mod reconcile;

#[path = "dlq_answer.rs"]
mod answer;

#[cfg(test)]
#[path = "dlq_admin.test.rs"]
mod tests;
