//! A projector that keeps its own position (decision 14.172;
//! docs/design/projectors.md §7).
//!
//! A projector whose view lives in a database of its own may keep, per
//! stream, the last sequence it applied, in the transaction that writes its
//! view, and ignore any page at or below it. Its descriptor declares it
//! (`ProjectorDescriptor.keeps_position`), and its `ProjectorService`
//! answers `Positions`, `ListPositions`, `Clear` and `Advance`.
//! The runtime then keeps NO position for it: nothing under its name in the
//! store is a position, and nothing is cached between asks. Wherever the
//! runtime needs its position it asks:
//!
//! - **on a bus**: its subscription's tracker is [`KeptPositions`], which
//!   lists the projector's positions where a serve reads its marks, asks
//!   it for one stream's where a drive reads that stream's mark, records
//!   nothing after it answers an event handled (the bus reads its mark
//!   back, and reports one not past the event), and tells it to move past
//!   an event it did not handle (a letter deleted:
//!   `ProjectorService.Advance`). [`Bus`](super::Bus) gives a
//!   self-positioned projector's subscription this tracker itself.
//!
//! Two parts are for the owner's review (decision 14.172):
//!
//! - **The store's identity.** Every ask carries the store's identity
//!   ([`EventStore::identity`](angzarr_ports::EventStore::identity)); a
//!   bus's tracker carries the one its host was told
//!   ([`Host::identified`](super::Host::identified)), none until told. A
//!   projector asked under another than the one it stamped clears itself
//!   before it answers.
//! - **Purge and rebuild.** A purge's tombstone is handed to it as any
//!   event, from its answered position: it is the notice, and the
//!   projector drops the stream's rows on it. A rebuild is
//!   [`Kernel::catch_up_from_start`](super::Kernel::catch_up_from_start):
//!   `Clear`, then a catch-up from sequence 0.
//!
//! A projector that cannot answer has failed, under
//! `ANGZARR_REASON_PROJECTOR_POSITION_UNANSWERED`
//! ([`KernelError::PositionUnanswered`]): nothing is handed to it, and its
//! silence is never read as "never seen".
//!
//! A sequencing fault it answers (decision 14.172 as amended:
//! `ANGZARR_REASON_POSITION_MOVED`, `_DISCONTINUOUS`, `_CONFLICT`) is the
//! store's own fault of that kind ([`StoreError::PositionMoved`],
//! [`StoreError::Discontinuous`], [`StoreError::Conflict`]), so the bus
//! handles it as it handles its own: never a failure to answer.

use std::sync::Arc;

use angzarr_bus::event_hub::{self, StreamKey, WaitingStream};
use angzarr_bus::Positions;
use angzarr_ports::{
    Arg, BoxFuture, Cause, Mark, Position, PositionKey, Store, StoreError, StreamRef, Write,
};
use angzarr_proto::v1::{reason_args, AngzarrReason, Cover, Sequence};
use angzarr_router::cpb::{self, ProjectorService};
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;

use coded_diagnostic::Report;

use super::error::KernelError;
use super::hatch::Projector;

/// The next sequence a self-positioned projector `name` is owed on `stream`,
/// as `keeper` answers asked under the store's identity `store` (decision
/// 14.172, for owner review: a projector asked under another identity than
/// the one it stamped clears itself first): one past the last sequence it
/// applied, 0 for a stream it has never seen. Its failure is
/// [`KernelError::PositionUnanswered`]; one that has no `Positions` is a bug
/// naming the call ([`silent`]).
pub(crate) async fn next_of(
    name: &str,
    (keeper, store): (&dyn ProjectorService, Option<angzarr_proto::uuid::Uuid>),
    stream: &Cover,
) -> Result<u64, KernelError> {
    let request = cpb::PositionsRequest {
        streams: vec![stream.clone()],
        store: store.map(|id| stamp(&id)),
    };
    match keeper.positions(&request, Deadline::NONE).await {
        Ok(answered) => Ok(next_in(&answered.positions, stream)),
        Err(error) => Err(match sequencing(name, Some(stream), &error) {
            Some(fault) => KernelError::Store(fault),
            None => silent(name, error, cpb::projector_service_calls::POSITIONS),
        }),
    }
}

/// The store's identity as a position ask carries it.
pub(crate) fn stamp(id: &angzarr_proto::uuid::Uuid) -> angzarr_proto::v1::Uuid {
    angzarr_proto::v1::Uuid::from_bytes(*id.as_bytes())
}

/// The next sequence `positions` answer for `stream`: one past its last
/// applied sequence, 0 where none is answered.
fn next_in(positions: &[cpb::StreamPosition], stream: &Cover) -> u64 {
    let ours =
        |held: &&cpb::StreamPosition| (held.stream.as_ref()).is_some_and(|s| key(s) == key(stream));
    (positions.iter().find(ours))
        .and_then(|held| held.sequence.as_ref())
        .map_or(0, |sequence| sequence.sequence + 1)
}

/// `error`, `name`'s answer to `call`, one about its position: the bug it
/// is where a projector declared to keep its position has no such call,
/// which no retry adds; else [`unanswered`].
pub(crate) fn silent(name: &str, error: CodedError, call: &str) -> KernelError {
    match error.is_missing(call) {
        true => KernelError::Router(error.of_required(call)),
        false => unanswered(name, &error),
    }
}

/// `name`'s failure to say where it is, `error` its own: a projector's,
/// or an ingester's (decision 14.173, the same key).
pub(crate) fn unanswered(name: &str, error: &CodedError) -> KernelError {
    KernelError::PositionUnanswered {
        projector: name.to_string(),
        cause: Report::of(&KernelError::Router(error.clone())),
    }
}

/// A self-positioned projector's positions, as a bus's tracker reads them
/// ([`Positions`]): its marks are what it lists (`ListPositions`, every
/// page), one stream's what it answers asked for that stream
/// (`Positions`), each one past the last sequence it applied, asked under
/// the store's identity it was given ([`KeptPositions::under`]); a mark
/// recorded is the projector told to move past the event
/// (`ProjectorService.Advance`), which, at or past it already, changes
/// nothing; and it is never atomic with outputs, so a projector's alone.
/// Nothing is held between reads.
pub struct KeptPositions {
    projector: Projector,
    store: Option<angzarr_proto::uuid::Uuid>,
}

impl KeptPositions {
    /// The positions `projector` keeps; `None` if it keeps none
    /// ([`Projector::keeping_position`]). Asked under no
    /// store's identity until told ([`KeptPositions::under`]).
    pub fn of(projector: Projector) -> Option<KeptPositions> {
        projector.keeper()?;
        Some(KeptPositions {
            projector,
            store: None,
        })
    }

    /// Asked under `store`, the store's identity.
    pub fn under(self, store: Option<angzarr_proto::uuid::Uuid>) -> KeptPositions {
        KeptPositions { store, ..self }
    }

    /// One past the last sequence the projector applied on `stream`, as it
    /// answers asked for that stream alone; 0 for one it never saw.
    async fn one(&self, stream: &Cover) -> Result<u64, StoreError> {
        let Some(keeper) = self.projector.keeper() else {
            return Ok(0);
        };
        let request = cpb::PositionsRequest {
            streams: vec![stream.clone()],
            store: self.store.as_ref().map(stamp),
        };
        match keeper.positions(&request, Deadline::NONE).await {
            Ok(answered) => Ok(next_in(&answered.positions, stream)),
            Err(error) => Err(faulted(self.projector.name(), Some(stream), &error)),
        }
    }

    /// The projector told to move past the event before `moved.1` on
    /// `stream`, from `moved.0`, the mark the runtime read
    /// (`ProjectorService.Advance`, decision 14.172 as amended): what a
    /// handler that did not handle the event (a letter deleted) is
    /// recorded by. A move to 0 forgets nothing it holds: nothing is asked.
    async fn advanced(&self, stream: &Cover, (from, to): (u64, u64)) -> Result<(), StoreError> {
        let (Some(keeper), Some(past)) = (self.projector.keeper(), to.checked_sub(1)) else {
            return Ok(());
        };
        let request = cpb::AdvanceRequest {
            stream: Some(stream.clone()),
            past: Some(Sequence::at(past)),
            held: from.checked_sub(1).map(Sequence::at),
            store: self.store.as_ref().map(stamp),
        };
        match keeper.advance(&request, Deadline::NONE).await {
            Ok(_) => Ok(()),
            Err(error) => Err(faulted(self.projector.name(), Some(stream), &error)),
        }
    }

    /// Every position the projector lists, page after page, as marks.
    async fn listed(&self) -> Result<Vec<(Cover, u64)>, StoreError> {
        let Some(keeper) = self.projector.keeper() else {
            return Ok(Vec::new());
        };
        let mut marks = Vec::new();
        let mut page_token = String::new();
        loop {
            let request = cpb::ListPositionsRequest {
                page_token,
                store: self.store.as_ref().map(stamp),
                ..Default::default()
            };
            let page = keeper.list_positions(&request, Deadline::NONE).await;
            let page = page.map_err(|error| faulted(self.projector.name(), None, &error))?;
            marks.extend((page.positions.into_iter()).filter_map(as_mark));
            if page.next_page_token.is_empty() {
                return Ok(marks);
            }
            page_token = page.next_page_token;
        }
    }
}

/// Where the hub finds a self-positioned projector: its position is what it
/// answers, and what it waits on is a row of `store`'s under its name, which
/// says nothing of a position (its `next` is 0). So the two move in two
/// writes: a crash between them leaves a mark, and the next start asks the
/// projector once and finds nothing owed.
pub(crate) struct OwnPositions<S> {
    kept: KeptPositions,
    store: Arc<S>,
}

impl<S: Store> OwnPositions<S> {
    pub(crate) fn new(kept: KeptPositions, store: Arc<S>) -> OwnPositions<S> {
        OwnPositions { kept, store }
    }

    /// The projector's positions, asked under the store's identity as it is
    /// now.
    async fn asked(&self) -> Result<KeptPositions, StoreError> {
        let kept = KeptPositions {
            projector: self.kept.projector.clone(),
            store: self.store.identity().await?,
        };
        Ok(kept)
    }

    async fn row(&self, stream: StreamRef<'_>) -> Result<Position, StoreError> {
        let handler = self.kept.projector.name();
        self.store.position(PositionKey { handler, stream }).await
    }

    /// The projector moved to `mark`'s next, if that is past what it
    /// expects, and its row made to say what `mark` says.
    async fn saved(&self, mark: &Mark<'_>) -> Result<(), StoreError> {
        if mark.next > mark.expected {
            let moved = (mark.expected, mark.next);
            let kept = self.asked().await?;
            kept.advanced(&mark.stream.to_cover(), moved).await?;
        }
        let row = self.row(mark.stream).await?;
        if row.waiting == mark.waiting {
            return Ok(());
        }
        let marks = [Mark {
            stream: mark.stream,
            expected: row.next,
            next: 0,
            waiting: mark.waiting.clone(),
        }];
        let write = Write::marks(self.kept.projector.name(), &marks);
        self.store.write(write).await.map(drop)
    }
}

impl<S: Store + 'static> event_hub::Positions for OwnPositions<S> {
    fn position<'a>(
        &'a self,
        stream: &'a StreamKey,
    ) -> BoxFuture<'a, Result<Position, StoreError>> {
        Box::pin(async move {
            Ok(Position {
                next: self.asked().await?.one(stream.cover()).await?,
                waiting: self.row(stream.at()).await?.waiting,
            })
        })
    }

    fn waiting(&self) -> BoxFuture<'_, Result<Vec<WaitingStream>, StoreError>> {
        Box::pin(async move {
            let rows = self.store.waiting(self.kept.projector.name()).await?;
            let kept = self.asked().await?;
            let mut waiting = Vec::with_capacity(rows.len());
            for (stream, row, letters) in rows {
                waiting.push(WaitingStream {
                    position: Position {
                        next: kept.one(&stream).await?,
                        ..row
                    },
                    stream: StreamKey::try_from(&stream)?,
                    parked: !letters.is_empty(),
                });
            }
            Ok(waiting)
        })
    }

    fn save<'a>(&'a self, marks: &'a [Mark<'a>]) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            for mark in marks {
                self.saved(mark).await?;
            }
            Ok(())
        })
    }
}

/// A listed position as a mark: its stream, one past its sequence; none
/// for an entry naming no stream or no sequence (never seen).
fn as_mark(held: cpb::StreamPosition) -> Option<(Cover, u64)> {
    Some((held.stream?, held.sequence?.sequence + 1))
}

/// `error`, projector `name`'s answer to an ask about `stream` (none for a
/// listing, which names its stream in the fault's `stream` arg), as a
/// tracker reports it: a sequencing fault as the store's own of that kind
/// ([`sequencing`]); any other as [`unlisted`].
pub(crate) fn faulted(name: &str, stream: Option<&Cover>, error: &CodedError) -> StoreError {
    sequencing(name, stream, error).unwrap_or_else(|| unlisted(error))
}

/// `error` as the store's own fault of its kind, if it is one of the
/// sequencing faults a self-positioned projector reports (decision 14.172
/// as amended): `ANGZARR_REASON_POSITION_MOVED` a
/// [`StoreError::PositionMoved`] of `name`'s, `_DISCONTINUOUS` a
/// [`StoreError::Discontinuous`], `_CONFLICT` a [`StoreError::Conflict`],
/// each on `stream` (else the one its `stream` arg names), its args the
/// next sequences. `None` for any other error, or one whose args do not
/// say where.
fn sequencing(name: &str, stream: Option<&Cover>, error: &CodedError) -> Option<StoreError> {
    let reason = AngzarrReason::from_str_name(&error.key)?;
    let arg = |arg: &str| error.args.get(arg)?.parse::<u64>().ok();
    let stream = match stream {
        Some(stream) => stream.clone(),
        None => named(error.args.get(reason_args::STREAM)?)?,
    };
    let expected = arg(reason_args::EXPECTED)?;
    Some(match reason {
        AngzarrReason::PositionMoved => {
            StoreError::position_moved(name, stream, expected, arg(reason_args::ACTUAL)?)
        }
        AngzarrReason::PositionDiscontinuous => {
            StoreError::discontinuous(stream, expected, arg(reason_args::FOUND)?)
        }
        AngzarrReason::PositionConflict => {
            StoreError::conflict(stream, expected, arg(reason_args::ACTUAL)?)
        }
        _ => return None,
    })
}

/// Whether `error` is one of the sequencing faults a self-positioned
/// handler answers (decision 14.172 as amended, and an ingester's,
/// decision 14.173): its position is not where the runtime read it.
pub(crate) fn is_sequencing(error: &CodedError) -> bool {
    matches!(
        AngzarrReason::from_str_name(&error.key),
        Some(
            AngzarrReason::PositionMoved
                | AngzarrReason::PositionDiscontinuous
                | AngzarrReason::PositionConflict
        )
    )
}

/// The stream `text` names as an error writes it (`aggregate/root`, then
/// `@edition` outside the main timeline); `None` if it names none.
fn named(text: &str) -> Option<Cover> {
    let (stream, edition) = match text.split_once('@') {
        Some((stream, edition)) => (stream, Some(edition.to_string())),
        None => (text, None),
    };
    let (aggregate, root) = stream.rsplit_once('/')?;
    Some(Cover {
        aggregate: aggregate.to_string(),
        root: Some(root.parse().ok()?),
        edition,
    })
}

/// The call `error` says a projector declared to keep its position does not
/// have; none for any other error.
pub(crate) fn call_missing(error: &CodedError) -> Option<PositionCallMissing> {
    let call = error.missing_call()?.to_string();
    Some(PositionCallMissing { call })
}

/// The code of [`PositionCallMissing`].
const CALL_MISSING: &str = coded_diagnostic::code!("position-call-missing");

/// A projector declared to keep its own position does not implement `call`,
/// one about it: its bug, mended by writing the call or by letting the
/// runtime keep its position.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct PositionCallMissing {
    pub(crate) call: String,
}

impl std::fmt::Display for PositionCallMissing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for PositionCallMissing {}

impl coded_diagnostic::Diagnostic for PositionCallMissing {
    fn code(&self) -> &str {
        CALL_MISSING
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        vec![("call", self.call.as_str().into())]
    }
}

/// A projector's failure to list or answer its positions that is no
/// sequencing fault, as a tracker reports one: a
/// transient store failure (its tracker could not answer, so the serve
/// reads its marks again), its cause [`PositionsUnlisted`], or
/// [`PositionCallMissing`] for one without the call: a tracker answers a
/// store's errors alone, so what says it is a bug is the cause.
fn unlisted(error: &CodedError) -> StoreError {
    if let Some(missing) = call_missing(error) {
        let call = ("call", Arg::Str(missing.call));
        return StoreError::transient(Cause::new(CALL_MISSING, [call]));
    }
    let code = ("code", Arg::Str(error.key.clone()));
    StoreError::transient(Cause::new(UNLISTED, [code]))
}

/// The bug `error` tells of, if it is that a projector has no call about the
/// position it declared to keep ([`PositionCallMissing`]): INTERNAL, naming
/// the call.
pub(crate) fn missing_of(error: &StoreError) -> Option<CodedError> {
    let StoreError::Unavailable { cause, .. } = error.first() else {
        return None;
    };
    let named = |(name, arg): &(&str, Arg)| match arg {
        Arg::Str(call) if *name == "call" => Some(CodedError::missing(call).of_required(call)),
        _ => None,
    };
    let missing = cause.code == CALL_MISSING;
    cause.args.iter().find_map(named).filter(|_| missing)
}

/// The code of [`PositionsUnlisted`].
const UNLISTED: &str = coded_diagnostic::code!("positions-unlisted");

/// A self-positioned projector could not list its positions, or answer a
/// stream's: `code` its own failure's code. What a [`KeptPositions`] reports as its store failure's
/// cause.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct PositionsUnlisted {
    pub(crate) code: String,
}

impl std::fmt::Display for PositionsUnlisted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for PositionsUnlisted {}

impl coded_diagnostic::Diagnostic for PositionsUnlisted {
    fn code(&self) -> &str {
        UNLISTED
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        vec![("code", self.code.as_str().into())]
    }
}

impl Positions for KeptPositions {
    fn atomic_with_outputs(&self) -> bool {
        false
    }

    /// It commits its position with its view: after it answers an event
    /// handled, the bus reads it back, and records nothing.
    fn self_recorded(&self) -> bool {
        true
    }

    fn record<'a>(
        &'a self,
        _name: &'a str,
        stream: &'a Cover,
        moved: (u64, u64),
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(self.advanced(stream, moved))
    }

    fn marks<'a>(&'a self, _name: &'a str) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>> {
        Box::pin(self.listed())
    }

    fn mark<'a>(
        &'a self,
        _name: &'a str,
        stream: &'a Cover,
    ) -> BoxFuture<'a, Result<u64, StoreError>> {
        Box::pin(self.one(stream))
    }
}

/// `subscription` as a bus serves it: a projector's that keeps its own
/// position tracked by [`KeptPositions`] over it, asked under `store`, the
/// store's identity, whatever tracker it named; any other unchanged.
pub(crate) fn tracked<Q>(
    subscription: angzarr_bus::Subscription<Projector, Q>,
    store: Option<angzarr_proto::uuid::Uuid>,
) -> angzarr_bus::Subscription<Projector, Q> {
    let kept = match subscription.handler() {
        angzarr_bus::Handler::Projector { projector, .. } => KeptPositions::of(projector.clone()),
        angzarr_bus::Handler::Policy(_) => None,
    };
    match kept {
        Some(positions) => subscription.positions(Arc::new(positions.under(store))),
        None => subscription,
    }
}

/// A stream as an answer names it: its aggregate, root and edition (main's
/// `None`).
fn key(cover: &Cover) -> (&str, &[u8], Option<&str>) {
    let root = cover.root.as_ref().map(|root| root.value.as_ref());
    (
        &cover.aggregate,
        root.unwrap_or_default(),
        cover.edition.as_deref(),
    )
}

#[cfg(test)]
#[path = "kept.test.rs"]
pub(crate) mod tests;
