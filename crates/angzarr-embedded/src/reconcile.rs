//! A replay a crash interrupted, settled from the projector's own position
//! (decision 14.172; projectors.md §7, "Park marks and letters").
//!
//! A replay to a projector that keeps its own position is two commits: the
//! projector's (its view and its position) and the runtime's (the replay's
//! record, which takes the letter out of its park mark). A crash between
//! them leaves a letter that still parks its stream, no replay of it
//! landed, though the projector holds its events. Left so, it kept its
//! projector DEGRADED for good, and a replay of it asked again found it
//! below the projector's position and resequenced it.
//!
//! The next ask settles it: when the letters are read for readiness
//! ([`Kernel::settle_replays`]) or a replay of it is asked
//! ([`Kernel::replay_dead_letter`]), the projector is asked its position,
//! and a letter whose events are all at or below it is recorded APPLIED,
//! its park released, nothing handed. Only a letter that parks its stream
//! is settled so: under PARK (or HALT) nothing but a replay moves a
//! self-positioned projector past the event its letter holds, except a
//! delete, which tells it to move past (`ProjectorService.Advance`) before
//! it removes the letter. A crash inside a delete is settled the same way,
//! recorded APPLIED rather than removed. A SKIP letter parks nothing: the
//! projector was moved past its event without applying it, and is never
//! settled.
//!
//! A settle and a replay of the same letter, or two settles, can each
//! read it unreplayed: each records its replay unless one has landed, in
//! the one commit (`DeadLetterStore::record_unlanded_replay`), so the
//! letter lands once. A replay that finds the letter landed is recorded
//! DUPLICATE, as a second replay is, and releases nothing.

use angzarr_ports::{Against, DeadLetterAt, KeptLetter, LetterId, ReplayOutcome, Unlanded};

use super::*;

impl Kernel<'_> {
    /// Projector `handler`'s letters a crash left unsettled
    /// (`Kernel::applied_before`) recorded APPLIED, each released as a
    /// landed replay releases its letter; the ids settled. One a replay
    /// of which landed since it was read is not settled again
    /// (`DeadLetterStore::record_unlanded_replay`). Nothing is
    /// read for a handler that keeps no position of its own (its position
    /// moves in the write that records the replay). Its failure (the
    /// store's, or the projector's to answer where it is) is logged, the
    /// letters left as they are, and returned.
    pub async fn settle_replays<
        S: Store
            + Outbox
            + DeadLetterStore
            + ListStreams
            + Processed
            + angzarr_ports::Changes
            + angzarr_ports::FeedCursors,
    >(
        &self,
        store: &S,
        handler: &str,
        sampled: &Sampled,
    ) -> Result<Vec<LetterId>, StoreError> {
        let settled = self.settling(store, handler, sampled).await;
        if let Err(failure) = &settled {
            crate::log::replays_unsettled(handler, failure);
        }
        settled
    }

    /// [`Kernel::settle_replays`], its failure unlogged.
    async fn settling<
        S: Store
            + Outbox
            + DeadLetterStore
            + ListStreams
            + Processed
            + angzarr_ports::Changes
            + angzarr_ports::FeedCursors,
    >(
        &self,
        store: &S,
        handler: &str,
        sampled: &Sampled,
    ) -> Result<Vec<LetterId>, StoreError> {
        if self.kept(handler).is_none() {
            return Ok(Vec::new());
        }
        let mut settled = Vec::new();
        for kept in parking(store, handler).await? {
            if !self.applied_before(store, &kept).await? {
                continue;
            }
            // A replay of it landing since it was read (one asked, or
            // another settle) settled it: recorded unless one landed.
            let replay = landed(ReplayOutcome::Applied, sampled);
            let recorded = store.record_unlanded_replay(kept.id, &replay).await?;
            if recorded != Unlanded::Recorded {
                continue;
            }
            let stream = kept.parks.as_ref().unwrap_or(&kept.letter.stream);
            let _released = self.released(store, handler, stream, sampled).await;
            settled.push(kept.id);
        }
        Ok(settled)
    }

    /// Whether `kept` is a letter a self-positioned projector applied
    /// before a crash lost its replay's record: of events it failed on as
    /// their receiver, still parking its stream, no replay of it landed,
    /// and the projector, asked under the store's identity, at or past
    /// its last event.
    pub(super) async fn applied_before<S: Store>(
        &self,
        store: &S,
        kept: &KeptLetter,
    ) -> Result<bool, StoreError> {
        let letter = &kept.letter;
        let handler = letter.letter.source_component.as_str();
        let receiver = letter.letter.counts_against() == Some(Against::Receiver(handler));
        let unsettled = kept.parks.is_some() && !kept.replayed() && receiver;
        let (DeadLetterAt::Sequence(first), Some(Payload::RejectedEvents(book)), true) =
            (letter.at, &letter.letter.payload, unsettled)
        else {
            return Ok(false);
        };
        let Some(kept_by) = self.kept(handler) else {
            return Ok(false);
        };
        let past = book.pages.last().map_or(first, EventPage::plain_sequence) + 1;
        let identity = store.identity().await?;
        let next = kept_by
            .under(identity)
            .mark(handler, &letter.stream)
            .await?;
        Ok(next >= past)
    }
}

/// `handler`'s letters that park a stream and no replay of which landed.
async fn parking<S: DeadLetterStore>(
    store: &S,
    handler: &str,
) -> Result<Vec<KeptLetter>, StoreError> {
    const PAGE: usize = 256;
    let mut parking = Vec::new();
    let mut after = None;
    loop {
        let page = store.kept_letters(after, PAGE).await?;
        after = page.last().map(|kept| kept.id);
        let ended = page.len() < PAGE;
        parking.extend(page.into_iter().filter(|kept| {
            kept.letter.letter.source_component == handler
                && kept.parks.is_some()
                && !kept.replayed()
        }));
        if ended {
            return Ok(parking);
        }
    }
}

#[cfg(test)]
#[path = "reconcile.test.rs"]
mod tests;
