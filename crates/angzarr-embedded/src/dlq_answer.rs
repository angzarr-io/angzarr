//! What the dead-letter admin answers, as DlqAdminService's messages
//! (angzarr-project's `dlq_admin.proto`; `docs/design/admin.md` §3: the
//! internal admin API answers the spec's messages): a kept letter as a
//! `StoredDeadLetter`, a replay of it as a `DeadLetterReplay`. The store
//! keeps its own rows (`angzarr_ports::KeptLetter`, `Replay`); these are
//! how the admin hands them out.

use angzarr_ports::{DeadLetterAt, KeptLetter, LetterId, Replay, ReplayOutcome, ReplayWarning};
use angzarr_proto::v1::angzarr_dead_letter::Why;
use angzarr_proto_transport_distributed::v1::{
    dead_letter_replay, stored_dead_letter, DeadLetterEnvelope, DeadLetterReplay,
    ReplayOutcome as WireOutcome, ReplayWarning as WireWarning, StoredDeadLetter,
};
use prost::Message as _;

/// A kept letter as the admin answers it.
pub(crate) trait StoredDeadLetterExt {
    /// `kept` as GetDeadLetter answers it: its id; its stream (`aggregate`
    /// and `root`; neither for a letter about no stream) and where on it
    /// (`sequence`, unset for a letter about an input, which its payload's
    /// id places); its letter, mirrored and enveloped (`payload`, a
    /// DeadLetterEnvelope with no captured stack: the runtime keeps none);
    /// its replays, oldest first; and the stream it parks. `created_at` is
    /// unset: the store keeps no instant of its own for a letter.
    fn of_kept(kept: &KeptLetter) -> StoredDeadLetter;
}

impl StoredDeadLetterExt for StoredDeadLetter {
    fn of_kept(kept: &KeptLetter) -> StoredDeadLetter {
        let letter = &kept.letter.letter;
        let stream = &kept.letter.stream;
        let envelope = DeadLetterEnvelope {
            dead_letter: Some(letter.clone()),
            stack_trace: Vec::new(),
        };
        StoredDeadLetter {
            id: wire_id(kept.id),
            aggregate: stream.aggregate.clone(),
            root: stream_root(kept),
            sequence: match kept.letter.at {
                DeadLetterAt::Sequence(sequence) => Some(sequence),
                DeadLetterAt::Command(_) => None,
            },
            correlation_id: super::correlation_of(letter),
            payload: envelope.encode_to_vec().into(),
            why: letter.why.clone().map(|why| match why {
                Why::Refusal(refusal) => stored_dead_letter::Why::Refusal(refusal),
                Why::Reason(reason) => stored_dead_letter::Why::Reason(reason),
                Why::Transport(transport) => stored_dead_letter::Why::Transport(transport),
            }),
            source_component: letter.source_component.clone(),
            source_component_kind: letter.source_component_kind,
            occurred_at: letter.occurred_at,
            created_at: None,
            replays: kept
                .replays
                .iter()
                .map(DeadLetterReplay::of_replay)
                .collect(),
            parks: kept.parks.clone(),
        }
    }
}

/// The root of `kept`'s stream: none for a letter about no stream (kept at
/// `angzarr_ports::NO_ORIGIN`, whose aggregate is empty).
fn stream_root(kept: &KeptLetter) -> Option<angzarr_proto::v1::Uuid> {
    let stream = &kept.letter.stream;
    match stream.aggregate.is_empty() {
        true => None,
        false => stream.root.clone(),
    }
}

/// A replay as the admin answers it.
pub(crate) trait DeadLetterReplayExt {
    /// `replay` as recorded: its instants, its outcome, its why (a
    /// transport's own why kept in its arm), its warnings, its preview and
    /// the letter holding it (`held_by`, 0 when none does).
    fn of_replay(replay: &Replay) -> DeadLetterReplay;
}

impl DeadLetterReplayExt for DeadLetterReplay {
    fn of_replay(replay: &Replay) -> DeadLetterReplay {
        DeadLetterReplay {
            replayed_at: Some(replay.replayed_at),
            outcome: wire_outcome(replay.outcome) as i32,
            outcome_at: replay.outcome_at,
            why: replay.why.clone().map(|why| match why {
                Why::Refusal(refusal) => dead_letter_replay::Why::Refusal(refusal),
                Why::Reason(reason) => dead_letter_replay::Why::Reason(reason),
                Why::Transport(transport) => dead_letter_replay::Why::Transport(transport),
            }),
            warnings: (replay.warnings.iter())
                .map(|warning| match warning {
                    ReplayWarning::Resequenced => WireWarning::Resequenced as i32,
                })
                .collect(),
            preview: replay.preview.clone(),
            held_by: replay.held_by.map_or(0, wire_id),
        }
    }
}

/// `outcome` as the spec's enum names it.
fn wire_outcome(outcome: ReplayOutcome) -> WireOutcome {
    match outcome {
        ReplayOutcome::Pending => WireOutcome::Pending,
        ReplayOutcome::Applied => WireOutcome::Applied,
        ReplayOutcome::Duplicate => WireOutcome::Duplicate,
        ReplayOutcome::Failed => WireOutcome::Failed,
    }
}

/// A letter's id as the spec's `int64`: a store's ids are row numbers,
/// below 2^63 (SQLite's rowid is an `i64`).
fn wire_id(id: LetterId) -> i64 {
    id.0 as i64
}

#[cfg(test)]
#[path = "dlq_answer.test.rs"]
mod tests;
