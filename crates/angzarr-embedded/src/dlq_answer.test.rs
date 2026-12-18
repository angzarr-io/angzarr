//! The admin's answers as the spec's messages (dlq_admin.proto): a kept
//! letter as a StoredDeadLetter, a replay as a DeadLetterReplay.

use angzarr_ports::{
    DeadLetter, DeadLetterAt, KeptLetter, LetterId, Replay, ReplayOutcome, ReplayWarning, Uuid,
    NO_ORIGIN,
};
use angzarr_proto::v1::angzarr_dead_letter::{Payload, Why};
use angzarr_proto::v1::{AngzarrDeadLetter, ComponentKind, Cover, Diagnostic, EventBook};
use angzarr_proto::Any;
use angzarr_proto_transport_distributed::v1::{
    dead_letter_replay, stored_dead_letter, DeadLetterEnvelope, DeadLetterReplay,
    ReplayOutcome as WireOutcome, ReplayWarning as WireWarning, StoredDeadLetter,
};
use prost::Message as _;
use prost_types::Timestamp;

use super::{DeadLetterReplayExt as _, StoredDeadLetterExt as _};

fn at(seconds: i64) -> Timestamp {
    Timestamp { seconds, nanos: 0 }
}

fn stream(aggregate: &str, root: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(angzarr_proto::v1::Uuid {
            value: vec![root; 16].into(),
        }),
        edition: None,
    }
}

fn transport_why() -> Any {
    Any {
        type_url: "type.googleapis.com/io.angzarr.transport.distributed.v1.PayloadRetrievalFailed"
            .to_string(),
        value: vec![1, 2, 3].into(),
    }
}

/// A projector's letter on `wallet` 7, about the events from sequence 4,
/// its why a transport's.
fn letter_at(at_: DeadLetterAt) -> DeadLetter {
    DeadLetter {
        stream: stream("wallet", 7),
        at: at_,
        letter: AngzarrDeadLetter {
            payload: Some(Payload::RejectedEvents(EventBook::default())),
            why: Some(Why::Transport(transport_why())),
            retry_count: 2,
            occurred_at: Some(at(10)),
            source_component: "summary".to_string(),
            source_component_kind: ComponentKind::Projector as i32,
        },
    }
}

/// Why: StoredDeadLetter is what GetDeadLetter and ListDeadLetters answer
/// (decision 14.106, amended 2026-12-18): a letter must name the stream it
/// concerns (aggregate and root), the event on it (sequence) and the stream
/// it parks, or an operator cannot tell which stream a letter holds without
/// decoding its payload; and its payload is the envelope of the letter as
/// kept, its why mirrored arm for arm (a transport's included).
#[test]
fn a_kept_letter_answers_its_stream_its_place_its_park_and_its_envelope() {
    let letter = letter_at(DeadLetterAt::Sequence(4));
    let kept = KeptLetter {
        id: LetterId(12),
        letter: letter.clone(),
        replays: vec![Replay::decided(at(20), ReplayOutcome::Failed)],
        parks: Some(stream("wallet", 8)),
    };
    let stored = StoredDeadLetter::of_kept(&kept);
    assert_eq!(stored.id, 12);
    assert_eq!(stored.aggregate, "wallet");
    assert_eq!(stored.root, stream("wallet", 7).root, "the stream's root");
    assert_eq!(stored.sequence, Some(4), "the event it is about");
    assert_eq!(
        stored.parks,
        Some(stream("wallet", 8)),
        "the stream it parks"
    );
    assert_eq!(
        stored.why,
        Some(stored_dead_letter::Why::Transport(transport_why()))
    );
    assert_eq!(stored.source_component, "summary");
    assert_eq!(
        stored.source_component_kind,
        ComponentKind::Projector as i32
    );
    assert_eq!(stored.occurred_at, Some(at(10)));
    let envelope = DeadLetterEnvelope::decode(stored.payload).unwrap();
    assert_eq!(
        envelope.dead_letter,
        Some(letter.letter),
        "the letter whole"
    );
    assert_eq!(stored.replays.len(), 1);
    assert_eq!(stored.replays[0].outcome, WireOutcome::Failed as i32);
}

/// Why: a letter about an input to its stream is placed by the input's id
/// (in its payload), not by a sequence: a sequence 0 there would name the
/// stream's first event, which the letter is not about.
#[test]
fn a_letter_about_an_input_has_no_sequence_and_one_parking_nothing_no_park() {
    let kept = KeptLetter {
        id: LetterId(3),
        letter: letter_at(DeadLetterAt::Command(Uuid::from_bytes([5; 16]))),
        replays: Vec::new(),
        parks: None,
    };
    let stored = StoredDeadLetter::of_kept(&kept);
    assert_eq!(stored.sequence, None);
    assert_eq!(stored.parks, None);
    assert_eq!(stored.root, stream("wallet", 7).root);
}

/// Why: a letter kept at no origin (an undecodable outbox entry with no
/// trigger, decision 14.160) is about no stream: answering the no-origin
/// place's nil root would name a stream that does not exist.
#[test]
fn a_letter_about_no_stream_names_no_root() {
    let mut letter = letter_at(DeadLetterAt::Command(Uuid::from_bytes([5; 16])));
    letter.stream = NO_ORIGIN.to_cover();
    let kept = KeptLetter {
        id: LetterId(4),
        letter,
        replays: Vec::new(),
        parks: None,
    };
    let stored = StoredDeadLetter::of_kept(&kept);
    assert_eq!(stored.aggregate, "");
    assert_eq!(stored.root, None);
}

/// Why: DeadLetterReplay is what ReplayDeadLetter answers and what a
/// letter's replays are: every recorded part of a replay reaches the
/// operator, a transport's why in its own arm (the arm 14.106's amendment
/// adds; without it a failed replay whose letter raised a transport's why
/// again would answer no why at all), its warnings, preview and the letter
/// holding it.
#[test]
fn a_replay_answers_every_recorded_part_a_transport_why_in_its_arm() {
    let preview = Any {
        type_url: "type.googleapis.com/toy.Preview".to_string(),
        value: vec![9].into(),
    };
    let replay = Replay {
        replayed_at: at(30),
        outcome: ReplayOutcome::Pending,
        outcome_at: None,
        why: Some(Why::Transport(transport_why())),
        warnings: vec![ReplayWarning::Resequenced],
        preview: Some(preview.clone()),
        held_by: Some(LetterId(5)),
    };
    let wire = DeadLetterReplay::of_replay(&replay);
    assert_eq!(wire.replayed_at, Some(at(30)));
    assert_eq!(wire.outcome, WireOutcome::Pending as i32);
    assert_eq!(wire.outcome_at, None);
    assert_eq!(
        wire.why,
        Some(dead_letter_replay::Why::Transport(transport_why()))
    );
    assert_eq!(wire.warnings, [WireWarning::Resequenced as i32]);
    assert_eq!(wire.preview, Some(preview));
    assert_eq!(wire.held_by, 5);
}

/// Why: each outcome keeps its own name across the wire (a replay answered
/// APPLIED when it was DUPLICATE tells the operator the original never
/// landed), a reason and a refusal keep their arms, and a replay held by
/// nothing answers held_by 0.
#[test]
fn each_outcome_and_why_keeps_its_name() {
    let reason = Diagnostic {
        code: "toy-view-down".to_string(),
        ..Diagnostic::default()
    };
    for (outcome, wire) in [
        (ReplayOutcome::Pending, WireOutcome::Pending),
        (ReplayOutcome::Applied, WireOutcome::Applied),
        (ReplayOutcome::Duplicate, WireOutcome::Duplicate),
        (ReplayOutcome::Failed, WireOutcome::Failed),
    ] {
        let answered = DeadLetterReplay::of_replay(&Replay::decided(at(1), outcome));
        assert_eq!(answered.outcome, wire as i32, "{outcome:?}");
        assert_eq!(answered.held_by, 0);
        assert!(answered.warnings.is_empty());
    }
    let failed = Replay {
        why: Some(Why::Reason(reason.clone())),
        ..Replay::decided(at(1), ReplayOutcome::Failed)
    };
    assert_eq!(
        DeadLetterReplay::of_replay(&failed).why,
        Some(dead_letter_replay::Why::Reason(reason))
    );
    let refused = Replay {
        why: Some(Why::Refusal(transport_why())),
        ..Replay::decided(at(1), ReplayOutcome::Failed)
    };
    assert_eq!(
        DeadLetterReplay::of_replay(&refused).why,
        Some(dead_letter_replay::Why::Refusal(transport_why()))
    );
}
