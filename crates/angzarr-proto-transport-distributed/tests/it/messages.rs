//! The distributed transport's messages (decision 14.64), as the spec shapes
//! them: its envelopes wrap core's messages unchanged; one result per
//! command RPC, a business answer accepted or refused (decisions 14.105 and
//! 14.124), and accepted only for a fact (decision 14.121); how a letter that
//! was put back ended; minimal envelopes (decision 14.107). Field numbers are contiguous from 1 (decision 14.100).

use angzarr_proto::v1::{
    dead_letter_failure, handler_result, AlreadyHandled, CommandBook, Cover, DeadLetterFailure,
    DeliveryOutcome, Diagnostic, DiagnosticList, EventBook, HandlerResult, ReferenceBook, Uuid,
};
use angzarr_proto_transport_distributed::v1::{
    command_result, command_sync_result, replayed_dead_letter, subscribe_request, Accepted,
    AcceptedSync, AggregateFrom, BusEnvelope, ClaimCheck, CommandResult, CommandSyncResult,
    HandleSyncRequest, Handled, ListStreamsRequest, PayloadReference, RecordSyncRequest,
    ReplayedDeadLetter, StreamFrom, SubscribeRequest, Suspended,
};
use prost::{Message, Name};

fn round_trip<M: Message + Default + PartialEq + std::fmt::Debug>(m: &M) {
    assert_eq!(&M::decode(&*m.encode_to_vec()).expect("decodes"), m);
}

/// The tags of a message's top-level fields, in wire order (every value
/// here is length-delimited and under 128 bytes, or a one-byte varint).
fn tags<M: Message>(m: &M) -> Vec<u8> {
    let bytes = m.encode_to_vec();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        out.push(bytes[i]);
        i += if bytes[i] & 7 == 0 {
            2
        } else {
            2 + usize::from(bytes[i + 1])
        };
    }
    out
}

const fn ld(n: u8) -> u8 {
    (n << 3) | 2
}

const fn varint(n: u8) -> u8 {
    n << 3
}

fn uuid(byte: u8) -> Uuid {
    Uuid {
        value: vec![byte; 16].into(),
    }
}

fn stream() -> Cover {
    Cover {
        aggregate: "lists".into(),
        root: Some(uuid(0xab)),
        edition: None,
    }
}

fn diagnostic(code: &str) -> Diagnostic {
    Diagnostic {
        code: code.into(),
        ..Default::default()
    }
}

#[test]
fn the_messages_are_the_transports_by_name() {
    assert_eq!(
        CommandResult::type_url(),
        "/io.angzarr.transport.distributed.v1.CommandResult"
    );
    assert_eq!(
        SubscribeRequest::type_url(),
        "/io.angzarr.transport.distributed.v1.SubscribeRequest"
    );
    assert_eq!(
        ReplayedDeadLetter::full_name(),
        "io.angzarr.transport.distributed.v1.ReplayedDeadLetter"
    );
}

/// Decisions 14.105, 14.121 and 14.124: a command's answer is accepted with
/// its events and delivery, or refused with its typed refusal (an OK body,
/// never a status); a fact's is accepted only; a sync answer adds the
/// results it waited for.
#[test]
fn a_command_answers_accepted_or_refused_and_a_fact_accepted_only() {
    let accepted = Accepted {
        events: Some(EventBook::default()),
        delivery: DeliveryOutcome::Duplicate as i32,
    };
    round_trip(&accepted);
    assert_eq!(tags(&accepted), [ld(1), varint(2)]);
    let refusal = angzarr_proto::Any {
        type_url: "/draws.v1.DrawClosed".into(),
        value: Default::default(),
    };
    for (result, tag) in [
        (command_result::Answer::Accepted(accepted.clone()), ld(1)),
        (command_result::Answer::Refused(refusal.clone()), ld(2)),
    ] {
        let result = CommandResult {
            answer: Some(result),
            serialization: None,
        };
        round_trip(&result);
        assert_eq!(tags(&result), [tag]);
    }
    let sync = AcceptedSync {
        events: Some(EventBook::default()),
        delivery: DeliveryOutcome::Applied as i32,
        results: vec![HandlerResult {
            handler: "draw-history".into(),
            outcome: Some(handler_result::Outcome::AlreadyHandled(AlreadyHandled {})),
        }],
    };
    round_trip(&sync);
    assert_eq!(tags(&sync), [ld(1), varint(2), ld(3)]);
    for (result, tag) in [
        (command_sync_result::Answer::Accepted(sync), ld(1)),
        (command_sync_result::Answer::Refused(refusal), ld(2)),
    ] {
        let result = CommandSyncResult {
            answer: Some(result),
            serialization: None,
        };
        round_trip(&result);
        assert_eq!(tags(&result), [tag]);
    }
    // HandleSync and RecordSync name the handlers they wait for.
    let request = HandleSyncRequest {
        command: Some(CommandBook::default()),
        handlers: vec!["draw-history".into()],
    };
    round_trip(&request);
    assert_eq!(tags(&request), [ld(1), ld(2)]);
    let request = RecordSyncRequest {
        fact: Some(ReferenceBook::default()),
        handlers: vec!["draw-history".into()],
    };
    round_trip(&request);
    assert_eq!(tags(&request), [ld(1), ld(2)]);
}

#[test]
fn a_bus_envelope_claim_checks_a_page_in_place_of_its_payload() {
    let envelope = BusEnvelope {
        events: Some(EventBook::default()),
        claim_checks: vec![ClaimCheck {
            page: 0,
            reference: Some(PayloadReference {
                uri: "gs://bucket/abc.bin".into(),
                content_hash: vec![7; 32].into(),
                original_size: 1 << 20,
                stored_at: None,
            }),
        }],
    };
    round_trip(&envelope);
    assert_eq!(tags(&envelope), [ld(1), ld(2)]);
    // The URI's scheme names the store: no storage-type field (14.107).
    let reference = PayloadReference {
        uri: "u".into(),
        ..PayloadReference::default()
    };
    assert_eq!(reference.encode_to_vec(), [ld(1), 1, b'u']);
}

#[test]
fn a_subscription_targets_a_stream_or_an_aggregate_and_names_no_start() {
    // Decisions 14.105, 14.128 and 14.202: live only; an aggregate target
    // is the broker-free fallback's (C1).
    let from = SubscribeRequest {
        target: Some(subscribe_request::Target::Stream(StreamFrom {
            cover: Some(stream()),
        })),
    };
    round_trip(&from);
    let aggregate = SubscribeRequest {
        target: Some(subscribe_request::Target::Aggregate(AggregateFrom {
            aggregate: "lists".into(),
        })),
    };
    round_trip(&aggregate);
    assert_eq!(tags(&from), [ld(1)]);
    assert_eq!(tags(&aggregate), [ld(2)]);
}

/// Decision 14.128: ListStreams filters by aggregate, unset listing every
/// aggregate's streams.
#[test]
fn list_streams_takes_an_optional_aggregate() {
    let all = ListStreamsRequest { aggregate: None };
    assert!(all.encode_to_vec().is_empty());
    let lists = ListStreamsRequest {
        aggregate: Some("lists".into()),
    };
    round_trip(&lists);
    assert_eq!(tags(&lists), [ld(1)]);
}

/// A letter that is put back is handled, fails again with why, or was not
/// tried because its handler is suspended, so the caller can tell the three
/// apart without reading the queue again.
#[test]
fn a_replayed_letter_is_handled_failed_again_or_suspended() {
    let failure = DeadLetterFailure {
        at: None,
        why: Some(dead_letter_failure::Why::Reasons(DiagnosticList {
            items: vec![diagnostic("ORDER_GONE")],
        })),
    };
    for (outcome, tag) in [
        (replayed_dead_letter::Outcome::Handled(Handled {}), ld(2)),
        (replayed_dead_letter::Outcome::FailedAgain(failure), ld(3)),
        (
            replayed_dead_letter::Outcome::Suspended(Suspended {}),
            ld(4),
        ),
    ] {
        let replayed = ReplayedDeadLetter {
            id: 9,
            outcome: Some(outcome),
        };
        round_trip(&replayed);
        assert_eq!(tags(&replayed), [varint(1), tag]);
    }
}
