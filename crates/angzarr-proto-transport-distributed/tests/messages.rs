//! The distributed transport's messages (decision 14.64), as the spec shapes
//! them: its envelopes wrap core's messages unchanged; one result per
//! command RPC, a business answer accepted or refused (decisions 14.105 and
//! 14.124), and accepted only for a fact (decision 14.121); plain DLQ admin
//! results
//! (decision 14.106); minimal envelopes and a transport's own dead-letter
//! why (decision 14.107); the official CloudEvents format (decision
//! 14.108). Field numbers are contiguous from 1 (decision 14.100).

use angzarr_proto::v1::{
    angzarr_dead_letter, AngzarrDeadLetter, CommandBook, Cover, DeliveryOutcome, Diagnostic,
    EditionSummary, EventBook, EventRef, Projection, ReferenceBook, Sequence, Uuid,
};
use angzarr_proto_transport_distributed::cloudevents::v1::{cloud_event, CloudEvent};
use angzarr_proto_transport_distributed::sererr::v1::CapturedError;
use angzarr_proto_transport_distributed::v1::{
    addressed, bus_envelope, command_result, command_sync_result, delete_dead_letter_response,
    subscribe_request, Accepted, AcceptedSync, Addressed, AggregateFrom, BusEnvelope, ClaimCheck,
    CloudEventsResponse, CommandResult, CommandSyncResult, CorrelationFrom, CorrelationQuery,
    DeadLetterEnvelope, DeadLetterRemoved, DeleteDeadLetterResponse, EndEditionRequest,
    ExecuteResponse, ForkStreamRequest, HandleSyncRequest, ListEditionsResponse,
    ListStreamsRequest, OneEdition, PayloadReference, PayloadRetrievalFailed, RecordSyncRequest,
    StoredDeadLetter, StreamCursor, StreamFrom, SubscribeRequest,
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

fn stream(edition: &str) -> Cover {
    Cover {
        aggregate: "lists".into(),
        root: Some(uuid(0xab)),
        edition: Some(edition.into()),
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
        StoredDeadLetter::full_name(),
        "io.angzarr.transport.distributed.v1.StoredDeadLetter"
    );
    assert_eq!(CapturedError::full_name(), "sererr.v1.CapturedError");
    assert_eq!(CloudEvent::full_name(), "io.cloudevents.v1.CloudEvent");
}

/// Decisions 14.105, 14.121 and 14.124: a command's answer is accepted with
/// its events and delivery, or refused with its typed refusal (an OK body,
/// never a status); a fact's is accepted only; a sync answer adds the
/// projections it waited for.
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
        };
        round_trip(&result);
        assert_eq!(tags(&result), [tag]);
    }
    let sync = AcceptedSync {
        events: Some(EventBook::default()),
        delivery: DeliveryOutcome::Applied as i32,
        projections: vec![Projection {
            cover: Some(stream("what-if")),
            projector: "draw-history".into(),
            next_sequence: Some(Sequence::at(3)),
            projection: None,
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
        };
        round_trip(&result);
        assert_eq!(tags(&result), [tag]);
    }
    // HandleSync and RecordSync name the projectors they wait for
    // (decision 14.107).
    let request = HandleSyncRequest {
        command: Some(CommandBook::default()),
        projectors: vec!["draw-history".into()],
    };
    round_trip(&request);
    assert_eq!(tags(&request), [ld(1), ld(2)]);
    let request = RecordSyncRequest {
        fact: Some(ReferenceBook::default()),
        projectors: vec!["draw-history".into()],
    };
    round_trip(&request);
    assert_eq!(tags(&request), [ld(1), ld(2)]);
}

/// Decision 14.119: a policy's coordinator answers each output in its own
/// book, a command's CommandBook or a fact's ReferenceBook.
#[test]
fn a_policys_outputs_are_addressed_command_or_fact_books() {
    let command = Addressed {
        book: Some(addressed::Book::Command(CommandBook::default())),
    };
    let fact = Addressed {
        book: Some(addressed::Book::Fact(ReferenceBook::default())),
    };
    assert_eq!(command.encode_to_vec(), [ld(1), 0]);
    assert_eq!(fact.encode_to_vec(), [ld(2), 0]);
    round_trip(&ExecuteResponse {
        outputs: vec![command, fact],
    });
}

#[test]
fn a_dead_letter_envelope_is_the_core_entry_and_its_stack_trace() {
    let reference = PayloadReference {
        uri: "s3://payloads/abc.bin".into(),
        content_hash: vec![7; 32].into(),
        original_size: 1 << 20,
        stored_at: None,
    };
    let why = PayloadRetrievalFailed {
        reference: Some(reference),
        failure: Some(diagnostic("DISTRIBUTED_REASON_PAYLOAD_UNAVAILABLE")),
    };
    round_trip(&why);
    let letter = AngzarrDeadLetter {
        payload: Some(angzarr_dead_letter::Payload::RejectedEvents(EventBook {
            cover: Some(stream("what-if")),
            ..Default::default()
        })),
        // A transport's own why rides core's why oneof, packed (decision
        // 14.107).
        why: Some(angzarr_dead_letter::Why::Transport(
            angzarr_proto::Any::from_msg(&why).unwrap(),
        )),
        source_component: "order-fulfilment".into(),
        ..Default::default()
    };
    let envelope = DeadLetterEnvelope {
        dead_letter: Some(letter.clone()),
        stack_trace: vec![CapturedError {
            r#type: "sqlx::Error::PoolTimedOut".into(),
            ..Default::default()
        }],
    };
    round_trip(&envelope);
    assert_eq!(tags(&envelope)[..1], [ld(1)]);
    assert_eq!(
        PayloadRetrievalFailed::type_url(),
        "/io.angzarr.transport.distributed.v1.PayloadRetrievalFailed"
    );
}

#[test]
fn a_bus_envelope_claim_checks_a_page_in_place_of_its_payload() {
    // A fact rides its own book, at 4 (decision 14.119).
    let fact = BusEnvelope {
        body: Some(bus_envelope::Body::Fact(ReferenceBook::default())),
        claim_checks: vec![],
    };
    assert_eq!(fact.encode_to_vec(), [ld(4), 0]);
    let envelope = BusEnvelope {
        body: Some(bus_envelope::Body::Command(CommandBook::default())),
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
    // The URI's scheme names the store: no storage-type field (14.107).
    let reference = PayloadReference {
        uri: "u".into(),
        ..PayloadReference::default()
    };
    assert_eq!(reference.encode_to_vec(), [ld(1), 1, b'u']);
}

#[test]
fn a_correlation_query_tells_main_from_an_empty_edition() {
    // Unset is main; a set "" is malformed, so the two encode apart.
    for edition in [None, Some(String::new()), Some("what-if".to_string())] {
        round_trip(&CorrelationQuery {
            correlation_id: Some(uuid(0xc0)),
            edition,
        });
    }
    assert_ne!(
        CorrelationQuery {
            correlation_id: Some(uuid(0xc0)),
            edition: None,
        }
        .encode_to_vec(),
        CorrelationQuery {
            correlation_id: Some(uuid(0xc0)),
            edition: Some(String::new()),
        }
        .encode_to_vec()
    );
}

#[test]
fn a_subscription_targets_a_stream_a_correlation_or_an_aggregate_and_resumes_per_stream() {
    // Decisions 14.105, 14.106 and 14.128: per-stream catch-up, an
    // inclusive start, no store-wide position; an aggregate target is the
    // broker-free fallback's (C1).
    let from = SubscribeRequest {
        target: Some(subscribe_request::Target::Stream(StreamFrom {
            cover: Some(stream("what-if")),
            from_sequence: Some(Sequence::at(4)),
        })),
    };
    round_trip(&from);
    let correlation = SubscribeRequest {
        target: Some(subscribe_request::Target::Correlation(CorrelationFrom {
            correlation_id: Some(uuid(0xc0)),
            seen: vec![StreamCursor {
                cover: Some(stream("what-if")),
                next_sequence: Some(Sequence::at(7)),
            }],
            edition: Some("what-if".into()),
        })),
    };
    round_trip(&correlation);
    let aggregate = SubscribeRequest {
        target: Some(subscribe_request::Target::Aggregate(AggregateFrom {
            aggregate: "lists".into(),
            seen: vec![StreamCursor::default()],
            edition: None,
        })),
    };
    round_trip(&aggregate);
    assert_eq!(tags(&from), [ld(1)]);
    assert_eq!(tags(&correlation), [ld(2)]);
    assert_eq!(tags(&aggregate), [ld(3)]);
    assert_eq!(
        StreamCursor {
            cover: None,
            next_sequence: Some(Sequence::at(7))
        }
        .encode_to_vec(),
        [ld(2), 2, varint(1), 7]
    );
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

#[test]
fn fork_stream_states_its_fork_sequence() {
    let request = ForkStreamRequest {
        stream: Some(stream("what-if")),
        fork_sequence: Some(Sequence::at(5)),
        parent: None,
    };
    round_trip(&request);
    // Field 2, a Sequence.
    assert_eq!(
        ForkStreamRequest {
            stream: None,
            fork_sequence: Some(Sequence::at(3)),
            parent: None,
        }
        .encode_to_vec(),
        [ld(2), 2, varint(1), 3]
    );
    assert!(ForkStreamRequest::default().encode_to_vec().is_empty());
}

/// Decision 14.142: a stream forks from the edition named its parent, unset
/// being main; a set parent is sent even when empty, so the coordinator can
/// refuse it rather than read it as main.
#[test]
fn fork_stream_names_its_parent_edition_unset_being_main() {
    let from = ForkStreamRequest {
        stream: Some(stream("what-if-2")),
        fork_sequence: Some(Sequence::at(2)),
        parent: Some("what-if".into()),
    };
    round_trip(&from);
    assert_eq!(tags(&from), [ld(1), ld(2), ld(3)]);
    let empty = ForkStreamRequest {
        parent: Some(String::new()),
        ..ForkStreamRequest::default()
    };
    assert_eq!(empty.encode_to_vec(), [ld(3), 0]);
}

/// Decision 14.142: an aggregate subscription naming no edition covers
/// every edition, and one naming a `OneEdition` covers that one, its name
/// unset being main: the three are distinct on the wire.
#[test]
fn an_aggregate_subscription_tells_every_edition_from_main_and_from_one() {
    let every = AggregateFrom::default();
    let main = AggregateFrom {
        edition: Some(OneEdition { name: None }),
        ..AggregateFrom::default()
    };
    let one = AggregateFrom {
        edition: Some(OneEdition {
            name: Some("what-if".into()),
        }),
        ..AggregateFrom::default()
    };
    assert!(every.encode_to_vec().is_empty());
    assert_eq!(main.encode_to_vec(), [ld(3), 0]);
    round_trip(&one);
    assert_eq!(tags(&one), [ld(3)]);
    assert_eq!(tags(one.edition.as_ref().expect("one edition")), [ld(1)]);
}

#[test]
fn editions_are_listed_as_core_summaries_and_ended_by_name() {
    // Decision 14.129: an edition ends; nothing is deleted.
    let response = ListEditionsResponse {
        editions: vec![EditionSummary {
            name: "what-if".into(),
            forks: vec![EventRef {
                stream: Some(stream("what-if")),
                sequence: Some(Sequence::at(12)),
            }],
        }],
    };
    round_trip(&response);
    let request = EndEditionRequest {
        name: "what-if".into(),
    };
    assert_eq!(tags(&request), [ld(1)]);
    round_trip(&request);
}

#[test]
fn a_stored_dead_letter_mirrors_the_why_and_a_delete_answers_its_outcome() {
    let stored = StoredDeadLetter {
        id: 9,
        aggregate: "lists".into(),
        why: Some(
            angzarr_proto_transport_distributed::v1::stored_dead_letter::Why::Reason(diagnostic(
                "ANGZARR_REASON_HANDLER_UNAVAILABLE",
            )),
        ),
        ..StoredDeadLetter::default()
    };
    round_trip(&stored);
    let deleted = DeleteDeadLetterResponse {
        outcome: Some(delete_dead_letter_response::Outcome::Removed(
            DeadLetterRemoved {},
        )),
    };
    round_trip(&deleted);
    assert_eq!(deleted.encode_to_vec(), [ld(1), 0]);
}

#[test]
fn cloud_events_are_the_official_format() {
    let response = CloudEventsResponse {
        events: vec![CloudEvent {
            id: "lists/abab/3".into(),
            source: "angzarr/lists".into(),
            spec_version: "1.0".into(),
            r#type: "io.example.v1.ItemAdded".into(),
            attributes: Default::default(),
            data: Some(cloud_event::Data::TextData("{}".into())),
        }],
    };
    round_trip(&response);
}
