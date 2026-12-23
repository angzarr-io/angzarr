//! The context a handler is handed ([`command_context`], [`fact_context`]),
//! read from the request alone: the full context, read-only (decision 46,
//! Q1).

use super::*;

fn uuid(byte: u8) -> pb::Uuid {
    pb::Uuid {
        value: vec![byte; 16].into(),
    }
}

fn cover() -> pb::Cover {
    pb::Cover {
        aggregate: "order".to_string(),
        root: Some(uuid(9)),
        edition: Some("what-if".to_string()),
    }
}

fn origin() -> pb::FactOrigin {
    pb::FactOrigin {
        external_id: "pi_1".to_string(),
        description: "Stripe".to_string(),
    }
}

fn produced() -> pb::Produced {
    pb::Produced {
        causation: Some(pb::EventRef {
            stream: Some(cover()),
            sequence: Some(pb::Sequence {
                sequence: 3,
                sub: 1,
                sub_count: None,
            }),
        }),
        component: "order-fulfillment".to_string(),
        depth: 2,
    }
}

fn client(expected: Option<u64>) -> pb::command_page::Provenance {
    pb::command_page::Provenance::Client(pb::ClientProvenance {
        handling: Some(pb::Handling {
            expected_sequence: expected.map(pb::Sequence::at),
        }),
    })
}

fn request(provenance: Option<pb::command_page::Provenance>) -> cpb::HandleRequest {
    cpb::HandleRequest {
        command: Some(pb::CommandBook {
            cover: Some(cover()),
            page: Some(pb::CommandPage {
                payload: None,
                provenance,
                command_id: Some(uuid(1)),
                correlation_id: Some(uuid(2)),
                expected_sequence: None,
            }),
        }),
        ..Default::default()
    }
}

fn record(provenance: Option<pb::fact_page::Provenance>) -> cpb::RecordRequest {
    cpb::RecordRequest {
        fact: Some(pb::ReferenceBook {
            cover: Some(cover()),
            page: Some(pb::FactPage {
                payload: None,
                provenance,
                fact_id: Some(uuid(3)),
                correlation_id: Some(uuid(2)),
            }),
        }),
        ..Default::default()
    }
}

// Decision 14.37 (C-0671): the input's acceptance time, stamped by the
// coordinator or the angzarr-embedded kernel, reaches the handler as
// delivered, for a command and a fact alike, so business code reads no
// clock of its own.
#[test]
fn the_context_carries_when_the_input_was_accepted() {
    let accepted = prost_types::Timestamp {
        seconds: 1_793_188_800,
        nanos: 5,
    };
    let req = cpb::HandleRequest {
        recorded_at: Some(accepted),
        ..Default::default()
    };
    assert_eq!(command_context(&req).recorded_at, Some(accepted));
    assert_eq!(
        command_context(&cpb::HandleRequest::default()).recorded_at,
        None
    );
    let fact = cpb::RecordRequest {
        recorded_at: Some(accepted),
        ..Default::default()
    };
    assert_eq!(fact_context(&fact).recorded_at, Some(accepted));
}

// The command's identity, cover and provenance, as delivered (decision
// 14.119): a client's Handling as the client sent it (the coordinator
// never stamps it), or a produced command's cause.
#[test]
fn a_commands_context_is_its_identity_cover_and_provenance() {
    let ctx = command_context(&request(Some(client(Some(4)))));
    assert_eq!(ctx.cover, Some(cover()));
    assert_eq!(ctx.input_id, Some(uuid(1)));
    assert_eq!(ctx.correlation_id, Some(uuid(2)));
    assert_eq!(
        ctx.arm,
        InputArm::Command {
            provenance: Some(client(Some(4)))
        }
    );
    let produced_arm = pb::command_page::Provenance::Produced(produced());
    assert_eq!(
        command_context(&request(Some(produced_arm.clone()))).arm,
        InputArm::Command {
            provenance: Some(produced_arm)
        }
    );
    // A page with no provenance is read as it is: the router guards no
    // envelope (the coordinator refuses one before the router sees it).
    assert_eq!(
        command_context(&cpb::HandleRequest::default()).arm,
        InputArm::default()
    );
    assert_eq!(InputArm::default(), InputArm::Command { provenance: None });
}

// A fact is recorded through Record (decision 14.121): its context carries
// its fact_id as the input id and its provenance, external or produced,
// and never a window.
#[test]
fn a_facts_context_is_its_identity_cover_and_provenance() {
    let external = pb::fact_page::Provenance::External(origin());
    let ctx = fact_context(&record(Some(external.clone())));
    assert_eq!(ctx.cover, Some(cover()));
    assert_eq!(ctx.input_id, Some(uuid(3)));
    assert_eq!(ctx.correlation_id, Some(uuid(2)));
    assert_eq!(
        ctx.arm,
        InputArm::Fact {
            provenance: Some(external)
        }
    );
    assert!(ctx.window.is_empty());
}

// An AGGREGATE_HANDLES command's window (decision 14.122) reaches its
// handler as delivered, so the handler can resolve the events after its
// client's expected sequence.
#[test]
fn a_commands_context_carries_its_window() {
    let page = pb::EventPage {
        sequence: Some(pb::Sequence::at(7)),
        ..Default::default()
    };
    let mut req = request(Some(client(Some(6))));
    req.window = vec![page.clone()];
    assert_eq!(command_context(&req).window, vec![page]);
    assert!(command_context(&request(None)).window.is_empty());
}

// The history's head and whether it holds any (pages or a starting state).
#[test]
fn the_context_carries_the_head_and_history() {
    let mut req = request(Some(client(None)));
    req.history = Some(pb::EventBook {
        pages: vec![pb::EventPage::default()],
        next_sequence: Some(pb::Sequence::at(6)),
        ..Default::default()
    });
    let ctx = command_context(&req);
    assert_eq!(ctx.next_sequence, 6);
    assert!(ctx.had_prior_events);

    req.history = Some(pb::EventBook {
        snapshot: Some(pb::Snapshot::default()),
        ..Default::default()
    });
    assert!(command_context(&req).had_prior_events, "a starting state");
    req.history = Some(pb::EventBook::default());
    assert!(!command_context(&req).had_prior_events, "an empty history");
    req.history = None;
    let ctx = command_context(&req);
    assert!(!ctx.had_prior_events, "no history");
    assert_eq!(ctx.next_sequence, 0);

    let mut fact = record(None);
    fact.history = Some(pb::EventBook {
        pages: vec![pb::EventPage::default()],
        next_sequence: Some(pb::Sequence::at(2)),
        ..Default::default()
    });
    let ctx = fact_context(&fact);
    assert_eq!(ctx.next_sequence, 2);
    assert!(ctx.had_prior_events);
}

// Decisions 14.102 and 14.127: the meta a command's events are stamped
// and folded with carries the command's id and its provenance; a client's
// cause is its id alone, its Handling never persisted.
#[test]
fn a_clients_command_is_recorded_as_a_client_cause_without_its_handling() {
    let at = prost_types::Timestamp {
        seconds: 3,
        nanos: 4,
    };
    let mut req = request(Some(client(Some(1))));
    req.recorded_at = Some(at);
    assert_eq!(
        command_context(&req).event_meta("1.4.2"),
        pb::EventMeta {
            causation: Some(pb::event_meta::Causation::Command(pb::CommandCause {
                command_id: Some(uuid(1)),
                provenance: Some(pb::command_cause::Provenance::Client(pb::ClientCause {})),
            })),
            correlation_id: Some(uuid(2)),
            recorded_at: Some(at),
            rules_version: "1.4.2".to_string(),
        }
    );
}

// The causation chain lives in the store (decision 14.127): a produced
// command's cause, its EventRef (with its part), component and depth, is
// copied onto its events.
#[test]
fn a_produced_commands_cause_is_copied_onto_its_events() {
    let req = request(Some(pb::command_page::Provenance::Produced(produced())));
    assert_eq!(
        command_context(&req).event_meta("1").causation,
        Some(pb::event_meta::Causation::Command(pb::CommandCause {
            command_id: Some(uuid(1)),
            provenance: Some(pb::command_cause::Provenance::Produced(produced())),
        }))
    );
}

// A fact's events name its fact_id and copy its provenance, external or
// produced (decision 14.127).
#[test]
fn a_facts_cause_names_its_fact_id_and_copies_its_provenance() {
    let meta =
        fact_context(&record(Some(pb::fact_page::Provenance::External(origin())))).event_meta("2");
    assert_eq!(
        meta,
        pb::EventMeta {
            causation: Some(pb::event_meta::Causation::Fact(pb::FactCause {
                fact_id: Some(uuid(3)),
                provenance: Some(pb::fact_cause::Provenance::External(origin())),
            })),
            correlation_id: Some(uuid(2)),
            recorded_at: None,
            rules_version: "2".to_string(),
        }
    );
    let produced_meta = fact_context(&record(Some(pb::fact_page::Provenance::Produced(
        produced(),
    ))))
    .event_meta("2");
    assert_eq!(
        produced_meta.causation,
        Some(pb::event_meta::Causation::Fact(pb::FactCause {
            fact_id: Some(uuid(3)),
            provenance: Some(pb::fact_cause::Provenance::Produced(produced())),
        }))
    );
}

// A tombstone is no prior event: the context says a stream has history
// only for what follows its latest tombstone, as the kernel's fold does.
#[test]
fn the_context_counts_only_history_after_the_latest_tombstone() {
    use angzarr_ports::tombstone;
    let mut req = request(None);
    req.history = Some(pb::EventBook {
        pages: vec![tombstone::page(4)],
        next_sequence: Some(pb::Sequence::at(5)),
        ..Default::default()
    });
    let ctx = command_context(&req);
    assert!(!ctx.had_prior_events, "a tombstone alone");
    assert_eq!(ctx.next_sequence, 5, "writes resume from its sequence");

    req.history = Some(pb::EventBook {
        pages: vec![
            tombstone::page(4),
            pb::EventPage {
                sequence: Some(pb::Sequence::at(5)),
                ..Default::default()
            },
        ],
        next_sequence: Some(pb::Sequence::at(6)),
        ..Default::default()
    });
    assert!(command_context(&req).had_prior_events, "events after it");

    req.history = Some(pb::EventBook {
        snapshot: Some(pb::Snapshot {
            sequence: Some(pb::Sequence::at(3)),
            ..Default::default()
        }),
        pages: vec![tombstone::page(4)],
        next_sequence: Some(pb::Sequence::at(5)),
        ..Default::default()
    });
    assert!(
        !command_context(&req).had_prior_events,
        "a snapshot before it"
    );
}

// A starting state is history only when it is newer than the latest
// tombstone: one AT the tombstone's sequence is the state after it, which is
// the default again.
#[test]
fn a_snapshot_counts_only_when_newer_than_the_latest_tombstone() {
    let history = |snapshot_at: u64| pb::EventBook {
        snapshot: Some(pb::Snapshot {
            sequence: Some(pb::Sequence::at(snapshot_at)),
            ..Default::default()
        }),
        pages: vec![angzarr_ports::tombstone::page(4)],
        next_sequence: Some(pb::Sequence::at(6)),
        ..Default::default()
    };
    let mut req = request(None);
    req.history = Some(history(4));
    assert!(!command_context(&req).had_prior_events, "at the tombstone");
    req.history = Some(history(5));
    assert!(
        command_context(&req).had_prior_events,
        "after the tombstone"
    );
}
