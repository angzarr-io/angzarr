use angzarr_proto::v1::angzarr_dead_letter::Payload;
use angzarr_proto::v1::{
    command_page, fact_page, AngzarrDeadLetter, ClientProvenance, CommandBook, CommandPage,
    ComponentKind, Cover, EventBook, FactOrigin, FactPage, Produced, ReadinessCondition,
    ReferenceBook, UndecodablePayload,
};

use super::{Against, CountsAgainst, HeldCovers, Holds, LetterCount, LetterCounts};

/// A letter holding `payload`, kept by `source`.
fn letter(source: &str, payload: Payload) -> AngzarrDeadLetter {
    AngzarrDeadLetter {
        payload: Some(payload),
        source_component: source.to_string(),
        ..AngzarrDeadLetter::default()
    }
}

fn produced(by: &str) -> Produced {
    Produced {
        component: by.to_string(),
        ..Produced::default()
    }
}

fn command(provenance: command_page::Provenance) -> Payload {
    Payload::RejectedCommand(CommandBook {
        page: Some(CommandPage {
            provenance: Some(provenance),
            ..CommandPage::default()
        }),
        ..CommandBook::default()
    })
}

fn fact(provenance: fact_page::Provenance) -> Payload {
    Payload::RejectedFact(ReferenceBook {
        page: Some(FactPage {
            provenance: Some(provenance),
            ..FactPage::default()
        }),
        ..ReferenceBook::default()
    })
}

/// Why: DEGRADED is failing as a receiver: an event or a refusal a
/// handler failed on counts against the handler that kept it.
#[test]
fn a_receivers_letter_counts_against_its_source_component() {
    let events = letter("summary", Payload::RejectedEvents(EventBook::default()));
    let refusal = letter("fulfil", Payload::RejectedRefusal(Box::default()));
    assert_eq!(events.counts_against(), Some(Against::Receiver("summary")));
    assert_eq!(refusal.counts_against(), Some(Against::Receiver("fulfil")));
}

/// Why: UNDELIVERED is the sender's, never the destination's: a produced
/// command or fact counts against `Produced.component`, though the letter
/// names the aggregate that could not take it.
#[test]
fn a_produced_command_or_fact_counts_against_its_sender_not_its_destination() {
    let sent = command_page::Provenance::Produced(produced("to-inventory"));
    let parked = fact_page::Provenance::Produced(produced("to-ledger"));
    let command = letter("inventory", command(sent));
    let fact = letter("ledger", fact(parked));
    assert_eq!(
        command.counts_against(),
        Some(Against::Sender("to-inventory"))
    );
    assert_eq!(fact.counts_against(), Some(Against::Sender("to-ledger")));
}

/// Why: an outbox entry whose bytes do not decode is its producer's
/// undelivered output (decision 14.160): it counts against
/// `undecodable.component`, whatever the letter's source_component, and
/// one naming no component counts against none.
#[test]
fn an_undecodable_outbox_entry_counts_against_its_producer_as_sender() {
    let undecodable = |component: &str| {
        Payload::Undecodable(UndecodablePayload {
            component: component.to_string(),
            ..UndecodablePayload::default()
        })
    };
    let entry = letter("someone-else", undecodable("to-inventory"));
    assert_eq!(
        entry.counts_against(),
        Some(Against::Sender("to-inventory"))
    );
    assert_eq!(
        letter("to-inventory", undecodable("")).counts_against(),
        None
    );
    let counts = LetterCounts::tally([&entry]);
    assert_eq!(counts.of("to-inventory").undelivered_outputs, 1);
}

/// Why: a client's command and an external fact were sent by no
/// component: their letters count against none.
#[test]
fn a_clients_command_or_an_external_fact_counts_against_no_component() {
    let client = command_page::Provenance::Client(ClientProvenance::default());
    let external = fact_page::Provenance::External(FactOrigin::default());
    assert_eq!(letter("order", command(client)).counts_against(), None);
    assert_eq!(letter("order", fact(external)).counts_against(), None);
    assert_eq!(AngzarrDeadLetter::default().counts_against(), None);
}

/// Why: the counts are per component and per role: one handler's letters
/// as receiver and as sender are kept apart, and another's are its own.
#[test]
fn letters_are_tallied_per_component_as_receiver_and_as_sender() {
    let sent = || command_page::Provenance::Produced(produced("policy"));
    let letters = [
        letter("policy", Payload::RejectedEvents(EventBook::default())),
        letter("inventory", command(sent())),
        letter("inventory", command(sent())),
        letter("summary", Payload::RejectedEvents(EventBook::default())),
    ];
    let counts = LetterCounts::tally(&letters);
    let policy = LetterCount {
        unreplayed_letters: 1,
        undelivered_outputs: 2,
    };
    assert_eq!(counts.of("policy"), policy);
    assert_eq!(counts.of("summary").unreplayed_letters, 1);
    assert_eq!(counts.of("inventory"), LetterCount::default());
}

fn stream() -> Cover {
    Cover {
        aggregate: "order".to_string(),
        ..Cover::default()
    }
}

fn conditions(readiness: &angzarr_proto::v1::ComponentReadiness) -> Vec<ReadinessCondition> {
    readiness.conditions().collect()
}

/// Why: no condition says a handler is caught up, and a held stream is
/// DEGRADED in every mode (decision 14.166): the stream named, adding
/// nothing to its letter count.
#[test]
fn a_held_stream_is_degraded_and_no_condition_is_none() {
    let none = LetterCount::default();
    let free = none.readiness("summary", ComponentKind::Projector, Holds::default());
    assert_eq!(conditions(&free), []);
    let held = none.readiness(
        "summary",
        ComponentKind::Projector,
        Holds::streams(vec![stream()]),
    );
    assert_eq!(conditions(&held), [ReadinessCondition::Degraded]);
    assert_eq!(held.held_covers(), [stream()]);
    assert_eq!(held.unreplayed_letters, 0, "a held stream is no letter");
    let lettered = LetterCount {
        unreplayed_letters: 1,
        undelivered_outputs: 0,
    };
    let both = lettered.readiness(
        "policy",
        ComponentKind::Policy,
        Holds::streams(vec![stream()]),
    );
    assert_eq!(conditions(&both), [ReadinessCondition::Degraded], "once");
    assert_eq!(both.unreplayed_letters, 1, "letters only");
}

/// Why: no condition hides another (decision 14.159): holding letters
/// both ways, a handler reports both, with its counts and its held
/// streams.
#[test]
fn every_condition_that_holds_is_reported_with_the_counts_and_held_streams() {
    let count = LetterCount {
        unreplayed_letters: 2,
        undelivered_outputs: 1,
    };
    let readiness = count.readiness(
        "policy",
        ComponentKind::Policy,
        Holds::streams(vec![stream()]),
    );
    use ReadinessCondition::{Degraded, Undelivered};
    assert_eq!(conditions(&readiness), [Degraded, Undelivered]);
    assert_eq!(readiness.component, "policy");
    assert_eq!(readiness.component_kind(), ComponentKind::Policy);
    assert_eq!(
        (readiness.unreplayed_letters, readiness.undelivered_outputs),
        (2, 1)
    );
    assert_eq!(readiness.held_covers(), [stream()]);
}

/// Why: a halted handler is told from one with a parked stream by HALTED
/// alone (decision 14.163), beside DEGRADED in every mode (decision
/// 14.166), its held streams named, its letters counted as before.
#[test]
fn a_halted_handler_reports_halted_beside_degraded() {
    let lettered = LetterCount {
        unreplayed_letters: 1,
        undelivered_outputs: 0,
    };
    let halted = Holds {
        streams: vec![stream()],
        halted: true,
    };
    use ReadinessCondition::{Degraded, Halted};
    let stopped = lettered.readiness("summary", ComponentKind::Projector, halted.clone());
    assert_eq!(conditions(&stopped), [Degraded, Halted]);
    assert_eq!(stopped.held_covers(), [stream()]);
    let unlettered = Holds {
        streams: Vec::new(),
        halted: true,
    };
    let alone = LetterCount::default().readiness("summary", ComponentKind::Projector, unlettered);
    assert_eq!(
        conditions(&alone),
        [Degraded, Halted],
        "a halt alone is degraded"
    );
    let parked = lettered.readiness(
        "summary",
        ComponentKind::Projector,
        Holds::streams(vec![stream()]),
    );
    assert_eq!(conditions(&parked), [Degraded], "parked, not halted");
}

/// Why: an aggregate is never halted: it is no event handler.
#[test]
fn an_aggregate_is_never_halted() {
    let halted = Holds {
        streams: Vec::new(),
        halted: true,
    };
    let readiness = LetterCount::default().readiness("inventory", ComponentKind::Aggregate, halted);
    assert_eq!(conditions(&readiness), []);
}

/// Why: an aggregate reports no condition whatever letters name it: a
/// refusal is an answer, and a command's bug is its sender's.
#[test]
fn an_aggregate_reports_no_condition_and_no_count() {
    let count = LetterCount {
        unreplayed_letters: 3,
        undelivered_outputs: 3,
    };
    let readiness = count.readiness(
        "inventory",
        ComponentKind::Aggregate,
        Holds::streams(vec![stream()]),
    );
    assert_eq!(conditions(&readiness), []);
    assert_eq!(
        (readiness.unreplayed_letters, readiness.undelivered_outputs),
        (0, 0)
    );
    assert_eq!(readiness.held_covers(), []);
}

/// Why: PARK is state (decision 14.168): a stream is held exactly where a
/// component's park mark names a letter, whatever the letter's key or
/// where its position stands. A letter written with no park holds
/// nothing, even at its position, another component's mark is its own,
/// and a stream of an aggregate not asked about is left out.
///
/// Not on wasm32, which has no tokio to drive the store.
#[cfg(not(target_arch = "wasm32"))]
#[test]
fn a_stream_is_held_where_its_park_mark_names_a_letter() {
    use crate::contract::{dead_letter, main_stream, mark, put_dead_letters};
    use crate::memory::MemoryStore;
    use crate::{DeadLetterAt, EventStore, Park, PositionKey, Write};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let store = MemoryStore::new();
    let (held, unparked, elsewhere) = (
        main_stream("order", 1),
        main_stream("order", 2),
        main_stream("invoice", 3),
    );
    let parking = [
        dead_letter(held, DeadLetterAt::Sequence(9), "summary", 1),
        dead_letter(elsewhere, DeadLetterAt::Sequence(0), "summary", 2),
    ];
    let parks = [
        Park {
            stream: held,
            letter: 0,
        },
        Park {
            stream: elsewhere,
            letter: 1,
        },
    ];
    let key = PositionKey {
        handler: "summary",
        stream: unparked,
    };
    let marks = [mark(key, 0, 2)];
    runtime.block_on(async {
        let write = Write {
            dead_letters: &parking,
            parks: &parks,
            ..Write::by("summary")
        };
        store.write(write).await.unwrap();
        let at_position = dead_letter(unparked, DeadLetterAt::Sequence(2), "summary", 3);
        put_dead_letters(&store, &[at_position]).await;
        let positions = Write {
            marks: &marks,
            ..Write::by("summary")
        };
        store.write(positions).await.unwrap();
        let found = super::held_at_failure(&store, "summary", ["order"]).await;
        assert_eq!(found, Ok(vec![held.to_cover()]));
        let none = super::held_at_failure(&store, "audit", ["order"]).await;
        assert_eq!(none, Ok(vec![]), "another component's mark");
        let reads = store.letter_reads().unwrap();
        assert_eq!(super::parked(reads, "summary", held).await, Ok(true));
        assert_eq!(super::parked(reads, "summary", unparked).await, Ok(false));
    });
}
