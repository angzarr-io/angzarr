//! Steps 1 and 2: an input (a command's book or a fact's) checked once and
//! identified, whoever sent it: a client, an outside system, or an event
//! handler (produced provenance, its id stamped by its sender).

use angzarr_proto::v1::event_meta::Causation;

use super::*;
use crate::pack;
use crate::toys::{
    account, at, command, command_id, correlation, cover, cover_in, fact, instant, minted, origin,
    registry, Edit, EditFact,
};
use crate::v1::{
    command_cause, fact_cause, ClientCause, CommandCause, EventMeta, FactCause, Sequence,
};

/// What the kernel stamps `id`'s events with when its handler is handed it
/// at `recorded_at`, under `rules_version`: the router's context of the
/// request holding its input (`HandleRequest` for a command,
/// `RecordRequest` for a fact), `event_meta`.
fn stamped(id: &Identified, recorded_at: Timestamp, rules_version: &str) -> EventMeta {
    use angzarr_router::aggregate::{command_context, fact_context};
    use angzarr_router::cpb;
    let context = match id.to_input() {
        Input::Command(book) => command_context(&cpb::HandleRequest {
            command: Some(book),
            recorded_at: Some(recorded_at),
            ..Default::default()
        }),
        Input::Fact(book) => fact_context(&cpb::RecordRequest {
            fact: Some(book),
            recorded_at: Some(recorded_at),
            ..Default::default()
        }),
    };
    context.event_meta(rules_version)
}

fn deposit(cents: i64) -> Any {
    pack(&account::cmd::Deposit { cents })
}

fn payment(cents: i64) -> Any {
    pack(&account::fact::PaymentReceived { cents })
}

fn ok() -> CommandBook {
    command(cover("account", 1), deposit(1))
}

fn ok_fact() -> ReferenceBook {
    fact(cover("account", 1), payment(1), "pi_1")
}

fn short(n: usize) -> Uuid {
    Uuid {
        value: vec![1; n].into(),
    }
}

fn edit<B>(mut book: B, f: &dyn Fn(&mut B)) -> B {
    f(&mut book);
    book
}

fn unknown_edition(edition: &str) -> Malformed {
    Malformed::UnknownEdition {
        edition: edition.to_string(),
    }
}

/// Each case's input is refused, naming its first malformation.
fn assert_refused(cases: Vec<(&str, Input, Malformed)>) {
    let registry = registry();
    for (case, input, malformed) in cases {
        assert_eq!(check(input, registry.catalog()), Err(malformed), "{case}");
    }
}

fn identified(input: impl Into<Input>, seconds: i64) -> Identified {
    check(input, registry().catalog())
        .unwrap()
        .identify(&at(seconds))
}

/// The cover: present, its aggregate known, its root 16 bytes, its edition
/// unset (C-2291: a name nobody knows, dropped or taken for main, would let a
/// trial act as the real thing).
#[test]
fn a_malformed_cover_is_refused() {
    assert_refused(vec![
        (
            "no cover",
            edit(ok(), &|b| b.cover = None).into(),
            Malformed::NoCover,
        ),
        (
            "a fact with no cover",
            edit(ok_fact(), &|b| b.cover = None).into(),
            Malformed::NoCover,
        ),
        (
            "an aggregate nobody registered",
            command(cover("nowhere", 1), deposit(1)).into(),
            Malformed::UnknownAggregate {
                aggregate: "nowhere".to_string(),
            },
        ),
        (
            "no root",
            edit(ok(), &|b| b.cover.as_mut().unwrap().root = None).into(),
            Malformed::NoRoot,
        ),
        (
            "a root of 15 bytes",
            edit(ok(), &|b| b.cover.as_mut().unwrap().root = Some(short(15))).into(),
            Malformed::BadRoot { len: 15 },
        ),
        (
            "a command naming an edition: none is known",
            command(cover_in("account", 1, "what-if"), deposit(1)).into(),
            unknown_edition("what-if"),
        ),
        (
            "a fact naming an edition: none is known",
            fact(cover_in("account", 1, "what-if"), payment(1), "pi_1").into(),
            unknown_edition("what-if"),
        ),
        (
            "a set empty edition: main is unset, never \"\"",
            command(cover_in("account", 1, ""), deposit(1)).into(),
            unknown_edition(""),
        ),
        (
            "no root and an edition: the first is the answer",
            command(
                Cover {
                    root: None,
                    edition: Some(String::new()),
                    ..cover("account", 1)
                },
                deposit(1),
            )
            .into(),
            Malformed::NoRoot,
        ),
    ]);
}

/// The page: present, with exactly one provenance arm (a page with none is
/// INVALID_ARGUMENT, the owner's ruling Q10) and a payload, its ids 16
/// bytes.
#[test]
fn a_malformed_page_is_refused() {
    assert_refused(vec![
        (
            "no page",
            edit(ok(), &|b| b.page = None).into(),
            Malformed::NoPage,
        ),
        (
            "a fact with no page",
            edit(ok_fact(), &|b| b.page = None).into(),
            Malformed::NoPage,
        ),
        (
            "a command with no provenance arm",
            edit(ok(), &|b| b.page_mut().provenance = None).into(),
            Malformed::NoProvenance,
        ),
        (
            "a fact with no provenance arm",
            edit(ok_fact(), &|b| b.page_mut().provenance = None).into(),
            Malformed::NoProvenance,
        ),
        (
            "a command with no payload",
            edit(ok(), &|b| b.page_mut().payload = None).into(),
            Malformed::NoPayload,
        ),
        (
            "a fact with no payload",
            edit(ok_fact(), &|b| b.page_mut().payload = None).into(),
            Malformed::NoPayload,
        ),
        (
            "a command id of 3 bytes",
            edit(ok(), &|b| b.page_mut().command_id = Some(short(3))).into(),
            Malformed::BadCommandId { len: 3 },
        ),
        (
            "a fact id of 5 bytes",
            edit(ok_fact(), &|b| b.page_mut().fact_id = Some(short(5))).into(),
            Malformed::BadCommandId { len: 5 },
        ),
        (
            "an empty correlation id",
            edit(ok(), &|b| b.page_mut().correlation_id = Some(short(0))).into(),
            Malformed::BadCorrelationId { len: 0 },
        ),
        (
            "a fact's empty correlation id",
            edit(ok_fact(), &|b| b.page_mut().correlation_id = Some(short(0))).into(),
            Malformed::BadCorrelationId { len: 0 },
        ),
    ]);
}

/// An external fact is identified by its external id: it is named, and a
/// sent fact id is its derivation (identity-and-streams.md §6.4).
#[test]
fn a_malformed_external_fact_is_refused() {
    assert_refused(vec![
        (
            "a fact with an empty external id",
            fact(cover("account", 1), payment(1), "").into(),
            Malformed::EmptyExternalId,
        ),
        (
            "a fact naming a fact id not its derived one",
            edit(ok_fact(), &|b| b.page_mut().fact_id = Some(command_id(9))).into(),
            Malformed::FactIdNotDerived,
        ),
    ]);
    let derived = edit(ok_fact(), &|b| {
        b.page_mut().fact_id = Some(ids::external_fact_id("pi_1"))
    });
    assert!(check(derived, registry().catalog()).is_ok());
}

#[test]
fn a_checked_command_has_non_optional_accessors() {
    let checked = check(ok().expecting(4), registry().catalog()).unwrap();
    assert_eq!(checked.cover(), &cover("account", 1));
    assert_eq!(checked.aggregate(), "account");
    assert_eq!(Some(checked.root()), cover("account", 1).root.as_ref());
    assert_eq!(checked.edition(), None);
    assert_eq!(checked.payload(), &deposit(1));
    assert_eq!(checked.arm(), Arm::Command);
    assert_eq!(checked.body().source(), None);
    assert_eq!(checked.expected_sequence(), Some(4), "as sent");
    assert_eq!(checked.command_id(), None, "assigned at identify");
    assert_eq!(checked.correlation_id(), None);
    assert!(!checked.is_reaction());
    let unexpecting = check(ok(), registry().catalog()).unwrap();
    assert_eq!(unexpecting.expected_sequence(), None);
}

/// A fact is its own book (decision 14.119): it carries its origin and
/// never an expected sequence, since it cannot be refused.
#[test]
fn a_checked_fact_carries_its_source_in_its_body_and_no_expected_sequence() {
    let checked = check(ok_fact(), registry().catalog()).unwrap();
    assert_eq!(checked.arm(), Arm::Fact);
    assert_eq!(checked.body().source(), Some(&origin("pi_1")));
    assert_eq!(checked.expected_sequence(), None, "a fact has none");
    assert!(!checked.is_reaction());
}

#[test]
fn a_client_command_without_ids_gets_the_minted_one_as_both() {
    let id = identified(command(cover("account", 1), deposit(5)), 30);
    assert_eq!(
        id.command_id(),
        &minted(30),
        "the application's UUIDv7, from Sampled"
    );
    assert_eq!(
        id.correlation_id(),
        &minted(30),
        "an absent correlation is the command id"
    );
    assert_eq!(id.causation(), None);
    assert_eq!(id.component(), None);
    assert_eq!(id.produced(), None, "a client's input is not produced");
    assert_eq!(id.depth(), 0, "a client's command starts a chain");
    assert!(!id.is_reaction());
}

#[test]
fn a_client_command_keeps_the_ids_it_sent() {
    let id = identified(
        command(cover("account", 1), deposit(5)).id(7).correlated(8),
        30,
    );
    assert_eq!(id.command_id(), &command_id(7), "reused verbatim on retry");
    assert_eq!(id.correlation_id(), &correlation(8));

    let id = identified(command(cover("account", 1), deposit(5)).id(7), 31);
    assert_eq!(
        id.correlation_id(),
        &command_id(7),
        "every retry of a client-keyed command lands in one correlation"
    );
}

/// An external fact's id and absent correlation are derived from its
/// external id, so a resend deduplicates and lands in one correlation
/// (identity-and-streams.md §6.4).
#[test]
fn an_external_fact_is_identified_by_its_external_id() {
    let id = identified(fact(cover("account", 1), payment(70), "pi_1234"), 30);
    let derived = "917f26ae-ea2e-58af-86de-77013a69617e"
        .parse()
        .expect("types.proto's worked example");
    assert_eq!(id.command_id(), &derived, "UUIDv5 of the external id");
    assert_eq!(id.command_id(), &ids::external_fact_id("pi_1234"));
    assert_eq!(
        id.correlation_id(),
        &ids::external_fact_correlation("pi_1234"),
        "and, unsupplied, its correlation"
    );
    assert_ne!(id.command_id(), &minted(30), "nothing minted for a fact");
    assert_eq!(id.depth(), 0, "an outside system's fact starts a chain");

    let id = identified(
        fact(cover("account", 1), payment(70), "pi_1234").correlated(3),
        30,
    );
    assert_eq!(id.command_id(), &derived);
    assert_eq!(id.correlation_id(), &correlation(3), "a sent one is kept");
}

/// Every event records its input as causation by its arm, with the input's
/// provenance: a client's command without its Handling (never persisted,
/// decision 14.127), an external fact with its origin.
#[test]
fn every_event_of_an_input_carries_it_as_causation_by_its_arm() {
    let id = identified(
        command(cover("account", 1), deposit(5)).id(7).expecting(2),
        30,
    );
    assert_eq!(
        stamped(&id, instant(31), "v2"),
        EventMeta {
            causation: Some(Causation::Command(CommandCause {
                command_id: Some(command_id(7)),
                provenance: Some(command_cause::Provenance::Client(ClientCause {})),
            })),
            correlation_id: Some(command_id(7)),
            recorded_at: Some(instant(31)),
            rules_version: "v2".to_string(),
        }
    );

    let id = identified(fact(cover("account", 1), payment(70), "pi_9"), 30);
    assert_eq!(
        stamped(&id, instant(31), "v2").causation,
        Some(Causation::Fact(FactCause {
            fact_id: Some(ids::external_fact_id("pi_9")),
            provenance: Some(fact_cause::Provenance::External(origin("pi_9"))),
        })),
        "a fact's events carry its id and its origin"
    );
}

#[test]
fn an_identified_input_checks_again_and_identifies_the_same() {
    let registry = registry();
    let inputs: Vec<Input> = vec![
        command(cover("account", 1), deposit(5)).into(),
        command(cover("account", 1), deposit(5))
            .id(2)
            .correlated(3)
            .into(),
        command(cover("account", 1), deposit(5)).expecting(4).into(),
        fact(cover("account", 1), payment(1), "pi_2").into(),
        produced_command(ledger(), record()).into(),
        produced_fact(cover("account", 1), payment(1)).into(),
    ];
    for input in inputs {
        let first = check(input, registry.catalog()).unwrap().identify(&at(40));
        let again = check(first.to_input(), registry.catalog())
            .expect("its ids are well formed, a fact's the derived one")
            .identify(&at(41));
        // Its correlation, filled in when unset, is set in the input: so
        // the re-read's is the sender's, which only a remote coordinator's
        // input tells apart (`to_remote_input`).
        assert_eq!(
            again.to_input(),
            first.to_input(),
            "a DLQ entry or an audit line re-reads as sent"
        );
        assert_eq!(again.expected_sequence(), first.expected_sequence());
    }
}

/// The remote coordinator applies its own default correlation (a process
/// manager's root), so one the sender left unset stays unset; the id is
/// fixed here.
#[test]
fn a_remote_input_leaves_an_unsent_correlation_unset() {
    let id = identified(command(cover("account", 1), deposit(5)).id(2), 40);
    let Input::Command(book) = id.to_remote_input() else {
        panic!("a command stays a command");
    };
    let page = book.page.unwrap();
    assert_eq!(page.command_id, Some(command_id(2)), "fixed here");
    assert_eq!(page.correlation_id, None, "the remote's default");
    let sent = identified(
        command(cover("account", 1), deposit(5)).id(2).correlated(3),
        40,
    );
    let Input::Command(book) = sent.to_remote_input() else {
        panic!("a command stays a command");
    };
    assert_eq!(book.page.unwrap().correlation_id, Some(correlation(3)));

    let fact = identified(ok_fact(), 40);
    let Input::Fact(book) = fact.to_remote_input() else {
        panic!("a fact stays a fact");
    };
    let page = book.page.unwrap();
    assert_eq!(page.fact_id, Some(ids::external_fact_id("pi_1")));
    assert_eq!(page.correlation_id, None, "the remote's default");
}

#[test]
fn with_payload_keeps_the_arm_identity_and_handling() {
    let id = identified(
        command(cover("account", 1), deposit(5)).id(2).expecting(6),
        40,
    );
    let upcast = id.with_payload(deposit(9));
    assert_eq!(upcast.payload(), &deposit(9));
    assert_eq!(upcast.command_id(), id.command_id());
    assert_eq!(upcast.expected_sequence(), Some(6));
    let fact = identified(fact(cover("account", 1), payment(1), "pi_3"), 40);
    let upcast = fact.with_payload(payment(2));
    assert_eq!(upcast.arm(), Arm::Fact);
    assert_eq!(upcast.body().source(), fact.body().source());
}

#[test]
fn recorded_at_is_raised_to_the_streams_last_never_lowered() {
    use crate::{not_before, Timestamp};
    let later = Timestamp {
        seconds: 40,
        nanos: 5,
    };
    assert_eq!(not_before(None, instant(30)), instant(30));
    assert_eq!(
        not_before(Some(&later), instant(40)),
        later,
        "a clock step backwards never makes a later event look older"
    );
    assert_eq!(not_before(Some(&instant(20)), instant(30)), instant(30));
}

// ---------------------------------------------------------------- produced

/// The cause every produced input here answers: account 1's event 4.
fn trigger() -> EventRef {
    EventRef {
        stream: Some(cover("account", 1)),
        sequence: Some(Sequence::at(4)),
    }
}

/// The bookkeeping policy's provenance for its output to [`trigger`],
/// first in its chain.
fn provenance() -> Produced {
    Produced {
        causation: Some(trigger()),
        component: "bookkeeping".to_string(),
        depth: 1,
    }
}

/// The id bookkeeping's coordinator derives for its first output to
/// [`trigger`].
fn stamp() -> Uuid {
    ids::reaction_id(&trigger(), "bookkeeping", 0).unwrap()
}

/// Bookkeeping's command to `cover`, stamped as its coordinator stamps it.
fn produced_command(cover: Cover, payload: Any) -> CommandBook {
    CommandBook {
        cover: Some(cover),
        page: Some(CommandPage {
            payload: Some(payload),
            provenance: Some(command_page::Provenance::Produced(provenance())),
            command_id: Some(stamp()),
            correlation_id: Some(correlation(8)),
            expected_sequence: None,
        }),
    }
}

/// Bookkeeping's fact to `cover`, stamped as its coordinator stamps it.
fn produced_fact(cover: Cover, payload: Any) -> ReferenceBook {
    ReferenceBook {
        cover: Some(cover),
        page: Some(FactPage {
            payload: Some(payload),
            provenance: Some(fact_page::Provenance::Produced(provenance())),
            fact_id: Some(stamp()),
            correlation_id: Some(correlation(8)),
        }),
    }
}

fn record() -> Any {
    pack(&crate::toys::ledger::Record {
        source_sequence: 4,
        cents: 1,
    })
}

fn ledger() -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(crate::toys::ledger_root()),
        edition: None,
    }
}

/// A produced command is identified by the id its sender's coordinator
/// stamped, never minted; it carries its cause, component and depth, names
/// no expected sequence, and its correlation (its cause's) is always sent
/// on.
#[test]
fn a_produced_command_is_identified_by_its_stamp() {
    let checked = check(produced_command(ledger(), record()), registry().catalog()).unwrap();
    assert!(checked.is_reaction());
    assert_eq!(
        checked.expected_sequence(),
        None,
        "a produced one names none"
    );
    let id = checked.identify(&at(50));
    assert_eq!(id.command_id(), &stamp(), "its stamp, never the minted one");
    assert_eq!(id.correlation_id(), &correlation(8));
    assert_eq!(id.causation(), Some(&trigger()));
    assert_eq!(id.component(), Some("bookkeeping"));
    assert_eq!(id.depth(), 1);
    assert_eq!(id.arm(), Arm::Command);
    assert_eq!(
        id.to_input(),
        Input::Command(produced_command(ledger(), record())),
        "delivered as stamped"
    );
    let Input::Command(remote) = id.to_remote_input() else {
        panic!("a command stays a command");
    };
    assert_eq!(
        remote.page.unwrap().correlation_id,
        Some(correlation(8)),
        "a produced input's correlation is its cause's, always sent"
    );
}

/// A produced fact has no origin of its own: its provenance is its
/// sender's, recorded in its events' causation (types.proto FactCause).
#[test]
fn a_produced_fact_records_its_provenance_as_its_cause() {
    let id = identified(produced_fact(cover("account", 1), payment(1)), 50);
    assert_eq!(id.arm(), Arm::Fact);
    assert_eq!(id.body().source(), None, "no outside origin");
    assert_eq!(id.produced(), Some(&provenance()));
    assert_eq!(id.command_id(), &stamp(), "its stamp, not a derived one");
    assert_eq!(
        stamped(&id, instant(51), "v1").causation,
        Some(Causation::Fact(FactCause {
            fact_id: Some(stamp()),
            provenance: Some(fact_cause::Provenance::Produced(provenance())),
        }))
    );
}

/// A produced command carries the sequence its handler said it expects
/// (decision 14.196) from the page to what is judged, and back to every
/// book built of it (a remote coordinator's, a dead letter's). Guards the
/// number dropped at the check, so that a stale decision lands unjudged.
#[test]
fn a_produced_command_carries_the_sequence_it_expects() {
    let sent = edit(produced_command(ledger(), record()), &|b| {
        b.page_mut().expected_sequence = Some(Sequence::at(4))
    });
    let id = identified(sent.clone(), 9);
    assert_eq!(id.expected_sequence(), Some(4));
    assert_eq!(id.to_command(), Some(sent));
}

/// A client says what it expects in its Handling; the page's own
/// `expected_sequence` beside a client's provenance is malformed
/// (pipeline.md §2). Guards a client's number set in the wrong place and
/// silently ignored, its command decided as if it had expected nothing.
#[test]
fn a_page_expecting_a_sequence_beside_a_clients_provenance_is_malformed() {
    let misplaced = edit(ok(), &|b| {
        b.page_mut().expected_sequence = Some(Sequence::at(4))
    });
    let registry = crate::toys::registry();
    let refused = check(misplaced, registry.catalog()).unwrap_err();
    assert_eq!(
        refused.code(),
        "angzarr-embedded-malformed-misplaced-expected-sequence"
    );
}

/// A produced input's id is derived by its sender's coordinator from a
/// cause that can name one; the receiver never mints it
/// (identity-and-streams.md §6.5).
#[test]
fn a_malformed_produced_input_is_refused() {
    let produced = |f: &dyn Fn(&mut Produced)| {
        let mut provenance = provenance();
        f(&mut provenance);
        edit(produced_command(ledger(), record()), &|b| {
            b.page_mut().provenance = Some(command_page::Provenance::Produced(provenance.clone()))
        })
    };
    assert_refused(vec![
        (
            "a produced command without its id",
            edit(produced_command(ledger(), record()), &|b| {
                b.page_mut().command_id = None
            })
            .into(),
            Malformed::ProducedWithoutId,
        ),
        (
            "a produced fact without its id",
            edit(produced_fact(cover("account", 1), payment(1)), &|b| {
                b.page_mut().fact_id = None
            })
            .into(),
            Malformed::ProducedWithoutId,
        ),
        (
            "no cause",
            produced(&|p| p.causation = None).into(),
            Malformed::BadCause(ids::UuidError::MissingCause),
        ),
        (
            "a cause with no sequence",
            produced(&|p| p.causation.as_mut().unwrap().sequence = None).into(),
            Malformed::BadCause(ids::UuidError::MissingCause),
        ),
        (
            "a cause in an empty edition",
            produced(&|p| {
                p.causation.as_mut().unwrap().stream = Some(Cover {
                    edition: Some(String::new()),
                    ..cover("account", 1)
                })
            })
            .into(),
            Malformed::BadCause(ids::UuidError::EmptyEdition),
        ),
        (
            "no sending component",
            produced(&|p| p.component.clear()).into(),
            Malformed::BadCause(ids::UuidError::EmptyComponent),
        ),
        (
            "a produced command with a 4-byte id",
            edit(produced_command(ledger(), record()), &|b| {
                b.page_mut().command_id = Some(short(4))
            })
            .into(),
            Malformed::BadCommandId { len: 4 },
        ),
    ]);
}

/// A produced input with no correlation is in its own: its id's.
#[test]
fn a_produced_input_without_a_correlation_is_its_ids() {
    let id = identified(
        edit(produced_command(ledger(), record()), &|b| {
            b.page_mut().correlation_id = None
        }),
        50,
    );
    assert_eq!(id.correlation_id(), &stamp());
}

#[test]
fn a_malformations_code_is_its_own_and_names_its_args() {
    use coded_diagnostic::Diagnostic;
    assert_eq!(
        Malformed::BadRoot { len: 3 }.to_string(),
        concat!(code!("malformed-bad-root"), " len=3")
    );
    assert_eq!(
        Malformed::BadCause(ids::UuidError::MissingCause).to_string(),
        concat!(code!("malformed-bad-cause"), " reason=missing-cause")
    );
    assert_eq!(Malformed::NoProvenance.args().len(), 0);
}

/// A time at `millis` past the epoch, drawing `draw` every time.
struct At {
    millis: u64,
    draw: f64,
}

impl Time for At {
    fn sleep(&self, _after: std::time::Duration) -> angzarr_ports::BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::from_since_epoch(std::time::Duration::from_millis(self.millis))
    }

    fn draw(&self) -> f64 {
        self.draw
    }
}

/// Why: a client's command arriving without an id is identified by the
/// id its host samples (and correlated by it), so it must be a UUIDv7 of
/// the host's now (RFC 9562: sortable by when it was minted), its random
/// bits the host's draws, and the sample's instant the host's clock.
#[test]
fn a_sample_is_the_hosts_now_and_a_uuid_v7_of_it_from_its_draws() {
    let at = At {
        millis: 1_700_000_000_123,
        draw: 0.25,
    };
    let sampled = Sampled::at(&at);
    assert_eq!(
        sampled.now,
        Timestamp {
            seconds: 1_700_000_000,
            nanos: 123_000_000
        }
    );
    let id =
        angzarr_proto::uuid::Uuid::from_bytes(sampled.command_id.value[..].try_into().unwrap());
    assert_eq!(id.get_version_num(), 7);
    let (seconds, nanos) = id.get_timestamp().expect("a v7 has a time").to_unix();
    assert_eq!((seconds, nanos), (1_700_000_000, 123_000_000));
    let other = Sampled::at(&At { draw: 0.75, ..at });
    assert_ne!(
        other.command_id, sampled.command_id,
        "its random bits are drawn"
    );
}

/// Why: a host's clock may stand at its floor, the epoch (a test's, a
/// broken one), and its draw be NaN: sampling them must not panic or
/// wrap: the epoch, and no random bits.
#[test]
fn a_sample_at_the_epoch_of_a_nan_draw_is_the_epoch() {
    struct Before;
    impl Time for Before {
        fn sleep(&self, _after: std::time::Duration) -> angzarr_ports::BoxFuture<'_, ()> {
            Box::pin(std::future::ready(()))
        }
        fn now(&self) -> crate::UnixTime {
            crate::UnixTime::EPOCH
        }
        fn draw(&self) -> f64 {
            f64::NAN
        }
    }
    let sampled = Sampled::at(&Before);
    let id =
        angzarr_proto::uuid::Uuid::from_bytes(sampled.command_id.value[..].try_into().unwrap());
    assert_eq!(id.get_version_num(), 7);
    assert_eq!(id.get_timestamp().unwrap().to_unix(), (0, 0));
}
