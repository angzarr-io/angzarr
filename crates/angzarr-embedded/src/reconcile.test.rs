//! A replay to a self-positioned projector that it applied, its record
//! lost to a crash, is settled from the projector's own position: recorded
//! APPLIED, its park released, nothing handed again (C-1281).

use crate::Settings;
use std::sync::Arc;

use angzarr_ports::faulty::{At, FaultyStore};
use angzarr_ports::{KeptLetter, ReplayOutcome};

use crate::kept::tests::{handled, nth, viewing, Viewed, VIEW};
use crate::toys::prelude::*;
use crate::toys::{at, cover, no_retries, Account};
use crate::{DlqAdminError, Kernel, MemoryDeadLetters, OnHandlerFailure, Registry, RuntimeMemory};

/// A self-positioned projector parked on account 1 at sequence 1 by its
/// letter (sequence 2 waiting behind it), mended, and a replay of the
/// letter that it applied, with what waited, whose record
/// the store lost (a crash between the projector's commit and the
/// coordinator's).
struct Crashed {
    viewed: Viewed,
    registry: Arc<Registry>,
    store: MemoryStore,
    log: Arc<MemoryDeadLetters>,
    memory: Arc<RuntimeMemory>,
}

impl Crashed {
    fn new() -> Crashed {
        let viewed = Viewed::default();
        let crashed = Crashed {
            registry: Arc::new(viewing(&viewed)),
            viewed,
            store: MemoryStore::new(),
            log: Arc::new(MemoryDeadLetters::new()),
            memory: Arc::default(),
        };
        handled(&crashed.store, &crashed.registry, nth(1), 1);
        crashed.viewed.db().fails_on = Some(1);
        let served = crashed.kernel();
        for n in 2..=3 {
            let _answered =
                (served.handle::<Account, _>(&crashed.store, nth(n), &at(n as i64))).ready();
        }
        crashed.viewed.db().fails_on = None;
        let letter = crashed.letter();
        assert!(letter.parks.is_some(), "it parks the stream: {letter:?}");
        let faulty = FaultyStore::new(crashed.store.clone());
        faulty.fail_replay_record(1);
        let replayed = (crashed
            .kernel()
            .replay_dead_letter(&faulty, letter.id, &at(40)))
        .ready();
        assert!(
            matches!(replayed, Err(DlqAdminError::StoreUnavailable { .. })),
            "the record lost: {replayed:?}"
        );
        assert_eq!(
            crashed.viewed.holds(&cover("account", 1)),
            Some(2),
            "applied, and 2 after it"
        );
        assert_eq!(crashed.handed_one(), 2, "handed by the replay");
        crashed
    }

    /// A kernel under PARK, as the application serving
    /// the projector runs it.
    fn kernel(&self) -> crate::testing::Attended {
        crate::testing::Attended::new(
            Kernel::new(
                Settings::new(self.registry.clone())
                    .log_with(self.log.clone())
                    .on_retryable(no_retries())
                    .on_handler_failure(OnHandlerFailure::Park),
            )
            .remember_in(Arc::clone(&self.memory)),
        )
    }

    /// The one letter kept.
    fn letter(&self) -> KeptLetter {
        let kept = (crate::DeadLetterStore::kept_letters(&self.store, None, usize::MAX)).ready();
        let kept = kept.unwrap();
        let [letter] = kept.as_slice() else {
            panic!("one letter: {kept:?}");
        };
        letter.clone()
    }

    /// How many times the letter's event, sequence 1, was handed.
    fn handed_one(&self) -> usize {
        self.viewed.handed().iter().filter(|at| **at == 1).count()
    }

    /// The letter settled: one replay, APPLIED, no longer parking the
    /// stream, and its event never handed again.
    fn settled(&self) {
        let letter = self.letter();
        let outcomes: Vec<ReplayOutcome> = letter.replays.iter().map(|r| r.outcome).collect();
        assert_eq!(outcomes, [ReplayOutcome::Applied], "{letter:?}");
        assert_eq!(letter.replays[0].warnings, [], "never resequenced");
        assert_eq!(letter.parks, None, "the park released");
        assert_eq!(self.handed_one(), 2, "never handed again");
        let stream = cover("account", 1);
        assert_eq!(self.viewed.view(&stream), [0, 1, 2], "each once");
    }
}

/// Why (C-1281; decision 14.172): the projector's commit and the replay's
/// record are two commits. A crash between them left the letter
/// unreplayed below the projector's position, so a replay asked again was
/// resequenced (refused REPLAY_NOT_RESEQUENCEABLE, or handed out of
/// order). The replay asked again asks the projector its position first,
/// and settles the letter APPLIED, handing nothing.
#[test]
fn a_replay_asked_after_a_crash_settles_what_the_projector_applied() {
    let crashed = Crashed::new();
    let id = crashed.letter().id;
    let replayed = (crashed
        .kernel()
        .replay_dead_letter(&crashed.store, id, &at(50)))
    .ready();
    let replayed = replayed.expect("replayed");
    let replay = replayed.replay.expect("the replay recorded");
    assert_eq!(
        replay.outcome(),
        angzarr_proto_transport_distributed::v1::ReplayOutcome::Applied
    );
    crashed.settled();
}

/// Why (C-1281; decision 14.172): the letter a crash left unsettled kept
/// its projector DEGRADED for good, since nothing but the replay call
/// recorded a replay. A readiness read settles it from the projector's
/// position: recorded APPLIED, its park released, nothing handed.
#[test]
fn a_readiness_read_after_a_crash_settles_what_the_projector_applied() {
    let crashed = Crashed::new();
    let id = crashed.letter().id;
    let settled = (crashed
        .kernel()
        .settle_replays(&crashed.store, VIEW, &at(50)))
    .ready();
    assert_eq!(settled, Ok(vec![id]));
    crashed.settled();
    let again = (crashed
        .kernel()
        .settle_replays(&crashed.store, VIEW, &at(60)))
    .ready();
    assert_eq!(again, Ok(vec![]), "settled once");
}

/// Why (C-1281; decision 14.168): a readiness read and a replay of one
/// letter are two writers. Each read the letter unreplayed and found the
/// projector past it, so each recorded it APPLIED: two landed replays of
/// one letter, the second a delivery the letter never had. The replay
/// is made to land between the settle's read and its record (the
/// store's interleaving at the replay record), so the race is forced,
/// not waited for. The letter lands once, and the settle, which found it
/// landed, settles nothing.
#[test]
fn a_replay_landing_while_a_readiness_read_settles_the_letter_lands_once() {
    let crashed = Crashed::new();
    let id = crashed.letter().id;
    let faulty = FaultyStore::new(crashed.store.clone());
    let viewed = crashed.viewed.clone();
    faulty.before(At::ReplayRecord, move |store: &MemoryStore| {
        let registry = Arc::new(viewing(&viewed));
        let log = Arc::new(MemoryDeadLetters::new());
        let kernel = crate::testing::Attended::new(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(no_retries())
                .on_handler_failure(OnHandlerFailure::Park),
        ));
        let replayed = (kernel.replay_dead_letter(store, id, &at(45))).ready();
        assert!(replayed.is_ok(), "the other replay: {replayed:?}");
    });
    let settled = (crashed.kernel().settle_replays(&faulty, VIEW, &at(50))).ready();
    assert!(faulty.ran(At::ReplayRecord), "the replay landed meanwhile");
    crashed.settled();
    assert_eq!(settled, Ok(vec![]), "the replay settled it, not the read");
}

/// Why (decisions 14.168 and 14.172): the same race the other way round.
/// A readiness read settles the letter between a replay's read of it and
/// the replay's record, forced by the store's interleaving at the replay
/// record. The replay finds it landed: it is recorded DUPLICATE, as a
/// second replay is, and the letter lands once.
#[test]
fn a_readiness_read_settling_the_letter_while_a_replay_is_asked_leaves_it_duplicate() {
    let crashed = Crashed::new();
    let id = crashed.letter().id;
    let faulty = FaultyStore::new(crashed.store.clone());
    let viewed = crashed.viewed.clone();
    faulty.before(At::ReplayRecord, move |store: &MemoryStore| {
        let registry = Arc::new(viewing(&viewed));
        let log = Arc::new(MemoryDeadLetters::new());
        let kernel = crate::testing::Attended::new(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(no_retries())
                .on_handler_failure(OnHandlerFailure::Park),
        ));
        let settled = (kernel.settle_replays(store, VIEW, &at(45))).ready();
        assert_eq!(settled, Ok(vec![id]), "the other writer settled it");
    });
    let replayed = (crashed.kernel().replay_dead_letter(&faulty, id, &at(50))).ready();
    assert!(faulty.ran(At::ReplayRecord), "the settle landed meanwhile");
    let replay = replayed.expect("replayed").replay.expect("recorded");
    assert_eq!(
        replay.outcome(),
        angzarr_proto_transport_distributed::v1::ReplayOutcome::Duplicate
    );
    let letter = crashed.letter();
    let outcomes: Vec<ReplayOutcome> = letter.replays.iter().map(|r| r.outcome).collect();
    assert_eq!(
        outcomes,
        [ReplayOutcome::Applied, ReplayOutcome::Duplicate],
        "landed once: {letter:?}"
    );
    assert_eq!(letter.parks, None, "the park released");
    assert_eq!(crashed.handed_one(), 2, "never handed again");
}

/// Why: a letter that parks nothing says nothing of whether its event was
/// applied, though the projector's own position is past it; settling it APPLIED would record an event applied that
/// never was.
#[test]
fn a_letter_that_parks_nothing_is_never_settled() {
    let store = MemoryStore::new();
    let viewed = Viewed::default();
    let registry = Arc::new(viewing(&viewed));
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = || {
        crate::testing::Attended::new(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(no_retries()),
        ))
    };
    handled(&store, &registry, nth(1), 1);
    viewed.db().fails_on = Some(1);
    let _answered = (kernel().handle::<Account, _>(&store, nth(2), &at(2))).ready();
    let kept = (crate::DeadLetterStore::kept_letters(&store, None, usize::MAX)).ready();
    crate::toys::unparked(&store, VIEW, &kept.unwrap()[0], &[]);
    let viewed = viewed.applied(&cover("account", 1), &[0, 1]);
    assert_eq!(viewed.holds(&cover("account", 1)), Some(1), "past it");
    let settled = (kernel().settle_replays(&store, VIEW, &at(50))).ready();
    assert_eq!(settled, Ok(vec![]));
    let kept = (kernel().list_dead_letters(&store, None, usize::MAX)).ready();
    let kept = kept.unwrap();
    let [letter] = kept.as_slice() else {
        panic!("one letter: {kept:?}");
    };
    assert_eq!(letter.replays, [], "no replay recorded");
}
