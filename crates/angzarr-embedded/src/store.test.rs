//! [`step_write`]: the one rule every reader's position write follows when
//! the store refuses it, so a policy, a process manager and the bus's
//! tombstone all agree on when a step is done.

use angzarr_ports::memory::MemoryStore;

use super::*;
use crate::toys::{cover, opened, registry};
use crate::v1::AngzarrDeadLetter;

const READER: &str = "reader";

/// Account 1 opened (sequences 0 and 1), `READER`'s position on it at
/// `at`, as another instance left it.
fn store_at(at: u64) -> MemoryStore {
    let store = MemoryStore::new();
    opened(&store, &registry(), 1, 0);
    let account = cover("account", 1);
    let stream = StreamRef::try_from(&account).unwrap();
    let marks = [Mark {
        stream,
        expected: 0,
        next: at,
    }];
    if at > 0 {
        crate::testing::block_on_ready(store.write(Write::marks(READER, &marks))).unwrap();
    }
    store
}

/// `READER`'s advance on account 1 from `held` to `next`.
fn advance(account: &Cover, held: u64, next: u64) -> Advance<'_> {
    Advance {
        handler: READER,
        stream: account,
        held,
        next,
    }
}

/// A dead letter of `READER`'s about account 1 at `sequence`.
fn letter(sequence: u64) -> DeadLetter {
    DeadLetter {
        stream: cover("account", 1),
        at: DeadLetterAt::Sequence(sequence),
        letter: AngzarrDeadLetter {
            source_component: READER.to_string(),
            ..AngzarrDeadLetter::default()
        },
    }
}

/// `READER`'s position on account 1.
fn position(store: &MemoryStore) -> u64 {
    crate::toys::position(store, READER, &cover("account", 1))
}

/// A write whose mark nobody moved lands: the step's own write.
#[test]
fn a_mark_nobody_moved_lands() {
    let store = store_at(0);
    let account = cover("account", 1);
    let advance = advance(&account, 0, 1);
    let stepped = step_mark(&store, &advance);
    let stepped = crate::testing::block_on_ready(stepped).unwrap();
    assert!(matches!(stepped, Stepped::Landed), "{stepped:?}");
    assert_eq!(position(&store), 1);
}

/// Another instance that moved the position to this step's next has done
/// the step: covered, not failed, and the position stays its.
#[test]
fn a_mark_another_instance_moved_to_its_next_is_covered() {
    let store = store_at(1);
    let account = cover("account", 1);
    let advance = advance(&account, 0, 1);
    let stepped = step_mark(&store, &advance);
    let stepped = crate::testing::block_on_ready(stepped).unwrap();
    assert!(matches!(stepped, Stepped::Covered), "{stepped:?}");
    assert_eq!(position(&store), 1);
}

/// Another instance that moved the position short of this step's next did
/// NOT do this step: the refusal is answered, for the caller to re-read and
/// run again; covering it would lose the step.
#[test]
fn a_mark_another_instance_moved_short_of_its_next_is_refused() {
    let store = store_at(1);
    let account = cover("account", 1);
    let advance = advance(&account, 0, 2);
    let stepped = step_mark(&store, &advance);
    let refused = crate::testing::block_on_ready(stepped).unwrap_err();
    assert!(
        matches!(refused, StoreError::PositionMoved { actual: 1, .. }),
        "{refused:?}"
    );
    assert_eq!(position(&store), 1, "nothing of the step's landed");
}

/// A covered step's dead letters are its own failures still: the refused
/// write held them, so they are kept in a write of their own, never lost
/// with the step's other rows.
#[test]
fn a_covered_steps_dead_letters_are_kept() {
    let store = store_at(2);
    let account = cover("account", 1);
    let marks = [advance(&account, 0, 1).mark().unwrap()];
    let letters = [letter(0)];
    let write = Write {
        marks: &marks,
        dead_letters: &letters,
        ..Write::by(READER)
    };
    let stepped = crate::testing::block_on_ready(step_write(&store, write)).unwrap();
    assert!(matches!(stepped, Stepped::Covered), "{stepped:?}");
    let stream = StreamRef::try_from(&account).unwrap();
    let kept = crate::testing::block_on_ready(store.dead_letters(stream)).unwrap();
    assert_eq!(kept, letters, "the step's letter kept");
    assert_eq!(position(&store), 2);
}

/// A write with no mark is never covered: its refusal (a process manager's
/// events at a length another write moved) is the caller's to retry.
#[test]
fn a_write_with_no_mark_is_never_covered() {
    let store = store_at(0);
    let account = cover("account", 1);
    let stream = StreamRef::try_from(&account).unwrap();
    let pages = crate::toys::pages(&store, &account);
    let write = Write::append("account", stream, 0, &pages[..1]);
    let refused = crate::testing::block_on_ready(step_write(&store, write)).unwrap_err();
    assert!(
        matches!(refused, StoreError::Conflict { .. }),
        "{refused:?}"
    );
}

/// A process manager's write appends at the length it read and moves its
/// position; the store refuses the append first. When another instance
/// already moved the position past this step it did the step whole:
/// covered, the step's letters kept, nothing of it appended. The failure
/// mode: the Conflict handed back, so the manager's business code runs
/// again on the new head only to find the step covered there.
#[test]
fn a_stale_append_whose_mark_another_instance_moved_past_is_covered() {
    let store = store_at(1);
    let account = cover("account", 1);
    let stream = StreamRef::try_from(&account).unwrap();
    let pages = crate::toys::pages(&store, &account);
    let marks = [advance(&account, 0, 1).mark().unwrap()];
    let letters = [letter(0)];
    let write = Write {
        events: Some(Append {
            stream,
            expected: 0,
            pages: &pages[..1],
        }),
        marks: &marks,
        dead_letters: &letters,
        ..Write::by(READER)
    };
    let stepped = crate::testing::block_on_ready(step_write(&store, write)).unwrap();
    assert!(matches!(stepped, Stepped::Covered), "{stepped:?}");
    let kept = crate::testing::block_on_ready(store.dead_letters(stream)).unwrap();
    assert_eq!(kept, letters, "the step's letter kept");
    let after = crate::toys::pages(&store, &account);
    assert_eq!(after, pages, "nothing appended");
    assert_eq!(position(&store), 1);
}

/// A stale append whose position nobody moved past this step is a race
/// the step has yet to win: the Conflict is the caller's, to re-read and
/// run again. Covering it would lose the step.
#[test]
fn a_stale_append_whose_mark_nobody_moved_is_refused() {
    let store = store_at(0);
    let account = cover("account", 1);
    let stream = StreamRef::try_from(&account).unwrap();
    let pages = crate::toys::pages(&store, &account);
    let marks = [advance(&account, 0, 1).mark().unwrap()];
    let write = Write {
        events: Some(Append {
            stream,
            expected: 0,
            pages: &pages[..1],
        }),
        marks: &marks,
        ..Write::by(READER)
    };
    let refused = crate::testing::block_on_ready(step_write(&store, write)).unwrap_err();
    assert!(
        matches!(refused, StoreError::Conflict { .. }),
        "{refused:?}"
    );
    assert_eq!(position(&store), 0, "nothing of the step's landed");
}

/// Another reader of account 1, beside [`READER`].
const OTHER: &str = "other";

/// A dead letter of `component`'s about account 1 at `sequence`.
fn letter_of(component: &str, sequence: u64) -> DeadLetter {
    DeadLetter {
        letter: AngzarrDeadLetter {
            source_component: component.to_string(),
            ..AngzarrDeadLetter::default()
        },
        ..letter(sequence)
    }
}

/// The components of each write's letters, in the order written: a write
/// keeping none left out.
fn letter_writes(store: &angzarr_ports::faulty::FaultyStore<MemoryStore>) -> Vec<Vec<String>> {
    (store.writes().into_iter())
        .filter(|write| !write.letters.is_empty())
        .map(|write| (write.letters.into_iter()).map(|l| l.2).collect())
        .collect()
}

/// A write holds one component's rows only: letters of several
/// components are kept one write per run of a component, a component's
/// run in one write, never another's letter in it (the store keys it to
/// its writer) and never a write per letter.
#[test]
fn letters_are_kept_in_one_write_per_component() {
    let store = angzarr_ports::faulty::FaultyStore::new(MemoryStore::new());
    let letters = [
        letter_of(READER, 0),
        letter_of(READER, 1),
        letter_of(OTHER, 2),
    ];
    crate::testing::block_on_ready(write_owned_letters(&store, &letters)).unwrap();
    assert_eq!(
        letter_writes(&store),
        [vec![READER, READER], vec![OTHER]],
        "one write per component's run"
    );
}

/// A step's positions of several readers are each reader's own write, its
/// mark conditional on its own position: the readers' marks in one write
/// would put one reader's position under another's name.
#[test]
fn each_readers_positions_are_its_own_write() {
    let store = store_at(0);
    let account = cover("account", 1);
    let log = crate::MemoryDeadLetters::new();
    let letters = CallLetters::new(&log, None);
    let mut port = StorePort::new(&store, &letters, None);
    let positions = [
        advance(&account, 0, 1),
        Advance {
            handler: OTHER,
            ..advance(&account, 0, 2)
        },
    ];
    crate::testing::block_on_ready(port.write_positions(&positions)).unwrap();
    assert_eq!(position(&store), 1);
    assert_eq!(crate::toys::position(&store, OTHER, &account), 2);
}

/// A step's entry cleared: its owner's letters land in the clear's own
/// write, another component's (the target's) each in a write of their
/// own, first. A crash between them leaves the entry pending with the
/// target's letter kept, never an entry cleared without the owner's.
#[test]
fn a_clear_keeps_its_owners_letters_and_others_first() {
    let store = angzarr_ports::faulty::FaultyStore::new(store_at(0));
    let account = cover("account", 1);
    let log = crate::MemoryDeadLetters::new();
    let letters = CallLetters::new(&log, None);
    for component in [READER, OTHER] {
        crate::DeadLetterLog::letter(
            &letters,
            &AngzarrDeadLetter {
                source_component: component.to_string(),
                ..AngzarrDeadLetter::default()
            },
        );
    }
    let mut port = StorePort::new(&store, &letters, None);
    let id = angzarr_ports::Uuid::try_from(&crate::toys::command_id(1)).unwrap();
    let cleared = port.clear_entry(READER, &id, Some((&account, 0)));
    crate::testing::block_on_ready(cleared).unwrap();
    assert_eq!(letter_writes(&store), [vec![OTHER], vec![READER]]);
    let last = store.writes().pop().unwrap();
    assert_eq!(last.letters.len(), 1, "the clear holds its owner's letter");
}

/// What `stepped` came to, run under a [`crate::testing::Logged`]: its
/// answer and the contention refusals it logged.
fn logged_step<T>(
    stepped: impl std::future::Future<Output = T>,
) -> (T, Vec<crate::toys::Contended>) {
    let logged = crate::testing::Logged::new();
    let answer = tracing::dispatcher::with_default(&logged.dispatch(), || {
        crate::testing::block_on_ready(stepped)
    });
    (answer, crate::toys::contended(&logged))
}

const POSITION_MOVED: &str = "angzarr-ports-store-position-moved";
const CONFLICT: &str = "angzarr-ports-store-conflict";

/// The owner's ruling: a write refused for contention is logged at warn.
/// A mark another instance covered is the loser's result discarded: it
/// must say who lost, on which stream, what it expected and that it was
/// covered, or two processes doing the same work leave no trace.
#[test]
fn a_covered_mark_is_logged_at_warn() {
    let store = store_at(1);
    let account = cover("account", 1);
    let (stepped, logged) = logged_step(step_mark(&store, &advance(&account, 0, 1)));
    assert!(matches!(stepped, Ok(Stepped::Covered)), "{stepped:?}");
    let covered =
        crate::toys::Contended::warned(READER, &account, (0, 1), POSITION_MOVED, "covered");
    assert_eq!(logged, [covered]);
}

/// A mark moved short of the step's next is answered to the caller, which
/// runs the step again or fails: the refusal is logged at warn as
/// answered, never silent.
#[test]
fn an_answered_mark_refusal_is_logged_at_warn() {
    let store = store_at(1);
    let account = cover("account", 1);
    let (stepped, logged) = logged_step(step_mark(&store, &advance(&account, 0, 2)));
    assert!(stepped.is_err(), "{stepped:?}");
    let answered =
        crate::toys::Contended::warned(READER, &account, (0, 1), POSITION_MOVED, "answered");
    assert_eq!(logged, [answered]);
}

/// A stale append another instance covered (a process manager's step done
/// by another process) is logged at warn as covered, naming the stream
/// appended to and the length it expected.
#[test]
fn a_covered_stale_append_is_logged_at_warn() {
    let store = store_at(1);
    let account = cover("account", 1);
    let stream = StreamRef::try_from(&account).unwrap();
    let pages = crate::toys::pages(&store, &account);
    let marks = [advance(&account, 0, 1).mark().unwrap()];
    let write = Write {
        events: Some(Append {
            stream,
            expected: 0,
            pages: &pages[..1],
        }),
        marks: &marks,
        ..Write::by(READER)
    };
    let (stepped, logged) = logged_step(step_write(&store, write));
    assert!(matches!(stepped, Ok(Stepped::Covered)), "{stepped:?}");
    let covered = crate::toys::Contended::warned(READER, &account, (0, 2), CONFLICT, "covered");
    assert_eq!(logged, [covered]);
}

/// A stale append nobody covered is answered to the caller, which runs it
/// again under the race re-run cap: logged at warn as answered.
#[test]
fn an_answered_stale_append_is_logged_at_warn() {
    let store = store_at(0);
    let account = cover("account", 1);
    let stream = StreamRef::try_from(&account).unwrap();
    let pages = crate::toys::pages(&store, &account);
    let write = Write::append("account", stream, 0, &pages[..1]);
    let (stepped, logged) = logged_step(step_write(&store, write));
    assert!(stepped.is_err(), "{stepped:?}");
    let answered =
        crate::toys::Contended::warned("account", &account, (0, 2), CONFLICT, "answered");
    assert_eq!(logged, [answered]);
}

/// A write that lands logs no contention: the warning is for a lost race
/// only, or it would drown the ones that matter.
#[test]
fn a_landed_write_logs_no_contention() {
    let store = store_at(0);
    let account = cover("account", 1);
    let (stepped, logged) = logged_step(step_mark(&store, &advance(&account, 0, 1)));
    assert!(matches!(stepped, Ok(Stepped::Landed)), "{stepped:?}");
    assert_eq!(logged, []);
}
