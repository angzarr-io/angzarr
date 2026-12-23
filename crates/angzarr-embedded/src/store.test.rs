//! [`step_write`]: the one rule every reader's position write follows when
//! the store refuses it, so a policy, a process manager and the bus's
//! tombstone all agree on when a step is done.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_ports::memory::MemoryStore;
use angzarr_ports::metrics::Recorder;

use super::*;
use crate::publish::Publishing;
use crate::toys::{cover, opened, registry, BrokerDown};
use crate::v1::AngzarrDeadLetter;

const READER: &str = "reader";

/// Account 1 opened (sequences 0 and 1), `READER`'s position on it at
/// `at`, as another instance left it.
fn store_at(at: u64) -> MemoryStore {
    let store = MemoryStore::new();
    opened(&store, &Arc::new(registry()), 1, 0);
    let account = cover("account", 1);
    let stream = StreamRef::try_from(&account).unwrap();
    let marks = [Mark {
        stream,
        expected: 0,
        next: at,
        waiting: None,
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
        unfinished: false,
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
            snapshot: None,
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
            snapshot: None,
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
    let cleared = port.clear_entry(READER, &id, (Some((&account, 0)), None), false);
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
const STATE_MOVED: &str = "angzarr-ports-store-reactor-state-moved";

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
            snapshot: None,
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

/// Why: two copies of a reactor answering at once is contention as two
/// marks are, and its loser's write, which moves no position, is never
/// covered: it is answered to the caller, to run again on the state the
/// other left, and logged, or the race leaves no trace.
#[test]
fn an_answered_stale_reactor_state_is_logged_at_warn() {
    let store = store_at(0);
    let account = cover("account", 1);
    let state = angzarr_ports::angzarr_proto::v1::Snapshot::default();
    let write = Write {
        reactor_state: Some(angzarr_ports::StateWrite {
            stream: StreamRef::try_from(&account).unwrap(),
            expected: 0,
            state: &state,
        }),
        ..Write::by(READER)
    };
    let (first, logged) = logged_step(step_write(&store, write));
    assert!(matches!(first, Ok(Stepped::Landed)), "{first:?}");
    assert_eq!(logged, []);
    let (second, logged) = logged_step(step_write(&store, write));
    assert!(second.is_err(), "{second:?}");
    let answered =
        crate::toys::Contended::warned(READER, &account, (0, 1), STATE_MOVED, "answered");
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

// ------------------------------------------- publishing after the commit

/// A broker whose first `failing` publishes fail ([`BrokerDown`], at the
/// first page's sequence) and whose others succeed: each publish kept, its
/// stream and sequences.
struct Broker {
    failing: usize,
    tried: Mutex<Vec<(Cover, Vec<u64>)>>,
}

impl Broker {
    fn failing(failing: usize) -> Broker {
        Broker {
            failing,
            tried: Mutex::default(),
        }
    }

    /// How many publishes it was handed.
    fn tried(&self) -> usize {
        self.tried.lock().unwrap().len()
    }
}

impl angzarr_bus::Publish for Broker {
    type Error = BrokerDown;

    fn publish<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [angzarr_ports::Page],
    ) -> impl Future<Output = Result<(), BrokerDown>> + angzarr_ports::MaybeSend + 'a {
        let sequences: Vec<u64> = pages
            .iter()
            .map(angzarr_ports::Page::plain_sequence)
            .collect();
        let mut tried = self.tried.lock().unwrap();
        let fails = tried.len() < self.failing;
        tried.push((stream.clone(), sequences));
        std::future::ready(match fails {
            true => Err(BrokerDown::at(pages[0].plain_sequence())),
            false => Ok(()),
        })
    }
}

/// A timer the test releases: the `n`th wait asked of it (from 1) ends
/// once the test has released `n` waits, never on its own. Every jitter
/// draw is `draw`.
struct Released {
    asked: Mutex<Vec<Duration>>,
    released: Mutex<usize>,
    draw: f64,
}

impl Released {
    fn drawing(draw: f64) -> Released {
        Released {
            asked: Mutex::default(),
            released: Mutex::new(0),
            draw,
        }
    }

    /// The next wait asked ends.
    fn release(&self) {
        *self.released.lock().unwrap() += 1;
    }

    /// Every wait asked, in order.
    fn asked(&self) -> Vec<Duration> {
        self.asked.lock().unwrap().clone()
    }
}

impl crate::Time for Released {
    fn sleep(&self, backoff: Duration) -> angzarr_ports::BoxFuture<'_, ()> {
        let nth = {
            let mut asked = self.asked.lock().unwrap();
            asked.push(backoff);
            asked.len()
        };
        Box::pin(std::future::poll_fn(move |_| {
            match *self.released.lock().unwrap() >= nth {
                true => Poll::Ready(()),
                false => Poll::Pending,
            }
        }))
    }

    fn draw(&self) -> f64 {
        self.draw
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::EPOCH
    }
}

/// Two retries, from 10 ms, doubling, at most 1 s apart, each wait moved
/// up to half of it either side at random.
fn two_retries() -> crate::OnRetryable {
    crate::OnRetryable {
        max_retries: 2,
        backoff: crate::Backoff {
            initial: Duration::from_millis(10),
            multiplier: 2.0,
            max: Duration::from_secs(1),
            jitter: 0.5,
        },
        ..crate::OnRetryable::default()
    }
}

/// Publishing to `broker`, retried as `retry` says on `wait`, counted by
/// `metrics`.
fn publishing<'a>(
    broker: &'a Broker,
    retry: crate::OnRetryable,
    wait: &'a Released,
    metrics: &'a Recorder,
) -> Publishing<'a> {
    Publishing {
        to: broker,
        retry,
        time: wait,
        metrics,
    }
}

/// An empty store, and account 1's opening pages (sequences 0 and 1) to
/// commit to it.
fn committing() -> (MemoryStore, Cover, Vec<EventPage>) {
    let opened_elsewhere = MemoryStore::new();
    opened(&opened_elsewhere, &Arc::new(registry()), 1, 0);
    let account = cover("account", 1);
    let pages = crate::toys::pages(&opened_elsewhere, &account);
    (MemoryStore::new(), account, pages)
}

/// `future` polled once, by no one's waker: the test drives it.
fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

/// `future` driven to its end, each wait it asks of `wait` released as it
/// asks it: how many times it was left pending.
fn released<F: Future>(mut future: Pin<&mut F>, wait: &Released) -> (F::Output, usize) {
    for pending in 0..100 {
        if let Poll::Ready(answer) = poll_once(future.as_mut()) {
            return (answer, pending);
        }
        wait.release();
    }
    panic!("never ended");
}

/// The owner's ruling (2026-12-13): a broker that fails a publish once (a
/// reconnect, a moment's backlog) is tried again after the kernel's
/// backoff, waited out on the kernel's timer while the commit stands, and
/// a publish that then succeeds is no failure: nothing is reported or
/// counted, or an operator would chase a publish that was delivered.
#[test]
fn a_publish_that_fails_once_is_tried_again_after_its_backoff_and_reports_nothing() {
    let (store, account, pages) = committing();
    let (broker, wait, metrics) = (Broker::failing(1), Released::drawing(0.5), Recorder::new());
    let log = crate::MemoryDeadLetters::new();
    let letters = CallLetters::new(&log, None);
    let publish = publishing(&broker, two_retries(), &wait, &metrics);
    let mut port = StorePort::new(&store, &letters, Some(publish));
    let logged = crate::testing::Logged::new();
    let mut write =
        std::pin::pin!(logged.during(port.write(&account, 0, (&pages, StepState::NONE), &[])));
    assert!(poll_once(write.as_mut()).is_pending(), "its backoff waited");
    assert_eq!(
        crate::toys::pages(&store, &account),
        pages,
        "committed first"
    );
    assert_eq!(broker.tried(), 1, "the first attempt failed");
    assert_eq!(wait.asked(), [Duration::from_millis(10)]);
    wait.release();
    let Poll::Ready(answered) = poll_once(write.as_mut()) else {
        panic!("published on its retry");
    };
    assert_eq!(answered.unwrap(), 2, "the stream's new length");
    assert_eq!(broker.tried(), 2, "the retry succeeded");
    assert_eq!(wait.asked().len(), 1, "one wait");
    assert_eq!(logged.of(crate::log::PUBLISH), [], "nothing reported");
    assert_eq!(metrics.measures(), [], "nothing counted");
}

/// The owner's ruling (2026-12-13): a broker that keeps failing is tried
/// the kernel's cap of times (the first and `max_retries` more), then
/// given up and reported once, never at an attempt before the last:
/// logged at error under [`crate::log::PUBLISH`], naming the stream, the
/// first and last sequence not published, the attempts and the broker's
/// error (its code, and its code and args), and counted once by aggregate
/// and code. The commit stands: the step answers its new length.
#[test]
fn a_publish_that_keeps_failing_is_given_up_at_the_cap_and_reported_once() {
    let (store, account, pages) = committing();
    let (broker, wait, metrics) = (
        Broker::failing(usize::MAX),
        Released::drawing(0.5),
        Recorder::new(),
    );
    let log = crate::MemoryDeadLetters::new();
    let letters = CallLetters::new(&log, None);
    let publish = publishing(&broker, two_retries(), &wait, &metrics);
    let mut port = StorePort::new(&store, &letters, Some(publish));
    let logged = crate::testing::Logged::new();
    let mut write =
        std::pin::pin!(logged.during(port.write(&account, 0, (&pages, StepState::NONE), &[])));
    for attempt in 1..=2 {
        assert!(
            poll_once(write.as_mut()).is_pending(),
            "attempt {attempt} waited out"
        );
        assert_eq!(broker.tried(), attempt);
        assert_eq!(logged.of(crate::log::PUBLISH), [], "not yet given up");
        assert_eq!(metrics.measures(), [], "not yet counted");
        wait.release();
    }
    let Poll::Ready(answered) = poll_once(write.as_mut()) else {
        panic!("given up at the cap");
    };
    assert_eq!(answered.unwrap(), 2, "the commit stands");
    assert_eq!(crate::toys::pages(&store, &account), pages);
    assert_eq!(broker.tried(), 3, "the first attempt and two retries");
    let given_up = logged.of(crate::log::PUBLISH);
    assert_eq!(given_up.len(), 1, "reported once: {given_up:?}");
    let event = &given_up[0];
    assert_eq!(event.level, tracing::Level::ERROR);
    let field = |name: &str| event.field(name).unwrap_or_default().to_string();
    assert_eq!(
        field(crate::log::STREAM),
        crate::error::cover_text(&account)
    );
    assert_eq!(field(crate::log::FIRST), "0");
    assert_eq!(field(crate::log::LAST), "1");
    assert_eq!(field(crate::log::ATTEMPTS), "3");
    assert_eq!(field(crate::log::REASON), BrokerDown::CODE);
    assert_eq!(field(crate::log::ERROR), "toy-broker-down sequence=0");
    assert_eq!(metrics.publish_failures("account", BrokerDown::CODE), 1);
    assert_eq!(metrics.measures().len(), 1, "counted once");
}

/// A retry of a publish waits what the kernel's retry settings say
/// ([`crate::OnRetryable::backoff`], the backoff every retry of the
/// kernel's waits), its jitter drawn from the kernel's timer: retry `n`
/// (from 0) waits `initial * multiplier^n`, at most `max`, moved either
/// side by up to `jitter` of it (here a draw of 0.25 at a jitter of 0.5:
/// a quarter off). A retry at once would hammer a broker that is
/// down; one on a clock of its own would wait where the host cannot see
/// or stop it.
#[test]
fn each_retry_of_a_publish_waits_the_kernels_backoff_on_its_timer() {
    let (store, account, pages) = committing();
    let (broker, wait, metrics) = (
        Broker::failing(usize::MAX),
        Released::drawing(0.25),
        Recorder::new(),
    );
    let retry = crate::OnRetryable {
        max_retries: 3,
        backoff: crate::Backoff {
            max: Duration::from_millis(30),
            ..two_retries().backoff
        },
        ..two_retries()
    };
    let log = crate::MemoryDeadLetters::new();
    let letters = CallLetters::new(&log, None);
    let mut port = StorePort::new(
        &store,
        &letters,
        Some(publishing(&broker, retry, &wait, &metrics)),
    );
    let write = std::pin::pin!(port.write(&account, 0, (&pages, StepState::NONE), &[]));
    let (answered, pending) = released(write, &wait);
    assert!(answered.is_ok(), "{answered:?}");
    assert_eq!(pending, 3, "one wait per retry");
    let micros: Vec<u128> = (wait.asked().iter())
        .map(|waited| (waited.as_nanos() + 500) / 1_000)
        .collect();
    assert_eq!(
        micros,
        [7_500, 15_000, 22_500],
        "10, 20, then 30 (the max) ms, each less a quarter"
    );
    let backoffs: Vec<Duration> = (0..3).map(|n| retry.backoff.delay(n, 0.25)).collect();
    assert_eq!(wait.asked(), backoffs, "the kernel's own backoff");
}

/// A publish the broker takes is the path every commit takes: reporting
/// or counting it would bury the failures, and a wait would hold every
/// command's answer for nothing.
#[test]
fn a_publish_the_broker_takes_reports_nothing_and_waits_for_nothing() {
    let (store, account, pages) = committing();
    let (broker, wait, metrics) = (Broker::failing(0), Released::drawing(0.5), Recorder::new());
    let log = crate::MemoryDeadLetters::new();
    let letters = CallLetters::new(&log, None);
    let publish = publishing(&broker, two_retries(), &wait, &metrics);
    let mut port = StorePort::new(&store, &letters, Some(publish));
    let logged = crate::testing::Logged::new();
    let mut write =
        std::pin::pin!(logged.during(port.write(&account, 0, (&pages, StepState::NONE), &[])));
    let Poll::Ready(answered) = poll_once(write.as_mut()) else {
        panic!("published at once");
    };
    assert_eq!(answered.unwrap(), 2);
    assert_eq!(broker.tried(), 1);
    assert_eq!(wait.asked(), [], "no wait");
    assert_eq!(logged.of(crate::log::PUBLISH), [], "nothing reported");
    assert_eq!(metrics.measures(), [], "nothing counted");
}

/// A process manager's step writes its events through a write of its own
/// ([`StorePort::write_managed`]): its publish is retried and, given up,
/// reported once as a command's is, or a process manager's events would
/// go unpublished with no trace.
#[test]
fn a_process_managers_publish_given_up_is_reported_once() {
    let (store, account, pages) = committing();
    let (broker, wait, metrics) = (
        Broker::failing(usize::MAX),
        Released::drawing(0.5),
        Recorder::new(),
    );
    let log = crate::MemoryDeadLetters::new();
    let letters = CallLetters::new(&log, None);
    let publish = publishing(&broker, two_retries(), &wait, &metrics);
    let mut port = StorePort::new(&store, &letters, Some(publish));
    let logged = crate::testing::Logged::new();
    let managed = port.write_managed(
        READER,
        (&account, 0, &pages, StepState::NONE),
        None,
        (&[], &[]),
    );
    let write = std::pin::pin!(logged.during(managed));
    let (stepped, pending) = released(write, &wait);
    assert!(matches!(stepped, Ok(Stepped::Landed)), "{stepped:?}");
    assert_eq!((broker.tried(), pending), (3, 2), "tried at the cap");
    assert_eq!(logged.of(crate::log::PUBLISH).len(), 1, "reported once");
    assert_eq!(metrics.publish_failures("account", BrokerDown::CODE), 1);
}
