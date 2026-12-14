//! The conformance suite every backing passes (feature `contract`): each
//! check a function over a [`Bit`] (the backing's built-in test: how it
//! makes a fresh queue and another consumer of it, its clock, and what it
//! dead-lettered), and [`queue_contract!`](crate::queue_contract) stamping
//! one test per check in the backing's own tests. A backing enables the
//! feature for its tests (under dev-dependencies).
//!
//! A CRASH is a consumer dropped holding claims: a process that dies
//! leaves a Maildir's claims exactly so, and the memory queue mirrors it.

use std::sync::{Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::{block_on, Clock, Delivery, Guarantee, Next, Queue, QueueError, Settle, Settled};

/// The suite's clock: it stands still until a check moves it.
#[derive(Debug)]
pub struct TestClock(Mutex<SystemTime>);

impl TestClock {
    /// A clock at `nanos` after the Unix epoch.
    pub fn at(nanos: u64) -> std::sync::Arc<TestClock> {
        std::sync::Arc::new(TestClock(Mutex::new(at(nanos))))
    }

    /// Set it to `nanos` after the Unix epoch.
    pub fn set(&self, nanos: u64) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = at(nanos);
    }

    /// Move it on by `by`.
    pub fn advance(&self, by: Duration) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) += by;
    }
}

impl Clock for TestClock {
    fn now(&self) -> SystemTime {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The time `nanos` after the Unix epoch.
pub fn at(nanos: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_nanos(nanos)
}

/// The delivery `try_next` handed, which must be one, and its token.
pub fn delivery<T: std::fmt::Debug, M: std::fmt::Debug>(
    next: Option<Next<T, M>>,
) -> (T, Delivery<M>) {
    match next {
        Some(Next::Delivery(token, delivery)) => (token, delivery),
        other => panic!("expected a delivery, got {other:?}"),
    }
}

/// A backing's built-in test.
pub trait Bit {
    /// The backing, its bodies strings.
    type Q: Queue<String>;

    /// A fresh queue under `guarantee`: its first consumer.
    fn create(&self, guarantee: Guarantee) -> Result<Self::Q, QueueError>;

    /// Another consumer of the queue [`Bit::create`] made.
    fn open(&self, guarantee: Guarantee) -> Result<Self::Q, QueueError>;

    /// The queue's clock.
    fn clock(&self) -> &TestClock;

    /// The keys of the entries dead-lettered, kept, by sequence.
    fn dead(&self) -> Vec<String>;
}

/// The body every check puts under `key`.
fn body(key: &str) -> String {
    format!("body of {key}")
}

/// Put `key` in `ordering_key`'s sequence.
fn put<Q: Queue<String>>(queue: &Q, key: &str, ordering_key: Option<&str>) -> u64 {
    block_on(queue.put(key, ordering_key, &body(key))).expect("put")
}

/// The next entry, which must be a delivery.
fn claim<Q: Queue<String>>(queue: &Q) -> (Q::Token, Delivery<String>) {
    delivery(block_on(queue.try_next()).expect("no error"))
}

/// That nothing is claimable now.
fn nothing<Q: Queue<String>>(queue: &Q) {
    match block_on(queue.try_next()).expect("no error") {
        None => {}
        Some(Next::Delivery(_, d) | Next::Unconfirmed(_, d)) => {
            panic!("expected nothing, got {}", d.key)
        }
        Some(Next::Unreadable(u)) => panic!("expected nothing, got {u}"),
    }
}

/// Settle `token` as `settle`.
fn settle<Q: Queue<String>>(queue: &Q, token: Q::Token, settle: Settle) -> Settled {
    block_on(queue.settle(token, settle)).expect("settled")
}

/// Claim and handle every claimable entry: their keys, in claim order.
fn handled<Q: Queue<String>>(queue: &Q) -> Vec<String> {
    let mut keys = Vec::new();
    while let Some(next) = block_on(queue.try_next()).expect("no error") {
        let (token, delivery) = delivery(Some(next));
        settle(queue, token, Settle::Handled);
        keys.push(delivery.key);
    }
    keys
}

const BOTH: [Guarantee; 2] = [Guarantee::AtLeastOnce, Guarantee::AtMostOnce];

/// WHY: the queue's first promise: entries are claimed in the order they
/// were put.
pub fn claims_go_oldest_first(bit: &impl Bit) {
    let queue = bit.create(Guarantee::AtLeastOnce).expect("created");
    for key in ["k1", "k2", "k3"] {
        put(&queue, key, None);
    }
    assert_eq!(handled(&queue), ["k1", "k2", "k3"]);
}

/// WHY: the order is the queue's sequence, never the host's clock: a
/// clock stepped back does not reorder what was put.
pub fn the_clock_never_decides_the_order(bit: &impl Bit) {
    let queue = bit.create(Guarantee::AtLeastOnce).expect("created");
    bit.clock().set(10_000);
    put(&queue, "first", Some("a"));
    bit.clock().set(5_000);
    put(&queue, "second", Some("a"));
    assert_eq!(handled(&queue), ["first", "second"]);
}

/// WHY: a delivery carries what was put (key, ordering key, body), its
/// place, the clock's time at the put, and no earlier delivery.
pub fn a_delivery_holds_what_was_put(bit: &impl Bit) {
    let queue = bit.create(Guarantee::AtLeastOnce).expect("created");
    bit.clock().set(1_765_584_000_123_456_789);
    assert_eq!(put(&queue, "k", Some("session-a")), 1);
    assert_eq!(put(&queue, "j", None), 2);
    let (_, first) = claim(&queue);
    assert_eq!(
        first,
        Delivery {
            key: "k".to_string(),
            ordering_key: Some("session-a".to_string()),
            attempt: 0,
            sequence: 1,
            time: at(1_765_584_000_123_456_789),
            body: body("k"),
        }
    );
    let (_, second) = claim(&queue);
    assert_eq!((second.ordering_key, second.sequence), (None, 2));
}

/// WHY: the guarantee is the queue's, readable from any consumer.
pub fn a_queue_reports_its_guarantee(bit: &impl Bit) {
    let queue = bit.create(Guarantee::AtMostOnce).expect("created");
    assert_eq!(queue.guarantee(), Guarantee::AtMostOnce);
    let other = bit.open(Guarantee::AtMostOnce).expect("opened");
    assert_eq!(other.guarantee(), Guarantee::AtMostOnce);
}

/// WHY: head of line: while an entry is claimed and not settled, nothing
/// later of its ordering key is handed.
pub fn a_claimed_entry_blocks_its_ordering_key(bit: &impl Bit) {
    let queue = bit.create(Guarantee::AtLeastOnce).expect("created");
    put(&queue, "a1", Some("a"));
    put(&queue, "a2", Some("a"));
    let (token, first) = claim(&queue);
    assert_eq!(first.key, "a1");
    nothing(&queue);
    settle(&queue, token, Settle::Handled);
    assert_eq!(handled(&queue), ["a2"]);
}

/// WHY: one stuck sequence must not stop the others: a later entry of
/// another ordering key is handed while one key is blocked.
pub fn a_later_entry_of_another_key_passes_a_blocked_one(bit: &impl Bit) {
    let queue = bit.create(Guarantee::AtLeastOnce).expect("created");
    put(&queue, "a1", Some("a"));
    put(&queue, "a2", Some("a"));
    put(&queue, "b1", Some("b"));
    let (token, _) = claim(&queue);
    let (b, passed) = claim(&queue);
    assert_eq!(passed.key, "b1");
    settle(&queue, b, Settle::Handled);
    nothing(&queue);
    settle(&queue, token, Settle::Handled);
    assert_eq!(handled(&queue), ["a2"]);
}

/// WHY: entries put with no ordering key are one sequence of their own:
/// blocked together, passed by the keyed ones.
pub fn entries_without_an_ordering_key_are_one_sequence(bit: &impl Bit) {
    let queue = bit.create(Guarantee::AtLeastOnce).expect("created");
    put(&queue, "n1", None);
    put(&queue, "n2", None);
    put(&queue, "a1", Some("a"));
    let (token, first) = claim(&queue);
    assert_eq!(first.key, "n1");
    let (a, passed) = claim(&queue);
    assert_eq!(passed.key, "a1");
    nothing(&queue);
    settle(&queue, a, Settle::Handled);
    settle(&queue, token, Settle::Handled);
    assert_eq!(handled(&queue), ["n2"]);
}

/// WHY: `Handled` spends an entry: it is never handed again, to this
/// consumer or another.
pub fn handled_spends_the_entry(bit: &impl Bit) {
    for guarantee in BOTH {
        let queue = bit.create(guarantee).expect("created");
        put(&queue, "k", None);
        let (token, _) = claim(&queue);
        assert_eq!(settle(&queue, token, Settle::Handled), Settled::Spent);
        nothing(&queue);
        nothing(&bit.open(guarantee).expect("opened"));
    }
}

/// WHY: an entry not delivered (ctxloom's "refused, never sent") goes back
/// IN ITS PLACE under either guarantee: handed again before anything later
/// of its key, its attempt one more.
pub fn held_goes_back_in_its_place(bit: &impl Bit) {
    for guarantee in BOTH {
        let queue = bit.create(guarantee).expect("created");
        put(&queue, "a1", Some("a"));
        put(&queue, "a2", Some("a"));
        let (token, _) = claim(&queue);
        assert_eq!(
            settle(&queue, token, Settle::Held { after: None }),
            Settled::Held
        );
        let (token, again) = claim(&queue);
        assert_eq!(
            (again.key.as_str(), again.attempt),
            ("a1", 1),
            "{guarantee:?}"
        );
        settle(&queue, token, Settle::Held { after: None });
        let (token, third) = claim(&queue);
        assert_eq!(
            (third.key.as_str(), third.attempt),
            ("a1", 2),
            "{guarantee:?}"
        );
        settle(&queue, token, Settle::Handled);
        let (_, next) = claim(&queue);
        assert_eq!(
            (next.key.as_str(), next.attempt),
            ("a2", 0),
            "{guarantee:?}"
        );
    }
}

/// WHY: a hold with `after` is claimable no earlier than `after` from the
/// settle, and its key stays blocked until then; other keys pass it.
pub fn a_hold_is_claimable_no_earlier_than_after(bit: &impl Bit) {
    let queue = bit.create(Guarantee::AtLeastOnce).expect("created");
    put(&queue, "a1", Some("a"));
    put(&queue, "a2", Some("a"));
    put(&queue, "b1", Some("b"));
    let (token, _) = claim(&queue);
    settle(
        &queue,
        token,
        Settle::Held {
            after: Some(Duration::from_secs(10)),
        },
    );
    assert_eq!(handled(&queue), ["b1"]);
    bit.clock().advance(Duration::from_secs(9));
    nothing(&queue);
    bit.clock().advance(Duration::from_secs(1));
    let (_, again) = claim(&queue);
    assert_eq!((again.key.as_str(), again.attempt), ("a1", 1));
}

/// WHY: a dead letter is given up, never delivered again, and KEPT; its
/// key goes on.
pub fn dead_lettered_is_kept_and_never_delivered_again(bit: &impl Bit) {
    for guarantee in BOTH {
        let queue = bit.create(guarantee).expect("created");
        put(&queue, "a1", Some("a"));
        put(&queue, "a2", Some("a"));
        let (token, _) = claim(&queue);
        assert_eq!(
            settle(&queue, token, Settle::DeadLettered),
            Settled::DeadLettered
        );
        assert_eq!(handled(&queue), ["a2"]);
        assert_eq!(bit.dead(), ["a1"]);
    }
}

/// WHY: at most once: a delivery that may have arrived is spent, with the
/// notice, and never sent again; its key goes on.
pub fn unconfirmed_under_at_most_once_is_spent_with_a_notice(bit: &impl Bit) {
    let queue = bit.create(Guarantee::AtMostOnce).expect("created");
    put(&queue, "a1", Some("a"));
    put(&queue, "a2", Some("a"));
    let (token, _) = claim(&queue);
    assert_eq!(
        settle(&queue, token, Settle::Unconfirmed),
        Settled::SpentUnconfirmed
    );
    assert_eq!(handled(&queue), ["a2"]);
}

/// WHY: at least once: a delivery that may not have arrived is held in
/// place and sent again; the receiver drops it if it had arrived.
pub fn unconfirmed_under_at_least_once_is_held_in_place(bit: &impl Bit) {
    let queue = bit.create(Guarantee::AtLeastOnce).expect("created");
    put(&queue, "a1", Some("a"));
    put(&queue, "a2", Some("a"));
    let (token, _) = claim(&queue);
    assert_eq!(settle(&queue, token, Settle::Unconfirmed), Settled::Held);
    let (_, again) = claim(&queue);
    assert_eq!((again.key.as_str(), again.attempt), ("a1", 1));
}

/// WHY: at least once survives a crash: an entry claimed by a consumer
/// that died is delivered again, first of its key, its attempt one more.
pub fn a_crash_under_at_least_once_redelivers_first(bit: &impl Bit) {
    let first = bit.create(Guarantee::AtLeastOnce).expect("created");
    put(&first, "b1", Some("b"));
    put(&first, "a1", Some("a"));
    put(&first, "a2", Some("a"));
    let (b, _) = claim(&first);
    claim(&first);
    settle(&first, b, Settle::Handled);
    drop(first);
    let second = bit.open(Guarantee::AtLeastOnce).expect("opened");
    let (token, again) = claim(&second);
    assert_eq!((again.key.as_str(), again.attempt), ("a1", 1));
    nothing(&second);
    settle(&second, token, Settle::Handled);
    assert_eq!(handled(&second), ["a2"]);
}

/// WHY: at most once survives a crash: an entry claimed by a consumer that
/// died may have been sent, so it is reported Unconfirmed, blocks its key
/// until settled, and is NEVER sent again.
pub fn a_crash_under_at_most_once_is_reported_and_never_resent(bit: &impl Bit) {
    let first = bit.create(Guarantee::AtMostOnce).expect("created");
    put(&first, "a1", Some("a"));
    put(&first, "a2", Some("a"));
    claim(&first);
    drop(first);
    let second = bit.open(Guarantee::AtMostOnce).expect("opened");
    let (token, reported) = match block_on(second.try_next()).expect("no error") {
        Some(Next::Unconfirmed(token, reported)) => (token, reported),
        other => panic!("expected an unconfirmed leftover, got {other:?}"),
    };
    assert_eq!(
        (reported.key.as_str(), reported.body.as_str()),
        ("a1", "body of a1")
    );
    nothing(&second);
    assert_eq!(
        settle(&second, token, Settle::Unconfirmed),
        Settled::SpentUnconfirmed
    );
    assert_eq!(handled(&second), ["a2"]);
    nothing(&bit.open(Guarantee::AtMostOnce).expect("opened"));
}

/// WHY: only an explicit hold puts an unconfirmed leftover back: a host
/// that knows it was never sent holds it, and it is delivered in its
/// place.
pub fn an_unconfirmed_leftover_held_goes_back_in_its_place(bit: &impl Bit) {
    let first = bit.create(Guarantee::AtMostOnce).expect("created");
    put(&first, "a1", Some("a"));
    put(&first, "a2", Some("a"));
    claim(&first);
    drop(first);
    let second = bit.open(Guarantee::AtMostOnce).expect("opened");
    let token = match block_on(second.try_next()).expect("no error") {
        Some(Next::Unconfirmed(token, _)) => token,
        other => panic!("expected an unconfirmed leftover, got {other:?}"),
    };
    assert_eq!(
        settle(&second, token, Settle::Held { after: None }),
        Settled::Held
    );
    assert_eq!(handled(&second), ["a1", "a2"]);
}

/// WHY: a claim of a consumer that lives is no leftover: another consumer
/// neither takes it nor passes it within its key.
pub fn a_living_consumers_claim_is_no_leftover(bit: &impl Bit) {
    for guarantee in BOTH {
        let first = bit.create(guarantee).expect("created");
        put(&first, "a1", Some("a"));
        put(&first, "a2", Some("a"));
        let (token, _) = claim(&first);
        let second = bit.open(guarantee).expect("opened");
        nothing(&second);
        put(&second, "b1", Some("b"));
        assert_eq!(handled(&second), ["b1"]);
        settle(&first, token, Settle::Handled);
        assert_eq!(handled(&second), ["a2"]);
    }
}

/// WHY: several consumers share one queue: each entry goes to one of
/// them, and each key's order holds across them.
pub fn consumers_share_the_entries_and_each_keys_order(bit: &impl Bit) {
    let first = bit.create(Guarantee::AtLeastOnce).expect("created");
    let second = bit.open(Guarantee::AtLeastOnce).expect("opened");
    put(&first, "a1", Some("a"));
    put(&first, "a2", Some("a"));
    put(&first, "b1", Some("b"));
    let (token, one) = claim(&first);
    let (_, other) = claim(&second);
    assert_eq!((one.key.as_str(), other.key.as_str()), ("a1", "b1"));
    nothing(&second);
    settle(&first, token, Settle::Handled);
    let (_, next) = claim(&second);
    assert_eq!(next.key, "a2");
}

/// WHY: a token settles once: a second settle of it, by its consumer or
/// another, is refused, not applied twice.
pub fn a_token_settles_once(bit: &impl Bit) {
    let queue = bit.create(Guarantee::AtLeastOnce).expect("created");
    put(&queue, "k", None);
    let (token, _) = claim(&queue);
    settle(&queue, token.clone(), Settle::Handled);
    assert!(matches!(
        block_on(queue.settle(token, Settle::Handled)),
        Err(QueueError::NotClaimed { .. })
    ));
}

/// WHY: exactly once is declared and not supported: choosing it is
/// refused, typed, never a panic, never another guarantee instead.
pub fn exactly_once_is_refused(bit: &impl Bit) {
    assert!(matches!(
        bit.create(Guarantee::ExactlyOnce),
        Err(QueueError::Unsupported { guarantee }) if guarantee == "exactly-once"
    ));
}

/// WHY: the guarantee is fixed when the queue is created: opening it
/// under another is refused, naming both.
pub fn another_guarantee_is_refused(bit: &impl Bit) {
    let _queue = bit.create(Guarantee::AtLeastOnce).expect("created");
    assert!(matches!(
        bit.open(Guarantee::AtMostOnce),
        Err(QueueError::GuaranteeMismatch { stamped, asked, .. })
            if stamped == "at-least-once" && asked == "at-most-once"
    ));
}

/// WHY: an empty key could not be told apart by a receiver, and an empty
/// ordering key would read back as none: refused, nothing put.
pub fn an_empty_key_or_ordering_key_is_refused(bit: &impl Bit) {
    let queue = bit.create(Guarantee::AtLeastOnce).expect("created");
    let refused = |key: &str, ordering_key: Option<&str>| {
        block_on(queue.put(key, ordering_key, &body(key))).expect_err("refused")
    };
    assert_eq!(refused("", None), QueueError::KeyEmpty);
    assert_eq!(refused("k", Some("")), QueueError::OrderingKeyEmpty);
    assert!(matches!(
        refused("k", Some(&"x".repeat(200))),
        QueueError::OrderingKeyTooLong { length: 200, .. }
    ));
    nothing(&queue);
}

/// One test per check, over the backing `$bit` makes (afresh for each,
/// an expression evaluated in each test), each a `#[test]` named after its
/// check.
#[macro_export]
macro_rules! queue_contract {
    ($bit:expr) => {
        $crate::queue_contract!(
            $bit;
            claims_go_oldest_first,
            the_clock_never_decides_the_order,
            a_delivery_holds_what_was_put,
            a_queue_reports_its_guarantee,
            a_claimed_entry_blocks_its_ordering_key,
            a_later_entry_of_another_key_passes_a_blocked_one,
            entries_without_an_ordering_key_are_one_sequence,
            handled_spends_the_entry,
            held_goes_back_in_its_place,
            a_hold_is_claimable_no_earlier_than_after,
            dead_lettered_is_kept_and_never_delivered_again,
            unconfirmed_under_at_most_once_is_spent_with_a_notice,
            unconfirmed_under_at_least_once_is_held_in_place,
            a_crash_under_at_least_once_redelivers_first,
            a_crash_under_at_most_once_is_reported_and_never_resent,
            an_unconfirmed_leftover_held_goes_back_in_its_place,
            a_living_consumers_claim_is_no_leftover,
            consumers_share_the_entries_and_each_keys_order,
            a_token_settles_once,
            exactly_once_is_refused,
            another_guarantee_is_refused,
            an_empty_key_or_ordering_key_is_refused,
        );
    };
    ($bit:expr; $($check:ident),* $(,)?) => {
        $(
            #[test]
            fn $check() {
                $crate::contract::$check(&$bit);
            }
        )*
    };
}
