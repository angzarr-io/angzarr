//! The state cache's budget and its order of eviction (decision 14.166):
//! what it keeps, and what it drops first.

use angzarr_proto::v1::{Cover, Sequence, Snapshot};
use prost::Message as _;

use super::StateCache;
use crate::toys::cover;

/// A snapshot at `at` whose state holds `bytes` bytes.
fn state(at: u64, bytes: usize) -> Snapshot {
    Snapshot {
        sequence: Some(Sequence::at(at)),
        state: Some(angzarr_proto::Any {
            type_url: "type.googleapis.com/toy.State".to_string(),
            value: vec![7; bytes].into(),
        }),
        program_version: "1.0.0".to_string(),
        serialization: None,
    }
}

/// What `stream`'s entry of `snapshot` counts toward a budget.
fn cost(stream: &Cover, snapshot: &Snapshot) -> usize {
    let root = stream.root.as_ref().map_or(0, |root| root.value.len());
    snapshot.encoded_len() + stream.aggregate.len() + root
}

/// A state put is the state got, and counts its bytes. Guards a cache
/// that answers another stream's state, or counts nothing.
#[test]
fn a_state_put_is_got_and_counted() {
    let cache = StateCache::new(10_000);
    let (one, two) = (cover("account", 1), cover("account", 2));
    cache.put(&one, &state(3, 10), None, cache.began());
    assert_eq!(cache.get(&one), Some((state(3, 10), None)));
    assert_eq!(cache.get(&two), None);
    assert_eq!((cache.held(), cache.used()), (1, cost(&one, &state(3, 10))));
}

/// Past its budget the cache drops the state least recently used, a get
/// counting as a use. Guards eviction in insertion order, and a cache
/// that grows past its budget.
#[test]
fn past_its_budget_the_least_recently_used_goes_first() {
    let (one, two, three) = (
        cover("account", 1),
        cover("account", 2),
        cover("account", 3),
    );
    let each = cost(&one, &state(0, 100));
    let cache = StateCache::new(2 * each);
    cache.put(&one, &state(0, 100), None, cache.began());
    cache.put(&two, &state(0, 100), None, cache.began());
    assert!(cache.get(&one).is_some(), "one used since two");
    cache.put(&three, &state(0, 100), None, cache.began());
    let held: Vec<bool> = [&one, &two, &three]
        .iter()
        .map(|stream| cache.get(stream).is_some())
        .collect();
    assert_eq!(held, [true, false, true]);
    assert!(cache.used() <= cache.budget());
}

/// Why (STORE-DELETE-001): a call that began before a delete may have read what the
/// delete took, and has it still. Its state is not kept, nor any other's that it
/// read then; a call that begins after the delete is as any.
#[test]
fn a_call_that_began_before_a_delete_leaves_no_state() {
    let cache = StateCache::new(10_000);
    let (one, two) = (cover("account", 1), cover("account", 2));
    let before = cache.began();
    cache.put(&two, &state(3, 10), None, before);
    cache.deleted(&one);
    cache.put(&one, &state(3, 10), None, before);
    assert_eq!(cache.get(&one), None);
    assert!(cache.get(&two).is_some(), "of another stream, and it stays");
    cache.put(&one, &state(4, 10), None, cache.began());
    assert!(cache.get(&one).is_some());
}

/// A state larger than the whole budget is not kept, and drops nothing
/// held to make room it could never have. A budget of 0 keeps nothing.
#[test]
fn a_state_larger_than_the_budget_is_not_kept() {
    let (one, two) = (cover("account", 1), cover("account", 2));
    let cache = StateCache::new(cost(&one, &state(0, 100)));
    cache.put(&one, &state(0, 100), None, cache.began());
    cache.put(&two, &state(0, 1_000), None, cache.began());
    assert_eq!((cache.get(&one).is_some(), cache.get(&two)), (true, None));
    let none = StateCache::new(0);
    none.put(&one, &state(0, 1), None, none.began());
    assert_eq!((none.held(), none.used()), (0, 0));
}

/// A later state replaces an earlier one, its bytes counted once; an
/// earlier one never replaces a later (a load's stored snapshot behind
/// the state a step just kept). Forgotten, the stream holds nothing.
#[test]
fn a_later_state_replaces_an_earlier_and_never_the_reverse() {
    let one = cover("account", 1);
    let cache = StateCache::new(10_000);
    cache.put(&one, &state(1, 10), None, cache.began());
    cache.put(&one, &state(4, 20), None, cache.began());
    cache.put(&one, &state(2, 30), None, cache.began());
    assert_eq!(cache.get(&one), Some((state(4, 20), None)));
    assert_eq!(cache.used(), cost(&one, &state(4, 20)));
    cache.forget(&one);
    assert_eq!((cache.get(&one), cache.used()), (None, 0));
}

/// Two stores' streams of one cover are two entries of one budget.
/// Guards a cache that hands one tenant another's state.
#[test]
fn each_stores_streams_are_its_own_within_one_budget() {
    let one = cover("account", 1);
    let cache = StateCache::new(10_000);
    let (a, b) = (cache.for_store("a"), cache.for_store("b"));
    a.put(&one, &state(1, 10), None, a.began());
    assert_eq!(b.get(&one), None);
    b.put(&one, &state(2, 10), None, b.began());
    assert_eq!(a.get(&one), Some((state(1, 10), None)));
    assert_eq!(cache.held(), 2);
}
