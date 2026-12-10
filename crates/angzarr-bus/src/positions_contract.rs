//! The positions tracker's conformance checks: what any
//! [`Positions`](crate::Positions) must do under the hub, whatever it keeps
//! them in. A new tracker (a coordinator-held durable one, a remote one)
//! runs these with [`positions_contract!`](crate::positions_contract).
//!
//! | Check | Holds |
//! |---|---|
//! | [`a_stream_starts_at_zero_and_holds_what_is_recorded`] | record, and the mark listed |
//! | [`marks_are_per_subscription_and_per_stream`] | a mark's key is its subscription's name and its stream |
//! | [`a_mark_recorded_as_zero_is_forgotten`] | 0 forgets a stream |
//! | [`marks_list_every_stream_a_subscription_holds_a_mark_on`] | `marks` lists every stream marked, none at 0, the subscription's alone |
//! | [`marks_are_per_edition_stream`] | an edition's stream is marked apart from main's |
//! | [`a_restart_lists_the_marks_where_they_outlive_the_serve_and_none_where_they_do_not`] | a new tracker over the same state lists what the harness says outlives the serve |
//! | [`a_serve_beginning_clears_a_tracker_that_does_not_outlive_it`] | `begin` |
//! | [`a_tracker_atomic_with_outputs_lists_its_marks_after_a_restart`] | atomic with outputs implies its marks are listed again after a restart |
//! | [`a_mark_moves_only_from_the_mark_it_was_read_at`] | a record is conditional on the mark it moves from |

use std::future::Future;

use angzarr_proto::v1::{Cover, Uuid};

use crate::Positions;

/// A tracker implementation, as the checks drive it.
pub trait PositionsHarness {
    /// The tracker.
    type Tracker<'h>: Positions
    where
        Self: 'h;

    /// A tracker over the harness's durable state, if it has any: built
    /// again after another is dropped, it is that tracker after a restart.
    fn tracker(&self) -> Self::Tracker<'_>;

    /// Whether the tracker's marks outlive the serve, wherever it keeps
    /// them (the store's position records, or the subscriber's own
    /// database): a tracker made again over the same state, and begun, then
    /// lists them. The harness knows what it built; the checks hold the
    /// tracker to it.
    fn outlives_the_serve(&self) -> bool;

    /// Make edition stream `stream` exist where the tracker keeps its marks,
    /// if it must for a mark to be recorded on it (the store's: forked, as a
    /// position on an edition with no rows is refused). Nothing, by default.
    fn fork(&self, stream: &Cover) -> impl Future<Output = ()> {
        let _ = stream;
        std::future::ready(())
    }
}

/// Every check's name, in [`positions_contract!`](crate::positions_contract)'s
/// order.
pub const CHECKS: &[&str] = &[
    "a_stream_starts_at_zero_and_holds_what_is_recorded",
    "marks_are_per_subscription_and_per_stream",
    "a_mark_recorded_as_zero_is_forgotten",
    "marks_list_every_stream_a_subscription_holds_a_mark_on",
    "marks_are_per_edition_stream",
    "a_restart_lists_the_marks_where_they_outlive_the_serve_and_none_where_they_do_not",
    "a_serve_beginning_clears_a_tracker_that_does_not_outlive_it",
    "a_tracker_atomic_with_outputs_lists_its_marks_after_a_restart",
    "a_mark_moves_only_from_the_mark_it_was_read_at",
];

fn stream(n: u8) -> Cover {
    Cover {
        aggregate: "tracked".to_string(),
        root: Some(Uuid::from_bytes([n; 16])),
        edition: None,
    }
}

/// Subscription `name`'s mark on `stream`, as its marks list it: 0 if they
/// do not.
async fn load<P: Positions>(tracker: &P, name: &str, stream: &Cover) -> u64 {
    let listed = marks(tracker, name).await;
    let mark = listed.iter().find(|(cover, _)| cover == stream);
    mark.map_or(0, |(_, mark)| *mark)
}

/// Subscription `name`'s marks, in a stable order.
async fn marks<P: Positions>(tracker: &P, name: &str) -> Vec<(Cover, u64)> {
    let mut marks = match tracker.marks(name).await {
        Ok(marks) => marks,
        Err(_) => panic!("the marks load"),
    };
    marks.sort_by_key(|(cover, _)| {
        let root = cover.root.as_ref().map(|root| root.value.to_vec());
        (cover.aggregate.clone(), root, cover.edition.clone())
    });
    marks
}

/// Move subscription `name`'s mark on `stream` to `mark` from where its
/// marks list it.
async fn record<P: Positions>(tracker: &P, name: &str, stream: &Cover, mark: u64) {
    let from = load(tracker, name, stream).await;
    if tracker.record(name, stream, (from, mark)).await.is_err() {
        panic!("a mark records");
    }
}

/// A mark moves only from the mark it was read at (position-tracker ruling
/// 6): a record from any other is refused and changes nothing, so a stale
/// or duplicate instance of a handler never moves a mark it did not read.
pub async fn a_mark_moves_only_from_the_mark_it_was_read_at<H: PositionsHarness>(harness: H) {
    let tracker = harness.tracker();
    let a = stream(1);
    record(&tracker, "feed", &a, 3).await;
    let stale = tracker.record("feed", &a, (2, 5)).await;
    assert!(
        matches!(
            stale,
            Err(angzarr_ports::StoreError::PositionMoved {
                expected: 2,
                actual: 3,
                ..
            })
        ),
        "a mark moved from 2 over 3: {stale:?}"
    );
    let unread = tracker.record("feed", &a, (0, 5)).await;
    assert!(unread.is_err(), "a mark moved from none over 3");
    assert_eq!(load(&tracker, "feed", &a).await, 3, "nothing recorded");
}

/// A stream nothing was recorded on is at 0; a recorded mark is listed, and
/// a later one replaces it.
pub async fn a_stream_starts_at_zero_and_holds_what_is_recorded<H: PositionsHarness>(harness: H) {
    let tracker = harness.tracker();
    let a = stream(1);
    assert_eq!(load(&tracker, "feed", &a).await, 0, "nothing recorded");
    record(&tracker, "feed", &a, 3).await;
    assert_eq!(load(&tracker, "feed", &a).await, 3);
    record(&tracker, "feed", &a, 5).await;
    assert_eq!(load(&tracker, "feed", &a).await, 5, "the later mark");
}

/// Two subscriptions, and two streams, each have their own mark.
pub async fn marks_are_per_subscription_and_per_stream<H: PositionsHarness>(harness: H) {
    let tracker = harness.tracker();
    let (a, b) = (stream(1), stream(2));
    record(&tracker, "feed", &a, 3).await;
    record(&tracker, "other", &b, 4).await;
    assert_eq!(load(&tracker, "feed", &a).await, 3);
    assert_eq!(load(&tracker, "feed", &b).await, 0, "another stream");
    assert_eq!(load(&tracker, "other", &a).await, 0, "another subscription");
    assert_eq!(load(&tracker, "other", &b).await, 4);
}

/// A mark recorded as 0 puts the stream back to the start.
pub async fn a_mark_recorded_as_zero_is_forgotten<H: PositionsHarness>(harness: H) {
    let tracker = harness.tracker();
    let a = stream(1);
    record(&tracker, "feed", &a, 4).await;
    record(&tracker, "feed", &a, 0).await;
    assert_eq!(load(&tracker, "feed", &a).await, 0);
}

/// Why: the hub opens the transport at [`Positions::marks`], so a stream
/// missing from them is re-offered from its start, one listed under another
/// subscription is skipped, and one forgotten (recorded as 0) must not be
/// listed. The marks are every stream the subscription marked, and nothing
/// of another subscription's.
pub async fn marks_list_every_stream_a_subscription_holds_a_mark_on<H: PositionsHarness>(
    harness: H,
) {
    let tracker = harness.tracker();
    let (a, b, c) = (stream(1), stream(2), stream(3));
    record(&tracker, "feed", &a, 3).await;
    record(&tracker, "feed", &b, 4).await;
    record(&tracker, "feed", &c, 2).await;
    record(&tracker, "feed", &c, 0).await;
    record(&tracker, "other", &a, 5).await;
    assert_eq!(
        marks(&tracker, "feed").await,
        [(a.clone(), 3), (b, 4)],
        "every stream marked, the forgotten one not"
    );
    assert_eq!(
        marks(&tracker, "other").await,
        [(a, 5)],
        "another subscription's own"
    );
    assert!(marks(&tracker, "none").await.is_empty(), "nothing marked");
}

/// Why: an edition is a stream of its own, its sequences apart from main's.
/// Two covers that differ only in edition hold their own marks, recorded and
/// listed apart; a tracker keyed by aggregate and root alone would start one
/// at the other's mark.
pub async fn marks_are_per_edition_stream<H: PositionsHarness>(harness: H) {
    let tracker = harness.tracker();
    let main = stream(1);
    let edition = Cover {
        edition: Some("what-if".to_string()),
        ..stream(1)
    };
    harness.fork(&edition).await;
    record(&tracker, "feed", &main, 3).await;
    record(&tracker, "feed", &edition, 1).await;
    assert_eq!(load(&tracker, "feed", &main).await, 3, "main's own");
    assert_eq!(
        load(&tracker, "feed", &edition).await,
        1,
        "the edition's own"
    );
    assert_eq!(
        marks(&tracker, "feed").await,
        [(main, 3), (edition, 1)],
        "each edition listed apart"
    );
}

/// Why: the hub opens the transport at what [`Positions::marks`] lists
/// after the serve begins. A tracker made again over the same state, and
/// begun, lists the mark where its marks outlive the serve, and nothing
/// where they do not: a durable one that lists nothing re-offers every old
/// sequence.
pub async fn a_restart_lists_the_marks_where_they_outlive_the_serve_and_none_where_they_do_not<
    H: PositionsHarness,
>(
    harness: H,
) {
    let a = stream(1);
    let first = harness.tracker();
    record(&first, "feed", &a, 3).await;
    drop(first);
    let second = harness.tracker();
    second.begin();
    let expected = match harness.outlives_the_serve() {
        true => vec![(a.clone(), 3)],
        false => Vec::new(),
    };
    assert_eq!(marks(&second, "feed").await, expected, "the marks listed");
    let mark = expected.first().map_or(0, |(_, mark)| *mark);
    assert_eq!(
        load(&second, "feed", &a).await,
        mark,
        "the mark of the stream"
    );
}

/// A serve beginning leaves a tracker that outlives it as it was, and
/// empties one that does not.
pub async fn a_serve_beginning_clears_a_tracker_that_does_not_outlive_it<H: PositionsHarness>(
    harness: H,
) {
    let tracker = harness.tracker();
    let a = stream(1);
    record(&tracker, "feed", &a, 3).await;
    tracker.begin();
    let expected = match harness.outlives_the_serve() {
        true => vec![(a.clone(), 3)],
        false => Vec::new(),
    };
    assert_eq!(marks(&tracker, "feed").await, expected, "the marks listed");
    let mark = expected.first().map_or(0, |(_, mark)| *mark);
    assert_eq!(
        load(&tracker, "feed", &a).await,
        mark,
        "the mark of the stream"
    );
}

/// Why: a policy's position is committed with its outputs in the store's
/// one write, so a tracker atomic with them keeps its marks in the store: a
/// tracker made again over it, and begun, lists them, and the policy's
/// transport starts there. One that claims atomicity and loses its marks
/// hands a policy its history again, its outputs with it. The converse does
/// not hold: a tracker with durable marks of its own (a projector's
/// database) is not atomic with outputs, and is projectors only.
pub async fn a_tracker_atomic_with_outputs_lists_its_marks_after_a_restart<H: PositionsHarness>(
    harness: H,
) {
    let a = stream(1);
    let first = harness.tracker();
    if !first.atomic_with_outputs() {
        return;
    }
    record(&first, "feed", &a, 3).await;
    drop(first);
    let second = harness.tracker();
    second.begin();
    assert_eq!(
        marks(&second, "feed").await,
        [(a, 3)],
        "atomic with outputs, yet its marks are not listed after a restart"
    );
}

/// One test per check, under the caller's test attribute, each on a fresh
/// harness from the last argument.
#[macro_export]
macro_rules! positions_contract {
    ($(#[$t:meta])+, $f:expr) => {
        $crate::positions_contract!(@each [$(#[$t])+], $f;
            a_stream_starts_at_zero_and_holds_what_is_recorded,
            marks_are_per_subscription_and_per_stream,
            a_mark_recorded_as_zero_is_forgotten,
            marks_list_every_stream_a_subscription_holds_a_mark_on,
            marks_are_per_edition_stream,
            a_restart_lists_the_marks_where_they_outlive_the_serve_and_none_where_they_do_not,
            a_serve_beginning_clears_a_tracker_that_does_not_outlive_it,
            a_tracker_atomic_with_outputs_lists_its_marks_after_a_restart,
            a_mark_moves_only_from_the_mark_it_was_read_at,
        );
    };
    (@each [$($a:tt)*], $f:expr; $check:ident, $($rest:ident,)*) => {
        $($a)*
        async fn $check() {
            $crate::contract::positions::$check($f).await;
        }
        $crate::positions_contract!(@each [$($a)*], $f; $($rest,)*);
    };
    (@each [$($a:tt)*], $f:expr;) => {};
}
