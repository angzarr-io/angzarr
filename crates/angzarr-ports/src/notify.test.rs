//! The commit signal on its own: what arms a wait, what resolves it, who is
//! woken, and that nothing is left behind.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use super::*;

/// A waker that counts its wakes.
#[derive(Default)]
struct Counting(AtomicUsize);

impl Wake for Counting {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn poll_with(wait: &mut CommitWait, waker: &Waker) -> Poll<()> {
    Pin::new(wait).poll(&mut Context::from_waker(waker))
}

fn poll(wait: &mut CommitWait) -> Poll<()> {
    poll_with(wait, Waker::noop())
}

fn waiting(signal: &CommitSignal) -> usize {
    lock(&signal.shared).waiting.len()
}

/// Why: a follower arms before it reads; a commit after the arming must
/// resolve the wait, and nothing else may.
#[test]
fn a_wait_resolves_at_the_first_commit_after_it_was_armed() {
    let signal = CommitSignal::new();
    let mut wait = signal.wait();
    assert_eq!(poll(&mut wait), Poll::Pending, "nothing committed yet");
    assert_eq!(poll(&mut wait), Poll::Pending, "still nothing");
    signal.notify();
    assert_eq!(poll(&mut wait), Poll::Ready(()), "the commit resolves it");
}

/// Why: a wait armed after a commit is for the next one, or a follower
/// would spin on a commit it already read.
#[test]
fn a_wait_armed_after_a_commit_waits_for_the_next() {
    let signal = CommitSignal::new();
    signal.notify();
    let mut wait = signal.wait();
    assert_eq!(poll(&mut wait), Poll::Pending);
    signal.notify();
    assert_eq!(poll(&mut wait), Poll::Ready(()));
}

/// Why: a commit between the arming and the first poll still counts: that
/// is the race the arming exists to close.
#[test]
fn a_commit_before_the_first_poll_resolves_the_wait() {
    let signal = CommitSignal::new();
    let mut wait = signal.wait();
    signal.notify();
    assert_eq!(poll(&mut wait), Poll::Ready(()));
}

/// Why: push means the waiting task is woken by the commit, once, with no
/// poll of its own.
#[test]
fn a_commit_wakes_the_waiting_task_once() {
    let signal = CommitSignal::new();
    let counting = Arc::new(Counting::default());
    let waker = Waker::from(Arc::clone(&counting));
    let mut wait = signal.wait();
    assert_eq!(poll_with(&mut wait, &waker), Poll::Pending);
    assert_eq!(counting.0.load(Ordering::SeqCst), 0, "not before a commit");
    signal.notify();
    assert_eq!(counting.0.load(Ordering::SeqCst), 1, "woken by the commit");
    signal.notify();
    assert_eq!(counting.0.load(Ordering::SeqCst), 1, "once: it was taken");
}

/// Why: every waiter is woken, not just one: two followers of one store
/// both see the commit.
#[test]
fn a_commit_wakes_every_waiter() {
    let signal = CommitSignal::new();
    let (one, two) = (Arc::new(Counting::default()), Arc::new(Counting::default()));
    let (mut a, mut b) = (signal.wait(), signal.wait());
    assert_eq!(
        poll_with(&mut a, &Waker::from(Arc::clone(&one))),
        Poll::Pending
    );
    assert_eq!(
        poll_with(&mut b, &Waker::from(Arc::clone(&two))),
        Poll::Pending
    );
    signal.notify();
    assert_eq!(one.0.load(Ordering::SeqCst), 1);
    assert_eq!(two.0.load(Ordering::SeqCst), 1);
    assert_eq!(poll(&mut a), Poll::Ready(()));
    assert_eq!(poll(&mut b), Poll::Ready(()));
}

/// Why: a clone is the same signal: a handle's clone that commits wakes a
/// follower of the original.
#[test]
fn clones_share_one_signal() {
    let signal = CommitSignal::new();
    let mut wait = signal.wait();
    signal.clone().notify();
    assert_eq!(poll(&mut wait), Poll::Ready(()));
}

/// Why: a task polled again (woken for something else) keeps one place
/// among the waiting, and the latest waker is the one woken.
#[test]
fn a_wait_polled_again_keeps_one_place_and_the_latest_waker() {
    let signal = CommitSignal::new();
    let (old, new) = (Arc::new(Counting::default()), Arc::new(Counting::default()));
    let mut wait = signal.wait();
    assert_eq!(
        poll_with(&mut wait, &Waker::from(Arc::clone(&old))),
        Poll::Pending
    );
    assert_eq!(
        poll_with(&mut wait, &Waker::from(Arc::clone(&new))),
        Poll::Pending
    );
    assert_eq!(waiting(&signal), 1, "one place");
    signal.notify();
    assert_eq!(old.0.load(Ordering::SeqCst), 0);
    assert_eq!(new.0.load(Ordering::SeqCst), 1);
}

/// Why: waits are dropped all the time (a follower that leaves, a select
/// that took another branch): none may leave its waker behind, or the
/// signal would grow without bound.
#[test]
fn a_dropped_or_resolved_wait_leaves_nothing_behind() {
    let signal = CommitSignal::new();
    let mut dropped = signal.wait();
    assert_eq!(poll(&mut dropped), Poll::Pending);
    let mut resolved = signal.wait();
    assert_eq!(poll(&mut resolved), Poll::Pending);
    assert_eq!(waiting(&signal), 2);
    drop(dropped);
    assert_eq!(waiting(&signal), 1, "the dropped wait's place is gone");
    let mut other = signal.wait();
    assert_eq!(poll(&mut other), Poll::Pending);
    lock(&signal.shared).commits += 1;
    assert_eq!(poll(&mut resolved), Poll::Ready(()));
    assert_eq!(waiting(&signal), 1, "the resolved wait's place is gone");
    drop(resolved);
    assert_eq!(waiting(&signal), 1, "the other's place is its own");
    drop(other);
    assert_eq!(waiting(&signal), 0);
    drop(signal.wait());
    assert_eq!(waiting(&signal), 0, "a wait never polled took no place");
}

/// Why: two waits of one signal never share a place, or the one dropped
/// first would take the other's waker with it.
#[test]
fn each_wait_has_a_place_of_its_own() {
    let signal = CommitSignal::new();
    let mut a = signal.wait();
    let mut b = signal.wait();
    assert_eq!(poll(&mut a), Poll::Pending);
    assert_eq!(poll(&mut b), Poll::Pending);
    assert_ne!(a.waiter, b.waiter);
    assert_eq!(waiting(&signal), 2);
}

/// Why: a store behind an `Arc` (how a coordinator holds one) pushes as the
/// store does.
#[test]
fn an_arc_forwards_the_stores_signal() {
    struct Pushing(CommitSignal);
    impl CommitNotify for Pushing {
        fn next_commit(&self) -> CommitWait {
            self.0.wait()
        }
        fn follow(&self) -> Follower {
            self.0.follow()
        }
    }
    let store = Arc::new(Pushing(CommitSignal::new()));
    let mut wait = CommitNotify::next_commit(&store);
    assert_eq!(poll(&mut wait), Poll::Pending);
    store.0.notify();
    assert_eq!(poll(&mut wait), Poll::Ready(()));
}

/// Why: a registry of the signals live handles share (one per file) must
/// not keep a signal alive: held weakly, it is the signal while a handle or
/// a wait holds it, and nothing once none does.
#[test]
fn a_weak_signal_is_the_signal_while_it_is_held() {
    let signal = CommitSignal::new();
    let weak = signal.downgrade();
    let upgraded = weak.upgrade().expect("held");
    let mut wait = upgraded.wait();
    signal.notify();
    assert_eq!(poll(&mut wait), Poll::Ready(()), "the same signal");
    drop((signal, upgraded));
    assert!(weak.upgrade().is_some(), "a wait still holds it");
    drop(wait);
    assert!(weak.upgrade().is_none(), "gone with its last holder");
    assert!(WeakCommitSignal::default().upgrade().is_none());
}

// ------------------------------------------------------------ the followers

/// An event at `sequence` whose payload has `bytes` bytes.
fn event(sequence: u64, bytes: usize) -> EventPage {
    EventPage {
        sequence: Some(angzarr_proto::v1::Sequence::at(sequence)),
        body: Some(angzarr_proto::v1::event_page::Body::Event(
            angzarr_proto::Any {
                type_url: "type.example/tasks.Noted".to_string(),
                value: vec![7; bytes].into(),
            },
        )),
        meta: None,
    }
}

/// Stream `n`.
fn stream(n: u8) -> Cover {
    let root = angzarr_proto::uuid::Uuid::from_bytes([n; 16]);
    crate::StreamRef::main("tasks", root).to_cover()
}

/// Stream `n`, its last event written, which leaves it at `head`.
fn touched(n: u8, head: u64) -> Touched {
    Touched::wrote(stream(n), &[event(head - 1, 1)])
}

/// What a follower was told of a stream: which, from where to where, and the
/// sequences of the events it was given.
type Told = (Cover, Range<u64>, Vec<u64>);

/// What `follower` has to take now, polled once: `None` while it waits.
fn taken(follower: &mut Follower) -> Option<Vec<Told>> {
    let mut next = std::pin::pin!(follower.next());
    match next.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(streams) => Some(streams.into_iter().map(told).collect()),
        Poll::Pending => None,
    }
}

fn told(touched: Touched) -> Told {
    let pages = touched.pages.iter().map(|page| page.plain_sequence());
    let sequences = pages.collect();
    (touched.stream, touched.from..touched.head, sequences)
}

/// Why: nothing polls for a commit. A follower not woken by one sleeps on
/// with the event stored, until some later commit happens to wake it.
#[test]
fn a_commit_wakes_the_follower_that_waits() {
    let signal = CommitSignal::new();
    let counting = Arc::new(Counting::default());
    let waker = Waker::from(Arc::clone(&counting));
    let mut follower = signal.follow();
    let mut next = std::pin::pin!(follower.next());
    let mut cx = Context::from_waker(&waker);
    assert!(next.as_mut().poll(&mut cx).is_pending(), "no commit yet");
    signal.wrote(&[touched(1, 1)]);
    assert_eq!(counting.0.load(Ordering::SeqCst), 1, "woken by the commit");
    assert!(next.as_mut().poll(&mut cx).is_ready());
}

/// Why: two commits to one stream may be told in the other order: each is
/// told after it landed, by whichever thread ran it. The earlier one told
/// last must not lower the head, or the follower reads up to it and the
/// newest event waits for the stream's next commit.
#[test]
fn an_earlier_commit_told_late_does_not_lower_a_streams_head() {
    let signal = CommitSignal::new();
    let mut follower = signal.follow();
    signal.wrote(&[touched(1, 2)]);
    signal.wrote(&[touched(1, 1)]);
    let both = (stream(1), 0..2, vec![0, 1]);
    assert_eq!(taken(&mut follower), Some(vec![both]), "and in order");
}

/// Why (ruling 442): a commit's events are for whoever it wakes. What they were
/// written as is what is handed on: the same bytes, one copy for all.
#[test]
fn a_follower_is_given_the_events_as_they_were_written() {
    let signal = CommitSignal::new();
    let (mut one, mut two) = (signal.follow(), signal.follow());
    let written = [event(4, 3), event(5, 9)];
    signal.wrote(&[Touched::wrote(stream(1), &written)]);
    let mut given = Vec::new();
    for follower in [&mut one, &mut two] {
        let mut next = std::pin::pin!(follower.next());
        let polled = next.as_mut().poll(&mut Context::from_waker(Waker::noop()));
        let Poll::Ready(told) = polled else {
            panic!("told");
        };
        assert_eq!((told[0].from, told[0].head), (4, 6));
        given.push(told[0].pages.clone());
    }
    let same = given[0].iter().zip(&given[1]);
    assert!(same.clone().all(|(one, two)| Arc::ptr_eq(one, two)));
    let given = given[0].iter().map(|page| EventPage::clone(page));
    assert_eq!(given.collect::<Vec<_>>(), written);
}

/// Why (C-2297): a follower that takes nothing for an hour must not have the
/// store keep every event for it. Past the limit the events are dropped, of
/// that follower alone, and the head still says that they are there; and once
/// it has taken what there is, there is room again.
#[test]
fn a_followers_events_past_the_limit_are_dropped_and_their_head_is_not() {
    let signal = CommitSignal::new();
    let (mut slow, mut keen) = (signal.follow(), signal.follow());
    // Three of these fit, and beside them no fourth, but a small one.
    let third = KEPT / 3 - 1000;
    let write = |n: u8, sequence| {
        let page = event(sequence, third);
        signal.wrote(&[Touched::wrote(stream(n), &[page])]);
    };
    for sequence in 0..3 {
        write(1, sequence);
    }
    assert!(taken(&mut keen).is_some());
    write(1, 3);
    write(2, 0);
    signal.wrote(&[touched(1, 5)]);
    let mut behind = taken(&mut slow).expect("told");
    behind.sort_by_key(|(_, written, _)| written.end);
    let expected = [
        (stream(2), 0..1, vec![]),
        (stream(1), 0..5, vec![0, 1, 2, 4]),
    ];
    assert_eq!(behind, expected);
    assert_eq!(taken(&mut keen).map(|told| told.len()), Some(2));

    write(1, 5);
    let room = (stream(1), 5..6, vec![5]);
    assert_eq!(taken(&mut slow), Some(vec![room]));
}

/// Why (C-2297): events of no payload take memory too: counted as nothing, a
/// stream of them would be kept without end.
#[test]
fn events_of_no_payload_are_counted_too() {
    let signal = CommitSignal::new();
    let mut follower = signal.follow();
    for sequence in 0..20_000 {
        let page = EventPage {
            body: None,
            ..event(sequence, 0)
        };
        signal.wrote(&[Touched::wrote(stream(1), &[page])]);
    }
    let told = taken(&mut follower).expect("told");
    assert_eq!(told[0].1, 0..20_000);
    assert!(told[0].2.len() < 20_000, "{}", told[0].2.len());
}

/// Why: a commit whose caller left may have landed or not, so its stream is told
/// of to be looked at, while an earlier commit, a later one or both wait to be
/// taken. A look lost in the merge leaves the event, if it landed, unhandled until
/// the stream's next one; one that hides what was written, or claims more than
/// was, has an event skipped or reported lost. A commit after it says what is
/// there, and there is no more to look for.
#[test]
fn a_stream_to_be_looked_at_keeps_the_look_and_every_event_written() {
    let look = |head| Touched::at(stream(1), head);
    let wrote = |head| touched(1, head);
    let both = Touched::wrote(stream(1), &[event(3, 1), event(4, 1)]);
    let cases = [
        (vec![look(4)], vec![look(4)]),
        (vec![look(4), look(4)], vec![look(4)]),
        (vec![wrote(4), look(4)], vec![wrote(4), look(4)]),
        (vec![look(4), wrote(4)], vec![wrote(4), look(4)]),
        (vec![look(4), wrote(5)], vec![wrote(5)]),
        (vec![wrote(5), look(4)], vec![wrote(5)]),
        (vec![wrote(4), look(4), wrote(5)], vec![both]),
        (vec![look(4), wrote(5), look(5)], vec![wrote(5), look(5)]),
    ];
    for (tells, takes) in cases {
        let signal = CommitSignal::new();
        let mut follower = signal.follow();
        for told in &tells {
            signal.wrote(std::slice::from_ref(told));
        }
        let takes = takes.into_iter().map(told).collect();
        assert_eq!(taken(&mut follower), Some(takes), "{tells:?}");
    }
}

/// Why: each handler's follower needs every commit. Were they to share one
/// list, the first to take a stream would hide it from the others.
#[test]
fn what_one_follower_takes_is_still_there_for_another() {
    let signal = CommitSignal::new();
    let (mut one, mut two) = (signal.follow(), signal.follow());
    signal.wrote(&[touched(1, 1)]);
    assert_eq!(taken(&mut one), Some(vec![told(touched(1, 1))]));
    assert_eq!(taken(&mut two), Some(vec![told(touched(1, 1))]));
    assert_eq!(taken(&mut one), None, "and each only once");
}

/// Why: a dispatcher waits on several things at once and drops the ones
/// that did not come first, so a `next` is dropped at every turn. One that
/// took its streams with it would lose a commit.
#[test]
fn a_next_dropped_while_it_waits_loses_no_commit() {
    let signal = CommitSignal::new();
    let mut follower = signal.follow();
    assert_eq!(taken(&mut follower), None, "polled, then dropped");
    signal.wrote(&[touched(1, 1)]);
    assert_eq!(taken(&mut follower), Some(vec![told(touched(1, 1))]));
}

/// Why: a component stops and its follower with it, while the store lives
/// on. A follower still kept would gather every stream written from then on,
/// for nobody, and hold on to the task it woke.
#[test]
fn a_follower_that_left_is_kept_by_nobody() {
    let signal = CommitSignal::new();
    let counting = Arc::new(Counting::default());
    let waker = Waker::from(Arc::clone(&counting));
    {
        let mut follower = signal.follow();
        let mut next = std::pin::pin!(follower.next());
        let polled = next.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(polled.is_pending());
    }
    drop(waker);
    assert_eq!(Arc::strong_count(&counting), 1, "its waker is let go");
    signal.wrote(&[touched(1, 1)]);
    assert_eq!(counting.0.load(Ordering::SeqCst), 0, "nobody to wake");
}

/// Why: a purge deletes. An event that waits for a follower who has not taken it
/// yet is among what it deletes: handed on all the same, it would be sent out
/// after it was forgotten. The tombstone stands for it, and it leaves its room.
#[test]
fn a_tombstone_takes_the_events_told_of_before_it() {
    let signal = CommitSignal::new();
    let mut follower = signal.follow();
    let large = KEPT / 2;
    signal.wrote(&[Touched::wrote(stream(1), &[event(3, large)])]);
    let tombstone = crate::tombstone::page(4, Default::default());
    signal.wrote(&[Touched::wrote(stream(1), &[tombstone])]);
    signal.wrote(&[Touched::wrote(stream(1), &[event(5, large)])]);
    assert_eq!(
        taken(&mut follower),
        Some(vec![(stream(1), 3..6, vec![4, 5])])
    );
}

/// Why: an event told of twice is there once. The room of the one it takes the
/// place of is given back: else each repeat would take some for good, until none
/// is left for what comes.
#[test]
fn an_event_told_of_twice_takes_its_room_once() {
    let signal = CommitSignal::new();
    let mut follower = signal.follow();
    let large = KEPT / 3;
    for _ in 0..2 {
        signal.wrote(&[Touched::wrote(stream(1), &[event(0, large)])]);
    }
    signal.wrote(&[Touched::wrote(stream(1), &[event(1, large)])]);
    assert_eq!(
        taken(&mut follower),
        Some(vec![(stream(1), 0..2, vec![0, 1])])
    );
}

/// Why: what was told of a stream before a follower was narrowed to others is
/// thrown away. Its room is given back with it: kept, it would be missing until
/// the next take, for the events of the streams that are followed.
#[test]
fn a_follower_narrowed_has_the_room_of_what_it_threw_away() {
    let signal = CommitSignal::new();
    let follower = signal.follow();
    signal.wrote(&[Touched::wrote(stream(2), &[event(0, KEPT - 1000)])]);
    let mut follower = follower.only(|wanted| *wanted == stream(1));
    signal.wrote(&[Touched::wrote(stream(1), &[event(0, 5000)])]);
    assert_eq!(taken(&mut follower), Some(vec![(stream(1), 0..1, vec![0])]));
}
