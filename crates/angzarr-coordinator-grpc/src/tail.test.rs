//! The hub's bound on a follower's unsent books, with no connection in the
//! way: a book is "taken" when the test receives it, as the call's pump
//! takes it.

use std::sync::atomic::Ordering;

use angzarr_ports::contract::{main_stream, page};

use super::*;

fn hub(max_credit: usize) -> TailHub {
    TailHub::new(NonZeroUsize::new(max_credit).unwrap())
}

fn book(sequence: u64) -> EventBook {
    EventBook {
        cover: Some(main_stream("account", 1).to_cover()),
        pages: vec![page(sequence, 1)],
        next_sequence: sequence + 1,
        snapshot: None,
        notices: Vec::new(),
    }
}

fn join(hub: &TailHub, credit: u32) -> (mpsc::Receiver<EventBook>, Arc<AtomicBool>) {
    hub.join(["account".to_string()], credit)
}

/// Why: the bound is on books UNSENT, not on books sent. A follower that
/// takes each book as it arrives never fills its channel, so it is never
/// dropped, however many books one call carries. A per-join count of books
/// sent drops a healthy follower every `credit` books, and each drop costs
/// it a rejoin, a listing of every stream and a head read of each.
#[test]
fn a_follower_that_takes_every_book_is_not_dropped_at_its_credit() {
    let hub = hub(8);
    let (mut books, dropped) = join(&hub, 3);
    for sequence in 0..200 {
        hub.publish(&book(sequence));
        let taken = books.try_recv().expect("the book it was offered");
        assert_eq!(taken.pages[0].sequence, sequence);
    }
    assert_eq!(hub.subscribers(), 1);
    assert!(!dropped.load(Ordering::SeqCst));
}

/// Why: the writer's memory is protected by the channel's size. A follower
/// that takes nothing is dropped at the publish after its credit's worth
/// sits unsent, and not before.
#[test]
fn a_follower_that_takes_nothing_is_dropped_at_the_book_after_its_credit() {
    let hub = hub(8);
    let (_books, dropped) = join(&hub, 3);
    for sequence in 0..3 {
        hub.publish(&book(sequence));
        assert_eq!(hub.subscribers(), 1, "within its credit");
    }
    hub.publish(&book(3));
    assert_eq!(hub.subscribers(), 0);
    assert!(dropped.load(Ordering::SeqCst));
}

/// Why: a credit of zero is the writer's default, and one above the hub's
/// maximum is capped to it; each is the follower's bound on unsent books.
#[test]
fn a_credit_of_zero_is_the_default_and_a_larger_one_is_capped() {
    for (hub_max, asked, bound) in [(100, 0, DEFAULT_CREDIT), (5, 1000, 5), (10, 0, 10)] {
        let hub = hub(hub_max);
        let (_books, _dropped) = join(&hub, asked);
        for sequence in 0..bound {
            hub.publish(&book(sequence as u64));
        }
        assert_eq!(hub.subscribers(), 1, "{asked} under {hub_max}: within");
        hub.publish(&book(bound as u64));
        assert_eq!(hub.subscribers(), 0, "{asked} under {hub_max}: past");
    }
}
