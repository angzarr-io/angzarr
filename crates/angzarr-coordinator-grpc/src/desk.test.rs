//! When one subscription's read answers another, and when it must not.

use angzarr_proto::v1::EventPage;

use super::*;
use crate::subscribe::tests::{order, Paged};

/// The sequences `desk` answers a subscriber at `from`, told of `told`.
async fn read(desk: &Desk, reads: &Paged, stream: u8, from: u64, told: u64) -> Vec<u64> {
    let position = Position::at(order(stream, None), from);
    let books = desk.read(reads, &position, told).await.expect("read");
    let pages = books.iter().flat_map(|book| &book.pages);
    pages.map(EventPage::plain_sequence).collect()
}

/// Why: the point of the desk. A read that starts at or before a subscriber's
/// position and reaches what it is told of is its read as well.
#[tokio::test]
async fn a_read_answers_every_subscription_from_its_start_to_its_head() {
    let (desk, reads) = (Desk::default(), Paged::new(vec![(order(1, None), 5)]));
    assert_eq!(read(&desk, &reads, 1, 3, 5).await, [3, 4]);
    assert_eq!(read(&desk, &reads, 1, 3, 4).await, [3, 4]);
    assert_eq!(read(&desk, &reads, 1, 4, 5).await, [3, 4], "it trims them");
    assert_eq!(reads.books(), 1);
}

/// Why: a kept read is old as soon as the stream is written, by a purge above
/// all, and it does not hold what is before its start. Answering with it would
/// lose events, or send those a purge has erased.
#[tokio::test]
async fn a_read_too_old_or_begun_too_late_is_made_again() {
    let (desk, reads) = (Desk::default(), Paged::new(vec![(order(1, None), 5)]));
    read(&desk, &reads, 1, 3, 5).await;
    assert_eq!(read(&desk, &reads, 1, 2, 5).await, [2, 3, 4], "from before");
    assert_eq!(reads.books(), 2);
    read(&desk, &reads, 1, 3, 6).await;
    assert_eq!(reads.books(), 3, "a head it does not reach");
}

/// Why: a read of a part of what a stream holds is no read to its head: kept,
/// it would be taken for the whole.
#[tokio::test]
async fn a_read_that_falls_short_of_the_head_is_not_kept() {
    let (desk, reads) = (
        Desk::default(),
        Paged::new(vec![(order(1, None), WINDOW + 5)]),
    );
    read(&desk, &reads, 1, 0, 3).await;
    read(&desk, &reads, 1, 0, 3).await;
    assert_eq!(reads.books(), 2);
    assert!(Desk::serves(5, WINDOW + 5));
    assert!(!Desk::serves(4, WINDOW + 5));
}

/// Why: the events kept are memory the edge holds. It holds the last streams
/// read and no more, and none once no subscription is left.
#[tokio::test]
async fn the_streams_read_last_are_kept_while_a_subscription_is() {
    let streams = (0..=STREAMS as u8).map(|root| (order(root, None), 1));
    let reads = Paged::new(streams.collect());
    let shared = Shared::default();
    let desk = shared.desk();
    assert!(Arc::ptr_eq(&desk, &shared.clone().desk()));
    for root in 0..STREAMS as u8 {
        read(&desk, &reads, root, 0, 1).await;
    }
    read(&desk, &reads, 0, 0, 1).await;
    assert_eq!(reads.books(), STREAMS, "0 is kept, and now the latest");
    read(&desk, &reads, STREAMS as u8, 0, 1).await;
    read(&desk, &reads, 0, 0, 1).await;
    assert_eq!(reads.books(), STREAMS + 1, "so 1 gave way");
    read(&desk, &reads, 1, 0, 1).await;
    assert_eq!(reads.books(), STREAMS + 2);

    drop(desk);
    read(&shared.desk(), &reads, 0, 0, 1).await;
    assert_eq!(reads.books(), STREAMS + 3, "nothing outlives them");
}
