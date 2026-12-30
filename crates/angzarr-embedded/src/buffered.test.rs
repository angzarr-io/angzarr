//! A line as the hub reads it. The rest of what it reads is ingesters.test.rs's.

use angzarr_ports::buffer::{fact_page, feed_line, Ids, Line, TakeIn};
use angzarr_ports::contract::mark;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::Timestamp;

use super::*;

/// Why: an operator who puts a fact back has the facts behind it sent under his act's trace,
/// up to the line's end as the store says it. An end read off the facts that are left would be
/// 0 once all are sent, and an error where some are.
#[tokio::test]
async fn a_line_ends_at_its_next_number_however_many_of_its_facts_are_sent() {
    let store = Arc::new(MemoryStore::new());
    let line = feed_line("ingester-payments", "payments-0").expect("a line");
    let line = StreamRef::try_from(&line).expect("a key");
    let facts = [1, 2, 3].map(|_| fact_page("payments-0", Default::default(), Default::default()));
    let taking = [Line {
        stream: line,
        facts: &facts,
    }];
    let ids = Ids {
        at: Timestamp::UNIX_EPOCH,
        forget_before: None,
    };
    let taken = store.take_in(TakeIn::Unplaced(&taking), ids).await;
    taken.expect("taken in");
    let lines = OfLines {
        store: Arc::clone(&store),
        name: line.aggregate.to_string(),
    };
    let buffered = Buffered(store);
    let key = PositionKey {
        handler: line.aggregate,
        stream: line,
    };
    for (from, to) in [(0, 1), (1, 3)] {
        let sent = lines.save(&[mark(key, from, to)]).await;
        sent.expect("saved");
        let head = buffered.head(line).await.expect("read");
        assert_eq!(head.next_sequence, 3, "{to} sent");
    }
}
