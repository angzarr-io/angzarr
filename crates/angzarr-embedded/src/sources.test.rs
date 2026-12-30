//! Another process's events, some of which it cannot give.

use angzarr_ports::contract::{main_stream, page};
use angzarr_ports::Cause;

use super::*;

/// A process that has the events 0 to 4 of every stream and fails a read that takes in
/// one of `withheld`, as an upcaster that is damaged has it fail.
struct Withholding(Vec<u64>);

impl EventRead for Withholding {
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        let asked = from..to.unwrap_or(5).min(5);
        if let Some(sequence) = self.0.iter().find(|at| asked.contains(at)) {
            let reason = Cause::new("test-old-form", []);
            return Err(StoreError::unreadable(stream, *sequence, reason));
        }
        Ok(Slice {
            pages: asked.map(|at| page(at, 1)).collect(),
            ..Slice::default()
        })
    }

    async fn head(&self, _: StreamRef<'_>) -> Result<Head, StoreError> {
        unreachable!("not asked")
    }

    async fn covers(&self, _: &str) -> Result<Vec<Cover>, StoreError> {
        unreachable!("not asked")
    }
}

/// Why (C-1519, decision 14.227): a read that answers less than was asked says that the
/// stream ends there. Cut short at an event that cannot be given, it would have a handler
/// taken for caught up, that event told to nobody, and those after it left out.
#[tokio::test]
async fn a_read_of_another_process_goes_on_past_what_cannot_be_given() {
    let there = Withholding(vec![1, 2, 4]);
    let nameless = |sequence| EventPage {
        sequence: Some(Sequence::at(sequence)),
        ..EventPage::default()
    };
    let whole = [
        page(0, 1),
        nameless(1),
        nameless(2),
        page(3, 1),
        nameless(4),
    ];
    for (from, to, told) in [(0, None, 0..5), (2, None, 2..5), (0, Some(3), 0..3)] {
        let read = all_told(&there, main_stream("bank", 1), from, to).await;
        assert_eq!(read.expect("read").pages, whole[told], "{from} to {to:?}");
    }
}

/// Why (HANDLER-REFUSED-002): a command whose refusal is compensated is not sent again. An
/// event that cannot be given may be that compensation: taken for none, the command would go
/// out, and both would stand.
#[tokio::test]
async fn a_look_for_a_compensation_does_not_take_what_cannot_be_given_for_none() {
    let stream = StreamKey::try_from(&main_stream("bank", 1).to_cover()).expect("a stream");
    let ids = [Uuid::from_bytes([7; 16])];
    for withheld in [vec![1], vec![4], vec![2, 3]] {
        let first = withheld[0];
        let looked = any_caused_by_or_deleted(&Withholding(withheld), (&stream, 1), &ids).await;
        let Err(StoreError::Unreadable { sequence, .. }) = looked else {
            panic!("it may be there: {looked:?}");
        };
        assert_eq!(sequence, first);
    }
    let looked = any_caused_by_or_deleted(&Withholding(vec![0]), (&stream, 1), &ids).await;
    assert!(!looked.expect("each that was looked at is given"));
}
