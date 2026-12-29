//! A store file whose dead letter names its reason by an old key.

use angzarr_ports::angzarr_proto::v1::Diagnostic;
use angzarr_ports::contract::put_failure;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{DeadLetterStore, Why};
use angzarr_store_transfer::import;

use super::import::{exported, letter_on, pool, stream};

fn of(key: &str) -> Why {
    let stream = ("stream".to_string(), "order/1".to_string());
    Diagnostic::with_text_args(key, [stream]).into()
}

/// WHY: a file is kept for as long as a store is, and may be from a build that had
/// another name for the reason: imported as it is spelled, no catalog has a message
/// for it.
#[tokio::test]
async fn a_dead_letter_exported_under_an_old_key_lands_under_the_new_one() {
    let source = MemoryStore::new();
    let mut failure = letter_on(stream(), 0);
    failure.first.why = of("ANGZARR_REASON_STREAM_PURGED");
    failure.latest.why = of("ANGZARR_REASON_STREAM_PURGED");
    put_failure(&source, "stock", &failure).await.unwrap();
    let file = exported(&source).await;
    let target = MemoryStore::new();

    import(&target, &pool(), file.as_slice()).await.unwrap();

    let letters = target.letters(None, None, None, 9).await.unwrap();
    assert_eq!(letters.len(), 1);
    assert_eq!(letters[0].first.why, of("ANGZARR_REASON_STREAM_DELETED"));
    assert_eq!(letters[0].latest.why, of("ANGZARR_REASON_STREAM_DELETED"));
}
