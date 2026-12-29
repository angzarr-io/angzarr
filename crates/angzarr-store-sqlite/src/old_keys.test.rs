//! A dead letter that was kept under a key's old spelling.

use angzarr_ports::angzarr_proto::v1::Diagnostic;
use angzarr_ports::contract::{fails, main_stream, put_failure};
use angzarr_ports::{DeadLetterStore, Why};
use sqlx::Connection as _;

use crate::test_database::{database, open};

fn of(key: &str) -> Why {
    let stream = ("stream".to_string(), "order/1".to_string());
    Diagnostic::with_text_args(key, [stream]).into()
}

/// Why: a file outlives the build that wrote it. The dead letter of an event whose
/// stream was deleted names that by the key of its day: it is read under the key of
/// today, first failure and latest, and the file keeps the bytes that it had.
#[tokio::test]
async fn a_dead_letter_kept_under_an_old_key_is_read_under_the_new_one() {
    let path = database();
    let store = open(&path).await.unwrap();
    let mut failure = fails(main_stream("order", 1), 0, 2, 1);
    failure.first.why = of("ANGZARR_REASON_STREAM_PURGED");
    failure.latest.why = of("ANGZARR_REASON_PURGE_NOT_ENABLED");
    put_failure(&store, "stock", &failure).await.unwrap();

    let letters = store.letters(None, None, None, 9).await.unwrap();

    let [letter] = &letters[..] else {
        panic!("{letters:?}");
    };
    assert_eq!(letter.first.why, of("ANGZARR_REASON_STREAM_DELETED"));
    assert_eq!(letter.latest.why, of("ANGZARR_REASON_DELETE_NOT_ENABLED"));
    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(&*path);
    let mut conn = sqlx::SqliteConnection::connect_with(&options)
        .await
        .unwrap();
    let held = "SELECT instr(first_why, 'ANGZARR_REASON_STREAM_PURGED') > 0 FROM dead_letters";
    let held: bool = sqlx::query_scalar(held).fetch_one(&mut conn).await.unwrap();
    assert!(held);
}
