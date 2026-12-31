//! A call dropped at a place of its own choosing: SQLite, at work for it on the
//! connection's thread, is held at one of the instructions it runs, so the call is
//! certain to wait there, however fast or slow the machine is.

use std::future::Future;
use std::pin::pin;
use std::sync::mpsc;

use tokio::sync::oneshot;

use crate::sqlite::SqliteStore;

/// `call`, of a `store` with one connection, dropped while SQLite is at the `at`th
/// instruction that it runs for it; what it ends with, if that is before it comes to it.
/// SQLite goes on once the call is gone, as it does under a caller that leaves.
pub(crate) async fn dropped_at<T>(
    store: &SqliteStore,
    at: usize,
    call: impl Future<Output = T>,
) -> Option<T> {
    let (there, reached) = oneshot::channel();
    let (go_on, gone) = mpsc::channel::<()>();
    let (mut there, mut left) = (Some(there), at);
    let mut conn = store.connection().await.unwrap();
    let mut handle = conn.lock_handle().await.unwrap();
    handle.set_progress_handler(1, move || {
        if left > 0 {
            left -= 1;
        } else if let Some(there) = there.take() {
            there.send(()).unwrap();
            // Its other end is dropped once the call is.
            let _ = gone.recv();
        }
        true
    });
    drop(handle);
    drop(conn);
    let ended = {
        let mut call = pin!(call);
        tokio::select! {
            biased;
            ended = call.as_mut() => Some(ended),
            Ok(()) = reached => None,
        }
    };
    drop(go_on);
    let mut conn = store.connection().await.unwrap();
    conn.lock_handle().await.unwrap().remove_progress_handler();
    ended
}
