//! The way back to its pool of a connection a call lets go of: the
//! store's to drive, never left to a runtime.
//!
//! sqlx gives a dropped `PoolConnection` back on a task spawned on the
//! runtime of whoever dropped it (sqlx-core 0.8.6, `src/pool/connection.rs`,
//! `impl Drop for PoolConnection`). A caller whose runtime ends before that
//! task runs (one built around a single call and dropped when it returns)
//! drops the task, and the connection with it; a store's pools never
//! connect again ([`crate::connect`]), so the connection would be gone for
//! the store's life, and a pool of one (the watch's, a store in memory's)
//! would refuse every later call (`connection-lost`).
//!
//! So every connection a store takes is a [`Taken`], which, dropped, takes
//! the connection out of its `PoolConnection` and queues its way back in
//! [`Returns`] (sqlx's `PoolConnection::return_to_pool`, which spawns
//! nothing: the after-release rollback, a ping, and the release, still to
//! run). The queue belongs to the connections, shared by every store over
//! them, and any of their callers drives it: a call ending waits for the
//! returns of the connections let go of while it ran
//! ([`Returns::back`]), a call waiting for a connection drives every
//! return while it waits ([`Returns::acquire`]), and a close drives them
//! all ([`Returns::settle`]). A caller drives a return by polling it where
//! it lies, so a runtime that ends takes no return with it, only its turn
//! at driving; the next caller, on any runtime, drives it on. Nothing here
//! starts a task, a thread or a runtime.
//!
//! A connection let go of with a statement still running on its thread
//! (the call's future dropped mid-statement) is sound once that statement
//! ends: the commands of its way back run on that thread behind it, its
//! transaction rolled back first, at once and with no caller driving it
//! ([`Taken`]'s drop), so no lock it holds waits for the next caller. Its
//! return waits for the statement, never for the caller.

use std::future::Future;
use std::ops::{Deref, DerefMut, Range};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Wake, Waker};

use sqlx::pool::PoolConnection;
use sqlx::sqlite::{SqliteConnection, SqlitePool};
use sqlx::{Database, Sqlite, TransactionManager};

/// A connection's way back to its pool.
type Return = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The connections let go of and not yet back in their pools, and the
/// callers to wake when one of them can go on.
#[derive(Default)]
pub(crate) struct Returns {
    queue: Mutex<Queue>,
    waiting: Arc<Waiting>,
}

/// The returns not yet done, each numbered in the order it was queued.
#[derive(Default)]
struct Queue {
    next: u64,
    pending: Vec<(u64, Return)>,
}

/// The callers driving the returns: every one is woken when any return can
/// go on, or a new one is queued, so a return goes on as long as one of
/// them does.
#[derive(Default)]
struct Waiting(Mutex<Vec<Waker>>);

impl Waiting {
    /// `waker` woken at the next wake, once however often it is added.
    fn add(&self, waker: &Waker) {
        let mut wakers = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if !wakers.iter().any(|known| known.will_wake(waker)) {
            wakers.push(waker.clone());
        }
    }

    /// Every caller added since the last wake, woken.
    fn wake_all(&self) {
        let wakers = std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner));
        for waker in wakers {
            waker.wake();
        }
    }
}

impl Wake for Waiting {
    fn wake(self: Arc<Self>) {
        self.wake_all();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wake_all();
    }
}

impl Returns {
    fn queue(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `back` queued, and the callers driving the returns woken to drive it.
    fn push(&self, back: impl Future<Output = ()> + Send + 'static) {
        {
            let mut queue = self.queue();
            let at = queue.next;
            queue.next += 1;
            queue.pending.push((at, Box::pin(back)));
        }
        self.waiting.wake_all();
    }

    /// Where the next return queued falls: the returns of what a call lets
    /// go of are those from its mark before it to the mark after.
    pub(crate) fn mark(&self) -> u64 {
        self.queue().next
    }

    /// Every return queued polled once, the done ones dropped from the
    /// queue; ready once none numbered in `within` is left. The caller is
    /// woken when any return can go on, or another is queued.
    fn poll_within(&self, cx: &mut Context<'_>, within: &Range<u64>) -> Poll<()> {
        self.waiting.add(cx.waker());
        let any = Waker::from(Arc::clone(&self.waiting));
        let mut any = Context::from_waker(&any);
        let mut queue = self.queue();
        queue
            .pending
            .retain_mut(|(_, back)| back.as_mut().poll(&mut any).is_pending());
        if queue.pending.iter().any(|(at, _)| within.contains(at)) {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }

    /// Wait, driving every return, until those numbered in `within` are
    /// back in their pools.
    pub(crate) async fn back(&self, within: Range<u64>) {
        std::future::poll_fn(|cx| self.poll_within(cx, &within)).await;
    }

    /// Wait, driving every return, until every connection of `pool` is
    /// back in it: none on its way back, none held by a call.
    pub(crate) async fn settle(&self, pool: &SqlitePool) {
        loop {
            self.back(0..u64::MAX).await;
            if pool.num_idle() >= pool.size() as usize {
                return;
            }
            YieldNow(false).await;
        }
    }

    /// A connection of `pool`, as `SqlitePool::acquire` gives one, every
    /// return driven while it waits: a connection let go of by a caller
    /// gone since may be the one it waits for.
    pub(crate) async fn acquire(self: &Arc<Self>, pool: &SqlitePool) -> Result<Taken, sqlx::Error> {
        let mut acquiring = std::pin::pin!(pool.acquire());
        let conn = std::future::poll_fn(|cx| {
            if let Poll::Ready(done) = acquiring.as_mut().poll(cx) {
                return Poll::Ready(done);
            }
            let _ = self.poll_within(cx, &(0..0));
            Poll::Pending
        })
        .await?;
        Ok(Taken {
            conn: Some(conn),
            home: Arc::clone(self),
        })
    }
}

/// A connection a call took from one of the store's pools: let go of, its
/// way back is queued in its [`Returns`], not spawned on the caller's
/// runtime.
pub(crate) struct Taken {
    /// `None` once closed.
    conn: Option<PoolConnection<Sqlite>>,
    home: Arc<Returns>,
}

impl Taken {
    fn live(&self) -> &PoolConnection<Sqlite> {
        self.conn.as_ref().unwrap_or_else(|| unreachable!("closed"))
    }

    /// The connection closed, and lost to its pool, which never connects
    /// again: for a test that loses one.
    #[cfg(test)]
    pub(crate) async fn close(mut self) -> Result<(), sqlx::Error> {
        match self.conn.take() {
            Some(conn) => conn.close().await,
            None => Ok(()),
        }
    }
}

impl Deref for Taken {
    type Target = SqliteConnection;

    fn deref(&self) -> &SqliteConnection {
        self.live()
    }
}

impl DerefMut for Taken {
    fn deref_mut(&mut self) -> &mut SqliteConnection {
        self.conn.as_mut().unwrap_or_else(|| unreachable!("closed"))
    }
}

impl Drop for Taken {
    /// Whatever transaction the connection still holds ended at once, and
    /// the connection taken out of its `PoolConnection` and its way back
    /// queued.
    ///
    /// The `ROLLBACK` is queued on the connection's own thread now, not
    /// left to its way back, which waits for a caller to drive it: a
    /// transaction nobody owns (a call dropped inside sqlx's `begin_with`
    /// after its `BEGIN IMMEDIATE` ran) holds the file's write lock, and
    /// every writer, this store's next call among them, would wait on it
    /// until its busy timeout. It runs behind anything still running on
    /// that thread, and at depth 0 the thread answers it without touching
    /// SQLite (sqlx-sqlite 0.8.6, `src/connection/worker.rs`,
    /// `Command::Rollback`), so a connection let go of outside any
    /// transaction pays nothing for it.
    ///
    /// The emptied `PoolConnection`, dropped after, spawns only sqlx's
    /// upkeep of the pool's size, which a full pool skips.
    fn drop(&mut self) {
        if let Some(conn) = self.conn.as_mut() {
            <Sqlite as Database>::TransactionManager::start_rollback(conn);
            self.home.push(conn.return_to_pool());
        }
    }
}

/// A future that is pending once, so whatever holds a connection runs
/// before it is polled again; any executor, no timer.
struct YieldNow(bool);

impl Future for YieldNow {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

#[cfg(test)]
#[path = "returns.test.rs"]
mod tests;
