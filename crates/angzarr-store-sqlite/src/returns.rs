//! The way back to its pool of a connection a call lets go of: the
//! store's to drive, never left to a runtime.
//!
//! sqlx gives a dropped `PoolConnection` back on a task spawned on the
//! runtime of whoever dropped it (sqlx-core 0.9.1, `src/pool/connection.rs`,
//! `impl Drop for PoolConnection`). A caller whose runtime ends before that
//! task runs (one built around a single call and dropped when it returns)
//! drops the task, and the connection with it; a store's pools never
//! connect again ([`crate::connect`]), so the connection would be gone for
//! the store's life, and a pool of one (the watch's, a store in memory's)
//! would refuse every later call (`connection-lost`).
//!
//! So every connection a store takes is a [`Taken`], which, dropped, takes
//! the connection out of its `PoolConnection` and starts its way back
//! (sqlx's `PoolConnection::return_to_pool`, which spawns nothing: the
//! after-release check, a ping, and the release) on the spot, polled once
//! there, so the connection's thread answers the ping while the caller goes
//! on. What is not done at once is queued in [`Returns`], which belongs to
//! the connections, shared by every store over them. No call waits for a
//! return as it ends: a call taking a connection first puts back every
//! connection whose way back can finish without waiting, and waits only
//! when its pool has no connection free, driving every return while it
//! waits ([`Returns::acquire`]); a close drives them all
//! ([`Returns::settle`]). A caller drives a return by polling it where it
//! lies, so a runtime that ends takes no return with it, only its turn at
//! driving; the next caller, on any runtime, drives it on. Nothing here
//! starts a task, a thread or a runtime.
//!
//! Between calls, then, a connection may still be on its way back, holding
//! its place in the pool until the store's next call or close puts it
//! back: a host closes the pools through
//! [`SqliteConnections::close`](crate::SqliteConnections::close), and
//! shares them between stores by cloning one [`SqliteConnections`](crate::SqliteConnections),
//! never by making two over the same pools, whose callers would not drive
//! each other's returns.
//!
//! A connection let go of with a statement still running on its thread
//! (the call's future dropped mid-statement) is sound once that statement
//! ends: the commands of its way back run on that thread behind it, its
//! transaction's rollback queued first, at once and with no caller driving
//! it, by whatever owned the transaction as it dropped (sqlx's
//! `Transaction`, a read unit), and a `BEGIN` cancelled before its answer
//! rolled back by the thread itself (sqlx-sqlite 0.9.1,
//! `src/connection/worker.rs`, `Command::Begin`), so no lock it holds waits
//! for the next caller. Its return waits for the statement, never for the
//! caller.
//!
//! A `COMMIT` cut off so may still land, with no caller left to tell the
//! store's followers. What it was to hand over goes with the connection
//! ([`Taken::hand_over`]) and is told each time its return can go on: the
//! first is when the connection's thread answers the return's first command,
//! which it runs after the `COMMIT`. That is the thread's own wake, so the
//! followers hear of it though no caller comes to drive the return.
//! Whether the `COMMIT` landed is not known here, so they are told to look at the
//! streams from where it was to write ([`Touched::at`]), and neither given the
//! events nor told of a head, which a failed one did not store: they read what is
//! there.

use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Wake, Waker};

use angzarr_ports::{CommitSignal, Touched};
use sqlx::pool::PoolConnection;
use sqlx::sqlite::{SqliteConnection, SqlitePool};
use sqlx::Sqlite;

/// What a commit hands to the store's followers once it has ended.
pub(crate) struct HandOver {
    pub(crate) signal: CommitSignal,
    pub(crate) touched: Vec<Touched>,
}

impl HandOver {
    pub(crate) fn tell(&self) {
        self.signal.wrote(&self.touched);
    }

    /// It, of a commit whose answer nobody had: its events may not be stored.
    fn unanswered(mut self) -> HandOver {
        for touched in &mut self.touched {
            touched.head = touched.from;
            touched.pages.clear();
        }
        self
    }
}

/// A connection's way back to its pool.
struct Return {
    back: Pin<Box<dyn Future<Output = ()> + Send>>,
    goes_on: Arc<GoesOn>,
}

impl Return {
    /// Polled once, by whichever caller: what wakes it is its own
    /// ([`GoesOn`]), so no caller that drives it takes that away.
    fn step(&mut self) -> Poll<()> {
        let waker = Waker::from(Arc::clone(&self.goes_on));
        self.back.as_mut().poll(&mut Context::from_waker(&waker))
    }
}

/// A return that can go on: what a commit left to be told is told, and the
/// callers waiting are woken to drive it.
struct GoesOn {
    waiting: Arc<Waiting>,
    owed: Option<HandOver>,
}

impl GoesOn {
    fn tell(&self) {
        if let Some(owed) = &self.owed {
            owed.tell();
        }
    }
}

impl Wake for GoesOn {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.tell();
        self.waiting.wake_all();
    }
}

/// The connections let go of and not yet back in their pools, and the
/// callers to wake when one of them can go on.
#[derive(Default)]
pub(crate) struct Returns {
    pending: Mutex<Vec<Return>>,
    waiting: Arc<Waiting>,
}

/// The callers waiting on the returns: every one is woken when any return
/// can go on, or a new one is queued, so a return goes on as long as one
/// of them waits.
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

impl Returns {
    fn pending(&self) -> MutexGuard<'_, Vec<Return>> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `back` polled once, now, by no caller in particular: it goes as
    /// far as it can without waiting (a ping sent to the connection's
    /// thread), and wakes the callers waiting on the returns when it can go
    /// on. Not done, it is queued and they are woken to drive it. `owed` is
    /// told as it goes on, and once it is done.
    fn push(&self, back: impl Future<Output = ()> + Send + 'static, owed: Option<HandOver>) {
        let goes_on = Arc::new(GoesOn {
            waiting: Arc::clone(&self.waiting),
            owed: owed.map(HandOver::unanswered),
        });
        let mut back = Return {
            back: Box::pin(back),
            goes_on,
        };
        if back.step().is_ready() {
            back.goes_on.tell();
            return;
        }
        self.pending().push(back);
        self.waiting.wake_all();
    }

    /// Every return queued polled once, the done ones dropped from the
    /// queue, waiting on none: whether none is left. One done before its
    /// wake came is told here, once the queue is let go: a follower woken
    /// may take a connection.
    fn drive(&self) -> bool {
        let mut done = Vec::new();
        let mut pending = self.pending();
        pending.retain_mut(|back| {
            let going = back.step().is_pending();
            if !going {
                done.push(Arc::clone(&back.goes_on));
            }
            going
        });
        let none_left = pending.is_empty();
        drop(pending);
        for back in done {
            back.tell();
        }
        none_left
    }

    /// Every return driven; ready once none is left. The caller is woken
    /// when any return can go on, or another is queued.
    fn poll_all(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.waiting.add(cx.waker());
        if self.drive() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    /// Wait, driving every return, until every connection of `pool` is
    /// back in it: none on its way back, none held by a call.
    pub(crate) async fn settle(&self, pool: &SqlitePool) {
        loop {
            std::future::poll_fn(|cx| self.poll_all(cx)).await;
            if pool.num_idle() >= pool.size() as usize {
                return;
            }
            YieldNow(false).await;
        }
    }

    /// A connection of `pool`, as `SqlitePool::acquire` gives one. Every
    /// connection whose way back can finish without waiting is put back
    /// first; if none of `pool`'s is free, every return is driven while it
    /// waits: a connection let go of by a caller gone since may be the
    /// one it waits for. A caller is added to the waiting before the
    /// returns are driven again, so a return that can go on between the
    /// two is driven by the second, or wakes it.
    pub(crate) async fn acquire(self: &Arc<Self>, pool: &SqlitePool) -> Result<Taken, sqlx::Error> {
        let mut acquiring = std::pin::pin!(pool.acquire());
        let conn = std::future::poll_fn(|cx| {
            self.drive();
            if let Poll::Ready(done) = acquiring.as_mut().poll(cx) {
                return Poll::Ready(done);
            }
            self.waiting.add(cx.waker());
            self.drive();
            acquiring.as_mut().poll(cx)
        })
        .await?;
        Ok(Taken {
            conn: Some(conn),
            #[cfg(feature = "purge")]
            patience: None,
            home: Arc::clone(self),
            hand_over: None,
        })
    }
}

/// A connection a call took from one of the store's pools: let go of, its
/// way back is started on the spot and, unless done at once, queued in its
/// [`Returns`], never spawned on the caller's runtime.
pub(crate) struct Taken {
    /// `None` once closed.
    conn: Option<PoolConnection<Sqlite>>,
    /// The busy timeout, in milliseconds, its way back gives it again:
    /// `None` while it has its own ([`Taken::waiting_on_no_lock`]).
    #[cfg(feature = "purge")]
    patience: Option<i64>,
    home: Arc<Returns>,
    /// What the commit running on it hands over: put there before the
    /// `COMMIT` is sent and taken once it is answered, so it is there as the
    /// connection is let go of only when the caller left in between.
    hand_over: Option<HandOver>,
}

impl Taken {
    fn live(&self) -> &PoolConnection<Sqlite> {
        self.conn.as_ref().unwrap_or_else(|| unreachable!("closed"))
    }

    /// The connection, waiting on no lock from here until it is let go of:
    /// its busy timeout is 0, and its way back gives it its own again, so a
    /// caller gone at any point leaves no impatient connection to the next.
    #[cfg(feature = "purge")]
    pub(crate) async fn waiting_on_no_lock(
        &mut self,
    ) -> Result<&mut SqliteConnection, sqlx::Error> {
        let own = sqlx::query_scalar("PRAGMA busy_timeout")
            .fetch_one(&mut **self)
            .await?;
        // Before the timeout is changed: the change may land with this
        // call dropped before its answer.
        self.patience = Some(own);
        sqlx::query("PRAGMA busy_timeout = 0")
            .execute(&mut **self)
            .await?;
        Ok(&mut **self)
    }

    /// The connection, and apart from it where its commit's hand-over is
    /// put while a transaction holds the connection.
    pub(crate) fn committing(&mut self) -> (&mut SqliteConnection, &mut Option<HandOver>) {
        let conn = self.conn.as_mut().unwrap_or_else(|| unreachable!("closed"));
        (conn, &mut self.hand_over)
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
    /// The connection taken out of its `PoolConnection` and its way back
    /// started ([`Returns`]). Its transaction, if it holds one, has had its
    /// rollback queued already by whatever owned it (see the module's
    /// docs); the way back's own rollback ([`crate::connect`]'s pool)
    /// covers what a host's code began by hand.
    ///
    /// The emptied `PoolConnection`, dropped after, spawns only sqlx's
    /// upkeep of the pool's size, which a full pool skips.
    fn drop(&mut self) {
        if let Some(conn) = self.conn.as_mut() {
            #[cfg(feature = "purge")]
            if let Some(own) = self.patience {
                patient_again(conn, own);
            }
            self.home.push(conn.return_to_pool(), self.hand_over.take());
        }
    }
}

/// The busy timeout of `conn` set to `own` milliseconds again by its thread,
/// before anything it is sent from here on, its way back included: the first
/// poll sends the statement, and nobody waits for its answer (sqlx-sqlite 0.9.1,
/// `src/connection/worker.rs`, `Command::Execute`: the statement runs before its
/// answer is sent). So no way back holds a `PoolConnection`, which only a
/// runtime can drop, and a store goes wherever it is dropped.
#[cfg(feature = "purge")]
fn patient_again(conn: &mut SqliteConnection, own: i64) {
    let again = sqlx::AssertSqlSafe(format!("PRAGMA busy_timeout = {own}"));
    let mut again = std::pin::pin!(sqlx::query(again).persistent(false).execute(conn));
    // Sending it fails only to a thread that is gone, which the return's own
    // ping then finds, and closes the connection.
    let _ = again.as_mut().poll(&mut Context::from_waker(Waker::noop()));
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
