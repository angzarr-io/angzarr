//! [`CommitNotify`]: a push when a commit lands, so a reader that follows a
//! store wakes on the commit rather than polling for it.
//!
//! A store that pushes keeps one [`CommitSignal`], shared by every handle in
//! this process whose commits are that store's, and calls
//! [`CommitSignal::notify`] after each successful commit (never before it
//! lands, never for a refused write). A follower arms a [`CommitWait`]
//! BEFORE it reads, then reads, then awaits the wait: a commit that lands
//! after the arming resolves it, whether it lands before the read (the read
//! sees it, and the wait resolves at once: one extra read) or after (the
//! wait resolves then). So nothing committed after the arming is missed.
//!
//! A [`Follower`] is told, besides, which streams each commit wrote, from
//! which event and to which head ([`CommitSignal::wrote`]), merged stream by stream while it is
//! busy, so what it costs a store is one entry for each stream it is behind
//! on, and no commit waits for it.
//!
//! The signal reaches this process only. A commit from another process (or
//! through a handle that does not share the signal) never notifies it: a
//! follower that must see those keeps [`Watch`](crate::Watch)'s change token
//! as its fallback, polled.
//!
//! Runtime-agnostic: std's `Mutex` and `Waker` alone, no async runtime, and
//! it builds for `wasm32`.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Waker};

use angzarr_proto::v1::Cover;

use crate::send::{MaybeSend, MaybeSync};

/// One stream a commit wrote: the sequence of the first event it wrote there,
/// and the stream's head after it, the sequence its next event gets, as
/// [`Head::next_sequence`](crate::Head) says it. What several commits wrote,
/// taken as one, begins where the first of them did.
///
/// A follower with a place of its own on the stream reads from there to the
/// head; one that keeps none reads what was written, `from` to `head`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Touched {
    pub stream: Cover,
    pub from: u64,
    pub head: u64,
}

impl Touched {
    /// `stream` told of again at `head`, no event written: it begins where it
    /// ends.
    pub fn at(stream: Cover, head: u64) -> Touched {
        let from = head;
        Touched { stream, from, head }
    }
}

/// A store's commit signal: clones share one. See the module.
#[derive(Clone, Default)]
pub struct CommitSignal {
    shared: Arc<Mutex<Signal>>,
}

/// What the clones share: how many commits were signalled, the tasks
/// waiting for the next, by waiter, and what each follower has yet to take.
#[derive(Default)]
struct Signal {
    commits: u64,
    next_waiter: u64,
    waiting: BTreeMap<u64, Waker>,
    next_follower: u64,
    followers: BTreeMap<u64, Following>,
}

/// What one follower has yet to take, and the task that waits for it.
#[derive(Default)]
struct Following {
    /// Each stream told of since its last take: from where the first event
    /// written begins to its highest head.
    behind: HashMap<Cover, Range<u64>>,
    waiting: Option<Waker>,
}

impl Following {
    /// `touched` added to what is behind: a commit told late, after a later
    /// one to its stream, lowers no head, and one told of again with nothing
    /// written hides nothing that was. The task to wake, if one waits.
    fn told(&mut self, touched: &[Touched]) -> Option<Waker> {
        for Touched { stream, from, head } in touched {
            match self.behind.get_mut(stream) {
                Some(at) => *at = at.start.min(*from)..at.end.max(*head),
                None => {
                    self.behind.insert(stream.clone(), *from..*head);
                }
            }
        }
        self.waiting.take()
    }
}

fn lock(shared: &Mutex<Signal>) -> MutexGuard<'_, Signal> {
    // Nothing panics under the lock with the state half-changed.
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

impl CommitSignal {
    /// A signal no commit has notified yet.
    pub fn new() -> CommitSignal {
        CommitSignal::default()
    }

    /// A commit that wrote no stream landed: every [`CommitWait`] armed
    /// before now resolves, and each task waiting on one is woken.
    pub fn notify(&self) {
        self.wrote(&[]);
    }

    /// A commit that wrote the streams of `touched` landed: each follower is
    /// told of them, and every wait resolves as for [`notify`](Self::notify).
    /// It never waits on a follower.
    pub fn wrote(&self, touched: &[Touched]) {
        let woken = {
            let mut signal = lock(&self.shared);
            signal.commits = signal.commits.wrapping_add(1);
            let mut woken: Vec<Waker> = std::mem::take(&mut signal.waiting).into_values().collect();
            if !touched.is_empty() {
                let followers = signal.followers.values_mut();
                woken.extend(followers.filter_map(|follower| follower.told(touched)));
            }
            woken
        };
        for waker in woken {
            waker.wake();
        }
    }

    /// A follower told of every commit from this call on.
    pub fn follow(&self) -> Follower {
        let mut signal = lock(&self.shared);
        let place = signal.next_follower;
        signal.next_follower = place.wrapping_add(1);
        signal.followers.insert(place, Following::default());
        Follower {
            shared: Arc::clone(&self.shared),
            place,
        }
    }

    /// The signal, held without keeping it: for a registry of the signals
    /// live handles share (one per file, say), which forgets one once no
    /// handle holds it.
    pub fn downgrade(&self) -> WeakCommitSignal {
        WeakCommitSignal {
            shared: Arc::downgrade(&self.shared),
        }
    }

    /// A wait armed now: it resolves at the first [`notify`](Self::notify)
    /// after this call.
    pub fn wait(&self) -> CommitWait {
        CommitWait {
            armed_at: lock(&self.shared).commits,
            shared: Arc::clone(&self.shared),
            waiter: None,
        }
    }
}

/// A [`CommitSignal`] held without keeping it ([`CommitSignal::downgrade`]).
#[derive(Clone, Default)]
pub struct WeakCommitSignal {
    shared: Weak<Mutex<Signal>>,
}

impl WeakCommitSignal {
    /// The signal, while a clone of it (or a wait on it) is still held.
    pub fn upgrade(&self) -> Option<CommitSignal> {
        self.shared.upgrade().map(|shared| CommitSignal { shared })
    }
}

/// A wait for the next commit after it was armed ([`CommitSignal::wait`],
/// [`CommitNotify::next_commit`]): a future that resolves once one lands.
/// Dropped, it leaves nothing behind.
pub struct CommitWait {
    shared: Arc<Mutex<Signal>>,
    armed_at: u64,
    /// Its place among the waiting, once it has been polled and found
    /// nothing.
    waiter: Option<u64>,
}

impl Future for CommitWait {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        let mut signal = lock(&this.shared);
        if signal.commits != this.armed_at {
            if let Some(waiter) = this.waiter.take() {
                signal.waiting.remove(&waiter);
            }
            return Poll::Ready(());
        }
        let waiter = match this.waiter {
            Some(waiter) => waiter,
            None => {
                let waiter = signal.next_waiter;
                signal.next_waiter = waiter.wrapping_add(1);
                this.waiter = Some(waiter);
                waiter
            }
        };
        signal.waiting.insert(waiter, cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for CommitWait {
    fn drop(&mut self) {
        if let Some(waiter) = self.waiter.take() {
            lock(&self.shared).waiting.remove(&waiter);
        }
    }
}

/// The streams a store's commits wrote, as they land
/// ([`CommitNotify::follow`]). Dropped, it leaves nothing behind.
pub struct Follower {
    shared: Arc<Mutex<Signal>>,
    /// Its place among the followers.
    place: u64,
}

impl Follower {
    /// The streams written since the last call, each once, from the first
    /// event written to its highest head, in no order; it waits until there is one. Dropped while it
    /// waits, it loses nothing: the next call has it.
    pub async fn next(&mut self) -> Vec<Touched> {
        std::future::poll_fn(|cx| self.poll_next(cx)).await
    }

    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Vec<Touched>> {
        // The waker replaced is dropped once the lock is let go: it may hold
        // the last of a task, and that task a follower of this signal.
        let _replaced: Option<Waker>;
        let mut signal = lock(&self.shared);
        let following = signal.followers.entry(self.place).or_default();
        if following.behind.is_empty() {
            _replaced = following.waiting.replace(cx.waker().clone());
            return Poll::Pending;
        }
        let behind = std::mem::take(&mut following.behind);
        let touched = |(stream, written): (Cover, Range<u64>)| Touched {
            stream,
            from: written.start,
            head: written.end,
        };
        Poll::Ready(behind.into_iter().map(touched).collect())
    }
}

impl Drop for Follower {
    fn drop(&mut self) {
        // Its waker is dropped once the lock is let go, as above.
        let left = lock(&self.shared).followers.remove(&self.place);
        drop(left);
    }
}

/// Opt-in: a push when this store commits, through this handle or any
/// other in this process that shares its commits. Never for another
/// process's commit: [`Watch`](crate::Watch) is the fallback that sees
/// those.
pub trait CommitNotify: MaybeSend + MaybeSync {
    /// A wait armed now, resolved by the first successful commit after this
    /// call. Arm it before reading, so a commit between the read and the
    /// wait is not missed.
    fn next_commit(&self) -> CommitWait;

    /// A follower attached now: told of every stream a commit writes from
    /// this call on, by the time the call that committed answers, and even
    /// when that call's caller has gone. A stream whose events may be handled
    /// again is told too, at the head it has: a letter that parked it
    /// removed or replayed, a suspension of it lifted (the one stream
    /// it held, in its edition). So a stream may be told of at a head already given. A
    /// suspension of a whole aggregate names no stream, so lifting one tells
    /// nothing; nor does a position moved, or a refused write.
    fn follow(&self) -> Follower;
}

impl<T: CommitNotify + ?Sized> CommitNotify for Arc<T> {
    fn next_commit(&self) -> CommitWait {
        (**self).next_commit()
    }

    fn follow(&self) -> Follower {
        (**self).follow()
    }
}

#[cfg(test)]
#[path = "notify.test.rs"]
mod tests;
