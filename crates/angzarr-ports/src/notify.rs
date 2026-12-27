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
//! which event and to which head, and is given the events
//! ([`CommitSignal::wrote`]), merged stream by stream while it is busy. So
//! what it costs a store is one entry for each stream it is behind on, and the
//! events up to a limit of bytes for each follower; past it the head alone is
//! kept, and who needs the events reads them. No commit waits for it.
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

use angzarr_proto::payload;
use angzarr_proto::v1::{Cover, EventPage};

use crate::send::{MaybeSend, MaybeSync};
use crate::tombstone;

/// The bytes of events ([`EventPage::size`]) kept for one follower between two of
/// its takes, of all streams together. An event past it is dropped.
const KEPT: usize = 1 << 20;

/// One stream a commit wrote: the sequence of the first event it wrote there,
/// and the stream's head after it, the sequence its next event gets, as
/// [`Head::next_sequence`](crate::Head) says it. What several commits wrote,
/// taken as one, begins where the first of them did.
///
/// `pages` are the events written, in order, each shared by whoever is told.
/// One that is not among them, written `from` to `head` all the same, was
/// dropped on the way, for want of room or because a purge deleted it, and is
/// read from the store.
///
/// A follower with a place of its own on the stream reads from there to the
/// first of these; one that keeps none reads what is missing of them.
///
/// One that begins where it ends ([`Touched::at`]) says that no event is known to
/// be written: the stream is to be looked at in the store from there on.
#[derive(Clone, Debug)]
pub struct Touched {
    pub stream: Cover,
    pub from: u64,
    pub head: u64,
    pub pages: Vec<Arc<EventPage>>,
}

impl Touched {
    /// `stream` to be looked at from `head` on, where an event may have been
    /// written or not: it begins where it ends.
    pub fn at(stream: Cover, head: u64) -> Touched {
        let (from, pages) = (head, Vec::new());
        Touched {
            stream,
            from,
            head,
            pages,
        }
    }

    /// The events `pages` written to `stream`, in order: at least one, for it
    /// begins at the first and ends past the last. Each is told of as the object
    /// it was made from, or, of bytes alone, decoded once for all who read it.
    pub fn wrote(stream: Cover, pages: &[EventPage]) -> Touched {
        let head = pages.last().map_or(0, |last| last.plain_sequence() + 1);
        let from = pages.first().map_or(head, EventPage::plain_sequence);
        let carried = pages.iter().cloned();
        let pages = carried.map(|page| Arc::new(payload::shared(page)));
        Touched {
            stream,
            from,
            head,
            pages: pages.collect(),
        }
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
    /// The streams it is told of; none, every one.
    only: Option<Wanted>,
    /// Each stream told of since its last take.
    behind: HashMap<Cover, Behind>,
    /// The bytes of the events in it.
    kept: usize,
    waiting: Option<Waker>,
}

/// Whether a follower is to be told of a stream.
type Wanted = Box<dyn Fn(&Cover) -> bool + Send + Sync>;

/// What was told of one stream.
struct Behind {
    /// From where the first event written begins to its highest head.
    written: Range<u64>,
    /// Those of the events that are kept, by sequence.
    pages: BTreeMap<u64, Arc<EventPage>>,
    /// The stream is to be looked at from the highest head on.
    look: bool,
}

impl Behind {
    /// `stream` as its follower is told of it: what was written, and that it is to
    /// be looked at past that.
    fn told(self, stream: Cover) -> impl Iterator<Item = Touched> {
        let Range { start, end } = self.written;
        let look = self.look.then(|| Touched::at(stream.clone(), end));
        let wrote = (start < end).then(|| Touched {
            stream,
            from: start,
            head: end,
            pages: self.pages.into_values().collect(),
        });
        wrote.into_iter().chain(look)
    }
}

impl Following {
    /// `touched` added to what is behind: a commit told late, after a later
    /// one to its stream, lowers no head and has its events before the later
    /// ones. A stream to be looked at hides nothing that was written, and is
    /// looked at no more once a commit past there is told of, for that commit
    /// knew what was before it. The task to wake, if one waits.
    fn told(&mut self, touched: &[Touched]) -> Option<Waker> {
        for Touched {
            stream,
            from,
            head,
            pages,
        } in touched
        {
            if self.only.as_ref().is_some_and(|wanted| !wanted(stream)) {
                continue;
            }
            let behind = (self.behind.entry(stream.clone())).or_insert_with(|| Behind {
                written: *from..*head,
                pages: BTreeMap::new(),
                look: false,
            });
            let before = behind.written.clone();
            let end = before.end.max(*head);
            behind.look = (behind.look && before.end == end) || (from == head && *head == end);
            behind.written = before.start.min(*from)..end;
            for page in pages {
                if tombstone::is(page) {
                    // What it deleted is told of to nobody any more.
                    let after = behind.pages.split_off(&page.plain_sequence());
                    let deleted = std::mem::replace(&mut behind.pages, after);
                    self.kept -= deleted.values().map(|page| page.size()).sum::<usize>();
                }
                let size = page.size();
                if self.kept + size <= KEPT {
                    let again = behind.pages.insert(page.plain_sequence(), Arc::clone(page));
                    self.kept = self.kept + size - again.map_or(0, |page| page.size());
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
    /// It, told of no stream but those that are `wanted`: the events of the
    /// others take none of its room. `wanted` is asked at every commit, on the
    /// thread that commits and under the signal's lock: it answers at once, from
    /// what it holds, and calls nothing that commits, follows or panics.
    #[must_use]
    pub fn only(self, wanted: impl Fn(&Cover) -> bool + Send + Sync + 'static) -> Follower {
        let mut signal = lock(&self.shared);
        let following = signal.followers.entry(self.place).or_default();
        following.behind.retain(|stream, _| wanted(stream));
        let left = following.behind.values().flat_map(|one| one.pages.values());
        following.kept = left.map(|page| page.size()).sum();
        following.only = Some(Box::new(wanted));
        drop(signal);
        self
    }

    /// The streams written since the last call, each once, from the first
    /// event written to its highest head, with the events there was room for,
    /// in no order; it waits until there is one. One to be looked at past that is
    /// told of once more, right after, as [`Touched::at`] its head. Dropped while it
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
        following.kept = 0;
        let told = |(stream, behind): (Cover, Behind)| behind.told(stream);
        Poll::Ready(behind.into_iter().flat_map(told).collect())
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
    /// this call on, a purge's tombstone among it, with every event it wrote,
    /// by the time the call that committed answers. When that call's caller has
    /// gone it is told all the same, but where nobody knows whether the commit
    /// landed it is told to look at the stream from where that commit was to write
    /// ([`Touched::at`]): an event that may not be stored is given to nobody, and no
    /// head is claimed for it. A position moved, a dead letter, a suspension or a refused write tells
    /// nothing.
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
