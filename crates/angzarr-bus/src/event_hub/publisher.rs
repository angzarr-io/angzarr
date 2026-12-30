//! [`Publisher`]: what puts a store's events on a broker, for the handlers of other
//! programs.
//!
//! To the store the broker is one more hearer of its events: each has an entry until the
//! broker has it ([`EventStore::write`]). A save answers which wait ([`Written::waiting`]),
//! and the publisher is told of them ([`Publisher::told`]). It keeps no position, for the
//! entries say more.
//!
//! - **A sweep** sends what waits on one stream, lowest first, at most 64 events in a turn, and
//!   removes the entries of those that the broker took, and of no other. The events come
//!   along with the save that wrote them, so only older ones are read.
//! - **An event that the broker does not take** stops none after it, nor do a hundred. Its entry stays, and the
//!   stream is swept again after a pause on the host's curve, or at once when it is
//!   told of a new event. So a later one may be on the broker first: a handler reads what it
//!   misses from its source.
//! - **While the broker is away** a sweep ends after a page of which it took nothing. Nothing is
//!   given up, and there is no dead letter. A [`Publish`] whose broker is known to be away
//!   fails at once: one that waits keeps its instance, and every stream behind it.
//! - **While the broker is full** a stream stops at the event that there is no room for, and
//!   nothing goes past it: it is taken once there is room. Tried again as in an outage.
//! - **At a start** it sends what the store has for it ([`Opener`]). While the broker is away, or
//!   full for 256 streams, it takes up no more than it has in hand.
//! - **Several copies** send without a lock. An event can be sent twice: by two copies, or
//!   again after a crash between the broker's answer and the removal. Its receivers drop it by
//!   their positions. What a copy leaves that is gone for good, another takes up
//!   ([`second_look`]).
//! - **What was deleted here is not sent**: it is looked at before each send, so only the
//!   one under way as the delete is told still goes out. The delete follows it. What
//!   another copy deletes is not told of here: after a pause the store is asked what still
//!   waits, so only what a sweep had in hand by then may go out after the delete.
//! - **With its trace.** The [`Publish`] finds the trace that the event was recorded in
//!   beside its call ([`taken`](angzarr_ports::trace::taken)), to go beside the message.
//!
//! [`Written::waiting`]: angzarr_ports::Written::waiting

mod mail;
mod second_look;
mod sweep;

use std::convert::Infallible;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;

use angzarr_ports::{Backoff, EventStore, MaybeSend, MaybeSync, Spawn, Time, Touched};
use angzarr_proto::CodedError;
use coded_diagnostic::Diagnostic;
use futures_channel::oneshot;

use super::opening::Opener;
use super::{LetGo, StreamKey};
use crate::component::{self, Limits, Running};
use crate::{Publish, RetryPolicy, StopHandle};
use second_look::SecondLook;
use sweep::Sweeper;

/// Told once for each sweep that left something, for the host: the stream, the first event
/// that the broker did not take (none, where the store failed), why, and how many
/// sweeps of the stream failed in a row, this one included.
pub type Held = Arc<dyn HearsHeld>;

/// What [`Held`] calls: `Send` and `Sync` where there are threads.
pub trait HearsHeld: Fn(&StreamKey, Option<u64>, &CodedError, u32) + MaybeSend + MaybeSync {}

impl<F> HearsHeld for F where
    F: Fn(&StreamKey, Option<u64>, &CodedError, u32) + MaybeSend + MaybeSync
{
}

/// Told once as a stream that a sweep had left something on ([`Held`]) has nothing left: the
/// stream, and the sequence after the last event that waited, as far as is known.
pub type Over = Arc<dyn HearsOver>;

/// What [`Over`] calls: `Send` and `Sync` where there are threads.
pub trait HearsOver: Fn(&StreamKey, u64) + MaybeSend + MaybeSync {}

impl<F: Fn(&StreamKey, u64) + MaybeSend + MaybeSync> HearsOver for F {}

/// What a publisher is made of.
pub struct Publishing<B, S> {
    /// What takes the events.
    pub to: B,
    /// Where they are, with the entries.
    pub store: Arc<S>,
    /// How many streams it sweeps at once.
    pub instances: NonZeroUsize,
    /// The delays between the sweeps of a stream that has something left. They never end.
    pub retry: Backoff,
    /// How this runtime codes a failure, the broker's and the store's.
    pub coded: fn(&dyn Diagnostic) -> CodedError,
    pub held: Held,
    pub over: Over,
}

/// A started publisher. See the module. Dropped, it stops: the steps running finish.
pub struct Publisher {
    running: Running<Infallible, Infallible>,
    /// Ends the start and the second look, at a stop and when this is dropped.
    tasks: LetGo,
    ended: [oneshot::Receiver<()>; 2],
}

impl Publisher {
    /// Start the one that hears of events as `name`: its tasks go to `spawn` now, and none
    /// after; its delays pass on `time`. It sends what waits for it, and what it is told of
    /// from here on.
    pub fn start<B, S>(
        name: &str,
        publishing: Publishing<B, S>,
        spawn: &dyn Spawn,
        time: Arc<dyn Time>,
    ) -> Publisher
    where
        B: Publish + 'static,
        S: EventStore + 'static,
    {
        let limits = Limits {
            instances: publishing.instances,
            // Nobody calls it.
            waiting: 0,
        };
        let retry = RetryPolicy {
            backoff: publishing.retry,
        };
        let sweeper = Arc::new(Sweeper::new(name, publishing, Arc::clone(&time)));
        let running = component::start(name, Arc::clone(&sweeper), limits, spawn, time.clone());
        let (stop, stopped) = crate::stop();
        let opener = Opener {
            waits: Arc::clone(&sweeper),
            retry,
            time: Arc::clone(&time),
            opening: running.opening(),
        };
        let (opens, opened) = opener.run(stopped.clone());
        spawn.spawn(Box::pin(opens));
        let second_look = SecondLook {
            looked: sweeper,
            time,
            notices: running.notices(),
        };
        let (looks, looked) = second_look.run(stopped);
        spawn.spawn(Box::pin(looks));
        Publisher {
            running,
            tasks: LetGo(stop),
            ended: [opened, looked],
        }
    }

    /// A save on a stream left something for the broker there ([`Waiting::told`]). Nothing,
    /// once it stops: the store keeps it for the next start.
    ///
    /// [`Waiting::told`]: angzarr_ports::Waiting::told
    pub fn told(&self, saved: Touched) {
        let _ = self.running.notices().tell(saved);
    }

    /// Wait until each stream that waited at the start had its turn, and nothing is left to
    /// send. A stream that has something left is waited for as long as its sweeps fail, as of
    /// [`Hub::quiet`](super::Hub::quiet), whose number this answers.
    pub fn quiet(&self) -> impl Future<Output = u64> + MaybeSend + 'static {
        self.running.quiet()
    }

    /// What cuts off the steps that run, for a host whose time for the stop is up: what they
    /// were sending keeps its entries.
    pub fn cut(&self) -> StopHandle {
        self.running.cut()
    }

    /// Stop it: a sweep's turn that runs finishes, and no other begins. The future ends with
    /// the tasks, and answers as of [`Hub::stop`](super::Hub::stop).
    pub fn stop(self) -> impl Future<Output = usize> + MaybeSend + 'static {
        let Publisher {
            running,
            tasks,
            ended,
        } = self;
        drop(tasks);
        let stopped = running.stop();
        async move {
            let left = stopped.await.unhandled.len();
            for ended in ended {
                // However it ended: dropped, it has let go of the store as well.
                let _ = ended.await;
            }
            left
        }
    }
}

#[cfg(test)]
#[path = "publisher.test.rs"]
mod tests;
