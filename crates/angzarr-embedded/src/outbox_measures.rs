//! What a store's handlers have yet to do, measured (MANAGE-MEASURE-001 and -003).
//!
//! A collection of measures waits for nobody, and a store's read is not done at once: so
//! each collection is told what was read last, and has it read again for the next
//! ([`OutboxWaits::now`]). The numbers are a collection old at most, the ages as of now;
//! where nobody collects, nothing is read. The reading is one task on the host's
//! executor, one read at a time: whoever asks meanwhile asks together for one more. A
//! read that fails leaves the numbers as they are, and the ages go on.

use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use angzarr_bus::StopHandle;
use angzarr_ports::metrics::{Metrics, OutboxWait, OutboxWaits};
use angzarr_ports::{Backlog, EventStore, Spawn, Time, Timestamp};
use futures_util::future::select;
use futures_util::task::AtomicWaker;

/// The numbers read last, and whether they are to be read again.
struct Read {
    /// None until the first read has come back, and once there are no more.
    last: Mutex<Vec<Backlog>>,
    asked: AtomicBool,
    reader: AtomicWaker,
    time: Arc<dyn Time>,
}

impl Read {
    fn last(&self) -> MutexGuard<'_, Vec<Backlog>> {
        self.last.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wait until somebody asks; what was asked before is one ask.
    async fn asked(&self) {
        std::future::poll_fn(|cx| {
            self.reader.register(cx.waker());
            match self.asked.swap(false, Ordering::AcqRel) {
                true => std::task::Poll::Ready(()),
                false => std::task::Poll::Pending,
            }
        })
        .await;
    }
}

impl OutboxWaits for Read {
    fn now(&self) -> Vec<OutboxWait> {
        let last = self.last().clone();
        self.asked.store(true, Ordering::Release);
        self.reader.wake();
        let now = self.time.now();
        // Never below nothing: a clock is set, and another computer's may be ahead.
        let age = |since: Option<Timestamp>| {
            let age = since.and_then(|since| Duration::try_from(now.duration_since(since)).ok());
            age.unwrap_or_default()
        };
        let wait = |one: Backlog| OutboxWait {
            handler: one.hearer,
            entries: one.entries,
            oldest_age: age(one.oldest),
            dead_letters: one.dead_letters,
            oldest_dead_letter_age: age(one.oldest_dead_letter),
        };
        last.into_iter().map(wait).collect()
    }
}

/// A store's handlers, measured until this is dropped or [`ended`](Self::ended).
pub(crate) struct Measured {
    /// What the measures ask, for as long as this is here.
    _read: Arc<Read>,
    ending: StopHandle,
    ended: angzarr_bus::Stop,
}

/// What the reading holds: the store is gone by the time that the end is told.
struct Reading<S> {
    store: Arc<S>,
    handlers: Vec<String>,
    end: End,
}

impl<S: EventStore> Reading<S> {
    /// Read each time it is asked for, for ever.
    async fn goes_on(&self) {
        let names: Vec<&str> = self.handlers.iter().map(String::as_str).collect();
        loop {
            self.end.read.asked().await;
            if let Ok(backlogs) = self.store.backlog(&names).await {
                *self.end.read.last() = backlogs;
            }
        }
    }
}

/// Dropped with the reading, however that ends.
struct End {
    read: Arc<Read>,
    ended: StopHandle,
}

impl Drop for End {
    fn drop(&mut self) {
        self.read.last().clear();
        self.ended.fire();
    }
}

impl Measured {
    /// What `store` holds for `handlers`, for `metrics` to ask, read on `spawn`; none of
    /// no handler.
    pub(crate) fn start<S: EventStore + 'static>(
        store: Arc<S>,
        handlers: Vec<String>,
        (metrics, time): (&dyn Metrics, Arc<dyn Time>),
        spawn: &dyn Spawn,
    ) -> Option<Measured> {
        if handlers.is_empty() {
            return None;
        }
        let read = Arc::new(Read {
            last: Mutex::default(),
            asked: AtomicBool::new(false),
            reader: AtomicWaker::new(),
            time,
        });
        let (ending, stop) = angzarr_bus::stop();
        let (last, ended) = angzarr_bus::stop();
        let end = End {
            read: Arc::clone(&read),
            ended: last,
        };
        let reading = Reading {
            store,
            handlers,
            end,
        };
        spawn.spawn(Box::pin(async move {
            select(pin!(stop.fired()), pin!(reading.goes_on())).await;
        }));
        let waits: Arc<dyn OutboxWaits> = read.clone();
        metrics.outbox(&waits);
        Some(Measured {
            _read: read,
            ending,
            ended,
        })
    }

    /// Reads no more: once this is over, the store is let go of.
    pub(crate) async fn ended(&self) {
        self.ending.fire();
        self.ended.fired().await;
    }
}

impl Drop for Measured {
    fn drop(&mut self) {
        self.ending.fire();
    }
}

#[cfg(test)]
#[path = "outbox_measures.test.rs"]
mod tests;
