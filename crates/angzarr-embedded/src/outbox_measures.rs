//! What a store's handlers have yet to do, and which are suspended, measured
//! (MANAGE-MEASURE-001 and -003).
//!
//! A collection of measures waits for nobody, and a store's read is not done at once: so
//! each collection is told what was read last, and has it read again for the next
//! ([`OutboxWaits::now`]). The numbers are a collection old at most, the ages as of now;
//! where nobody collects, nothing is read. A handler that was suspended before the start
//! is told of so, though no event comes for it. The reading is one task on the host's
//! executor, one read at a time: whoever asks meanwhile asks together for one more.
//!
//! Behind a broker a handler has nothing in the store, so its oldest event is the oldest that
//! this copy has of the broker's, as of now ([`Hub::oldest`](angzarr_bus::event_hub::Hub)).
//!
//! A read that fails leaves the numbers as they are, and the ages go on, until they were
//! read more than an hour ago ([`KEPT`]): nothing is told then, for a 0 that nobody can
//! vouch for says that all is well. A read that has not come back after a minute
//! ([`LIMIT`]) has failed: the next collection finds it so, and has the store read anew.
//! No clock is waited on for either. The log is told of the first failure, and of no
//! other until a read has succeeded.

use std::collections::HashMap;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use angzarr_bus::StopHandle;
use angzarr_ports::buffer::Buffer;
use angzarr_ports::metrics::{Metrics, OutboxWait, OutboxWaits};
use angzarr_ports::{Backlog, Cause, RuntimeStore as _, Spawn, Store, StoreError, Time, Timestamp};
use coded_diagnostic::{code, Diagnostic};
use futures_util::future::{select, Either};
use futures_util::task::AtomicWaker;

use super::log;
use crate::event_handlers::Runs;
use crate::publish::PUBLISHER;

/// How long after they were read the numbers are told: as long as a store may be out of
/// reach and what waits be known all the same (C-2485).
const KEPT: Duration = Duration::from_secs(60 * 60);
/// How long a read may take.
const LIMIT: Duration = Duration::from_secs(60);

/// A read of what waits that did not come back in time.
#[derive(Debug)]
pub(crate) struct MeasuresOverdue;

impl std::fmt::Display for MeasuresOverdue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for MeasuresOverdue {
    fn code(&self) -> &str {
        code!("measures-overdue")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        Vec::new()
    }
}

/// The numbers read last, and whether they are to be read again.
struct Read {
    /// With when they were read; none until the first read has come back, and once there
    /// are no more.
    last: Mutex<Option<(Duration, Vec<Backlog>)>>,
    asked: AtomicBool,
    reader: AtomicWaker,
    time: Arc<dyn Time>,
    holds: Holds,
}

/// Each handler as it runs, which knows what a broker brought it. They are not kept from
/// their end.
type Holds = HashMap<String, Weak<dyn Runs>>;

/// Who measures, and the time.
type Measures = (Arc<dyn Metrics>, Arc<dyn Time>);

impl Read {
    fn last(&self) -> MutexGuard<'_, Option<(Duration, Vec<Backlog>)>> {
        self.last.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The numbers, unless they were read too long ago.
    fn kept(&self) -> Vec<Backlog> {
        let last = self.last();
        let kept = (last.as_ref()).filter(|(read, _)| self.since(*read) <= KEPT);
        kept.map(|(_, backlogs)| backlogs.clone())
            .unwrap_or_default()
    }

    fn since(&self, then: Duration) -> Duration {
        self.time.steady().saturating_sub(then)
    }

    /// Wait until somebody asks, [`LIMIT`] after `begun` or later: that is still to be
    /// answered, by the next read.
    async fn overdue(&self, begun: Duration) {
        std::future::poll_fn(|cx| {
            self.reader.register(cx.waker());
            let asked = self.asked.load(Ordering::Acquire);
            match asked && self.since(begun) >= LIMIT {
                true => std::task::Poll::Ready(()),
                false => std::task::Poll::Pending,
            }
        })
        .await;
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
        let last = self.kept();
        self.asked.store(true, Ordering::Release);
        self.reader.wake();
        let now = self.time.now();
        // Never below nothing: a clock is set, and another computer's may be ahead.
        let age = |since: Option<Timestamp>| {
            let age = since.and_then(|since| Duration::try_from(now.duration_since(since)).ok());
            age.unwrap_or_default()
        };
        // What a broker brought is in no store: only who has it knows of it.
        let on_hold = |handler: &str| self.holds.get(handler)?.upgrade()?.oldest();
        let oldest = |one: &Backlog| one.oldest.into_iter().chain(on_hold(&one.hearer)).min();
        let wait = |one: Backlog| OutboxWait {
            oldest_age: age(oldest(&one)),
            handler: one.hearer,
            entries: one.entries,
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
    /// The ingesters, and everybody else who hears of events.
    names: (Vec<String>, Vec<String>),
    metrics: Arc<dyn Metrics>,
    end: End,
}

impl<S: Store + Buffer> Reading<S> {
    /// Read each time it is asked for, for ever.
    async fn goes_on(&self) {
        let read = &self.end.read;
        let mut fails = false;
        loop {
            read.asked().await;
            let failed = self.reads().await.err();
            if let Some(failure) = failed.as_ref().filter(|_| !fails) {
                log::measures_unread(self.store.name(), failure);
            }
            fails = failed.is_some();
        }
    }

    /// What the store holds of the handlers: what waits, and whether each is suspended.
    async fn asks(&self) -> Result<(Vec<Backlog>, Vec<(String, bool)>), StoreError> {
        let (ingesters, handlers) = &self.names;
        let mut backlogs = Vec::new();
        if !handlers.is_empty() {
            let handlers: Vec<&str> = handlers.iter().map(String::as_str).collect();
            backlogs = self.store.backlog(&handlers).await?;
        }
        if !ingesters.is_empty() {
            let ingesters: Vec<&str> = ingesters.iter().map(String::as_str).collect();
            backlogs.extend(self.store.buffer_backlog(&ingesters).await?);
        }
        let names = handlers.iter().chain(ingesters);
        let mut held = Vec::new();
        // What sends to a broker is no handler, and nobody suspends it.
        for name in names.filter(|name| *name != PUBLISHER) {
            let suspensions = self.store.runtime_store().suspensions(name).await?;
            held.push((name.to_string(), !suspensions.is_empty()));
        }
        Ok((backlogs, held))
    }

    /// The numbers read once. Who asks meanwhile asks for the next.
    // @spec MANAGE-MEASURE-001
    async fn reads(&self) -> Result<(), StoreError> {
        let read = &self.end.read;
        let begun = read.time.steady();
        let answer = pin!(self.asks());
        match select(answer, pin!(read.overdue(begun))).await {
            Either::Left((answer, _)) => {
                let (backlogs, held) = answer?;
                *read.last() = Some((read.time.steady(), backlogs));
                for (name, held) in held {
                    self.metrics.suspended(&name, held);
                }
                Ok(())
            }
            Either::Right(_) => {
                let cause = Cause::new(MeasuresOverdue.code(), []);
                Err(StoreError::transient(cause))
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
        *self.read.last() = None;
        self.ended.fire();
    }
}

impl Measured {
    /// What `store` holds for `ingesters`, in its buffer, and for `handlers`, and what each
    /// of those has that a broker brought (`holds`), for `metrics` to ask, read on `spawn`;
    /// none of nobody.
    pub(crate) fn start<S: Store + Buffer + 'static>(
        store: Arc<S>,
        (ingesters, handlers): (Vec<String>, Vec<String>),
        ((metrics, time), holds): (Measures, Holds),
        spawn: &dyn Spawn,
    ) -> Option<Measured> {
        if handlers.is_empty() && ingesters.is_empty() {
            return None;
        }
        let read = Arc::new(Read {
            last: Mutex::default(),
            asked: AtomicBool::new(false),
            reader: AtomicWaker::new(),
            time,
            holds,
        });
        let (ending, stop) = angzarr_bus::stop();
        let (last, ended) = angzarr_bus::stop();
        let end = End {
            read: Arc::clone(&read),
            ended: last,
        };
        let reading = Reading {
            store,
            names: (ingesters, handlers),
            metrics: Arc::clone(&metrics),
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
