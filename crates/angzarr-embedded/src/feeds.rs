//! What brings a store's event handlers events from outside the process
//! ([`Settings::fed_by`](crate::Settings::fed_by)): for each handler one connection to
//! each place that carries its sources, kept up for as long as the handler runs.
//!
//! A connection that fails, or cannot be made, is made again after a delay, whatever
//! the cause, and the host is told each time
//! ([`Report::Disconnected`](angzarr_bus::Report::Disconnected)). While it is down
//! the handler goes on with what it has. Nothing is caught up when it is back: what
//! was missed is read once its stream has another event, or an operator asks.

use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::{Arc, Weak};
use std::task::Poll;
use std::time::Duration;

use angzarr_bus::event_hub::{AnyFeed, Feeds};
use angzarr_bus::{Report, Scope, Stop};
use angzarr_ports::{Backoff, BoxFuture, Time, TimeLimit};
use coded_diagnostic::Report as Cause;

use super::event_handler::Telling;
use super::event_handlers::Runs;
use super::handle::Kernel;

/// Aggregates, and what brings their events.
pub(crate) struct FedBy {
    aggregates: Vec<String>,
    feeds: Arc<dyn Feeds>,
}

impl FedBy {
    pub(crate) fn new(aggregates: &[&str], feeds: Arc<dyn Feeds>) -> FedBy {
        let aggregates = aggregates.iter().map(|one| one.to_string()).collect();
        FedBy { aggregates, feeds }
    }

    pub(crate) fn brings(&self, aggregate: &str) -> bool {
        self.aggregates.iter().any(|one| one == aggregate)
    }

    /// Whether it is a broker that brings one of `sources`.
    pub(crate) fn shares(&self, sources: &[String]) -> bool {
        self.feeds.is_a_broker() && sources.iter().any(|source| self.brings(source))
    }

    /// Those of `sources` that it brings; none, where it brings none of them.
    fn scope(&self, sources: &[String]) -> Option<Scope> {
        let brought = sources.iter().filter(|source| self.brings(source));
        let brought: Vec<&str> = brought.map(String::as_str).collect();
        let (first, rest) = brought.split_first()?;
        Some(Scope::of(first, rest))
    }
}

/// What every connection of a store's handlers is kept up with.
pub(crate) struct Keeping<'a> {
    pub(crate) kernel: &'a Kernel,
    pub(crate) retry: Backoff,
    pub(crate) time: &'a Arc<dyn Time>,
    pub(crate) told: &'a Telling,
    pub(crate) stop: &'a Stop,
}

impl Keeping<'_> {
    /// The connections of the handler `name`, run as `runs`: what each does until the
    /// handler is stopped, for the host's executor.
    pub(crate) fn of(&self, name: &str, runs: &Arc<dyn Runs>) -> Vec<BoxFuture<'static, ()>> {
        let sources = self.kernel.registry().sources_of(name);
        let entries = self.kernel.settings().fed().iter().enumerate();
        let connections = entries.filter_map(|(nth, fed)| {
            let connection = Connection {
                kernel: self.kernel.clone(),
                name: name.to_string(),
                nth,
                scope: fed.scope(&sources)?,
                feeds: Arc::clone(&fed.feeds),
                runs: Arc::downgrade(runs),
                retry: self.retry,
                time: Arc::clone(self.time),
                told: Arc::clone(self.told),
                stop: self.stop.clone(),
            };
            connection.is_up(false);
            Some(Box::pin(connection.kept()) as BoxFuture<'static, ()>)
        });
        connections.collect()
    }
}

/// One handler's connection to one place.
struct Connection {
    kernel: Kernel,
    name: String,
    /// Which of the settings' places it is to.
    nth: usize,
    scope: Scope,
    feeds: Arc<dyn Feeds>,
    /// Weak: it ends with the handler, stopped or dropped.
    runs: Weak<dyn Runs>,
    retry: Backoff,
    time: Arc<dyn Time>,
    told: Telling,
    stop: Stop,
}

impl Connection {
    /// Made, and made again, until the handler is stopped.
    async fn kept(self) {
        let mut failures = 0;
        while let Some((cause, lasted)) = self.until_it_fails().await {
            // One that stood has nothing to do with the failures before it.
            if lasted > TimeLimit::from(self.retry.max).into() {
                failures = 0;
            }
            failures += 1;
            (self.told)(&Report::Disconnected {
                subscription: &self.name,
                cause: &cause,
                alert: failures > self.kernel.retryable().max_retries,
            });
            let waited = self.time.backoff(&self.retry, failures - 1);
            if self.unless_stopped(waited).await.is_none() {
                return;
            }
        }
    }

    /// One connection made, and its events handed on until it fails: why, and how
    /// long it stood. None, once the handler is stopped.
    async fn until_it_fails(&self) -> Option<(Cause, Duration)> {
        let opened = (self.feeds).open(&self.name, &self.scope, Arc::clone(&self.time));
        let feed: AnyFeed = match self.unless_stopped(opened).await? {
            Ok(feed) => feed,
            Err(cause) => return Some((cause, Duration::ZERO)),
        };
        let attached = self.runs.upgrade()?.attach(feed);
        let since = self.time.steady();
        self.is_up(true);
        // It ends by itself with the handler, once the last events are answered.
        let ended = attached.await;
        self.is_up(false);
        Some((ended.err()?, self.time.steady().saturating_sub(since)))
    }

    /// What `waited` came to; none, once the handler is stopped.
    async fn unless_stopped<T>(&self, mut waited: BoxFuture<'_, T>) -> Option<T> {
        let mut stopped = pin!(self.stop.fired());
        poll_fn(|cx| match stopped.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(None),
            Poll::Pending => waited.as_mut().poll(cx).map(Some),
        })
        .await
    }

    fn is_up(&self, up: bool) {
        self.kernel.memory().connected((&self.name, self.nth), up);
    }
}
