//! [`Sweeper`]: a turn of one stream, from what waits there to the entries that go.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::poll_fn;
use std::ops::Range;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Poll, Waker};

use angzarr_ports::outbox::ended;
use angzarr_ports::trace::{brought, TraceContext};
use angzarr_ports::{
    BoxFuture, EventStore, StoreError, StreamRef, Time, Touched, Write, WAITING_PAGE,
};
use angzarr_proto::payload;
use angzarr_proto::time::TimeLimit;
use angzarr_proto::v1::{Cover, EventPage};
use angzarr_proto::CodedError;

use super::mail::{Failing, Left, Mail, Page, Sent};
use super::Publishing;
use crate::component::{Answered, Asked, Behind, Outcome, Step};
use crate::event_hub::events::lost;
use crate::event_hub::opening::Waits;
use crate::event_hub::second_look::Looked;
use crate::event_hub::StreamKey;
use crate::{Publish, PublishFailure, RetryPolicy};

/// The publisher as a component's step. See the module.
pub(super) struct Sweeper<B, S> {
    name: String,
    publishing: Publishing<B, S>,
    time: Arc<dyn Time>,
    mail: Mutex<Mail>,
    /// The start, while it waits for the broker to be back, or to have room.
    starting: Mutex<Option<Waker>>,
}

/// The events that a turn had to read.
#[derive(Default)]
struct Read {
    pages: BTreeMap<u64, Arc<EventPage>>,
    /// Those that have an entry, and are not in the store.
    lost: Vec<u64>,
}

/// `events`, in order, as runs of what follows on each other.
fn runs(events: &[u64]) -> Vec<Range<u64>> {
    let mut runs: Vec<Range<u64>> = Vec::new();
    for event in events {
        match runs.last_mut() {
            Some(run) if run.end == *event => run.end = event + 1,
            _ => runs.push(*event..event + 1),
        }
    }
    runs
}

impl<B, S> Sweeper<B, S> {
    pub(super) fn new(name: &str, publishing: Publishing<B, S>, time: Arc<dyn Time>) -> Self {
        Sweeper {
            name: name.to_string(),
            publishing,
            time,
            mail: Mutex::default(),
            starting: Mutex::default(),
        }
    }

    /// The start waits for the broker to be back.
    fn starting(&self) -> MutexGuard<'_, Option<Waker>> {
        self.starting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What it knows. Nothing panics under the lock with it half-changed.
    fn mail(&self) -> MutexGuard<'_, Mail> {
        self.mail.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `stream` has something left, `at` the first of it, for `error`: it is swept again
    /// after a pause.
    fn held(&self, stream: &StreamKey, (at, error): (Option<u64>, CodedError)) -> Outcome {
        let retry = RetryPolicy {
            backoff: self.publishing.retry,
        };
        let (now, draw) = (self.time.steady(), self.time.draw());
        let pause = |before| TimeLimit::from(retry.after(before, draw)).into();
        let Failing { failures, left } = self.mail().failed(stream, now, pause);
        (self.publishing.held)(stream, at, &error, failures);
        let after = TimeLimit::from(left).into();
        Outcome::Held { after, error }
    }
}

impl<B, S> Sweeper<B, S>
where
    B: Publish,
    S: EventStore,
{
    /// Which events wait, the next page of them.
    async fn page(&self, stream: &StreamKey) -> Result<Page, StoreError> {
        let ask = match self.mail().page(stream) {
            Ok(page) => return Ok(page),
            Err(ask) => ask,
        };
        if ask.unsure.is_some() {
            ended(&*self.publishing.store, &self.name, stream.at()).await?;
            self.mail().ended(stream, &ask);
        }
        let events = self.waiting(stream, ask.from, WAITING_PAGE).await?;
        Ok(self.mail().answered(stream, ask, events))
    }

    /// As of [`EventStore::waiting`], for the broker.
    async fn waiting(
        &self,
        stream: &StreamKey,
        from: u64,
        limit: usize,
    ) -> Result<Vec<u64>, StoreError> {
        let store = &self.publishing.store;
        store.waiting(stream.at(), &self.name, from, limit).await
    }

    /// Those of `events` that did not come with their saves.
    async fn read(&self, stream: &StreamKey, events: &[u64]) -> Result<Read, StoreError> {
        let missing = self.mail().missing(stream, events);
        let mut read = Read::default();
        for run in runs(&missing) {
            let store = &self.publishing.store;
            let slice = store.read(stream.at(), run.start, Some(run.end)).await?;
            let pages = slice.pages.into_iter();
            let pages = pages.map(|page| (page.plain_sequence(), Arc::new(payload::shared(page))));
            read.pages.extend(pages);
        }
        for event in missing {
            // One that a delete took meanwhile has no entry either.
            let absent = !read.pages.contains_key(&event);
            if absent && self.waiting(stream, event, 1).await? == [event] {
                read.lost.push(event);
            }
        }
        Ok(read)
    }

    /// Why the broker did not take `page`, sent in `trace`; none, it has it.
    async fn refusal(
        &self,
        stream: &StreamKey,
        page: &EventPage,
        trace: Option<Arc<TraceContext>>,
    ) -> Option<CodedError> {
        let pages = std::slice::from_ref(page);
        let published = pin!(self.publishing.to.publish(stream.cover(), pages));
        let refused = brought(trace, published).await.err();
        let fault = refused.as_ref().map(PublishFailure::fault);
        self.mail().found(stream, fault);
        refused.map(|refused| (self.publishing.coded)(&refused))
    }

    /// `events` sent, one after another, whatever becomes of the one before, up to one that the
    /// broker has no room for.
    async fn sent(&self, stream: &StreamKey, events: &[u64], read: &Read) -> Sent {
        let mut sent = Sent::default();
        for event in events {
            let due = self.mail().due(stream, *event, read.pages.get(event));
            let (page, refused) = match due {
                Some((page, trace)) => {
                    sent.tried = true;
                    let refused = self.refusal(stream, &page, trace).await;
                    (Some(page), refused)
                }
                None if read.lost.contains(event) => {
                    let lost = (self.publishing.coded)(&lost(stream, *event));
                    (None, Some(lost))
                }
                // Deleted.
                None => continue,
            };
            match refused {
                None => sent.taken.push(*event),
                Some(error) => {
                    self.mail().refused(stream, page.as_ref());
                    sent.refused.get_or_insert((*event, error));
                    if self.mail().is_full(stream) {
                        break;
                    }
                }
            }
        }
        sent
    }

    /// The entries of `taken` go, and no other.
    async fn settled(&self, stream: &StreamKey, taken: &[u64]) -> Result<(), StoreError> {
        if taken.is_empty() {
            return Ok(());
        }
        let runs = runs(taken).into_iter().map(|run| (stream.at(), run));
        let runs: Vec<(StreamRef<'_>, Range<u64>)> = runs.collect();
        let write = Write {
            taken: &runs,
            ..Write::by(&self.name)
        };
        self.publishing.store.write(write).await?;
        self.mail().gone(stream, taken);
        Ok(())
    }

    /// One turn of `stream`, which was told of up to `head`.
    async fn turn(&self, stream: &StreamKey, head: u64) -> Outcome {
        let away = |error: StoreError| (None, (self.publishing.coded)(&error));
        let page = match self.page(stream).await {
            Ok(page) => page,
            Err(error) => return self.held(stream, away(error)),
        };
        let read = match self.read(stream, &page.events).await {
            Ok(read) => read,
            Err(error) => return self.held(stream, away(error)),
        };
        let sent = self.sent(stream, &page.events, &read).await;
        if let Err(error) = self.settled(stream, &sent.taken).await {
            return self.held(stream, away(error));
        }
        let was_held = self.mail().is_held(stream);
        let left = self.mail().end(stream, &page, sent);
        match left {
            Left::More => Outcome::At { next: 0, end: 1 },
            Left::Nothing => {
                if was_held {
                    let next = page.events.last().map_or(head, |last| last + 1);
                    (self.publishing.over)(stream, next);
                }
                Outcome::At { next: 0, end: 0 }
            }
            Left::Refused((at, error)) => self.held(stream, (Some(at), error)),
        }
    }
}

impl<B, S> Step for Sweeper<B, S>
where
    B: Publish + 'static,
    S: EventStore + 'static,
{
    type Request = Infallible;
    type Response = Infallible;

    fn wants(&self, stream: &Cover) -> bool {
        StreamKey::try_from(stream).is_ok()
    }

    fn told(&self, touched: &Touched) {
        if let Ok(stream) = StreamKey::try_from(&touched.stream) {
            self.mail().told(&stream, touched);
        }
    }

    /// A new event goes out though one before it was refused. Behind a full page of those that
    /// wait it does not come along with its save, which then tells of more than that page.
    fn ends_hold(&self, touched: &Touched) -> bool {
        let all = touched.head.saturating_sub(touched.from);
        !touched.pages.is_empty() || all > WAITING_PAGE as u64
    }

    fn hand(&self, behind: Behind) -> BoxFuture<'_, Outcome> {
        Box::pin(async move {
            let Ok(stream) = StreamKey::try_from(&behind.stream) else {
                return Outcome::Parked;
            };
            let how = self.turn(&stream, behind.head).await;
            if self.mail().has_use_for_more() {
                self.starting().take().into_iter().for_each(Waker::wake);
            }
            how
        })
    }

    fn call(&self, asked: Asked<Infallible>) -> BoxFuture<'_, Answered<Infallible>> {
        match asked.request {}
    }
}

impl<B, S> Waits for Sweeper<B, S>
where
    B: Publish + 'static,
    S: EventStore + 'static,
{
    fn open<'a>(
        &'a self,
        after: Option<&'a StreamKey>,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>> {
        let after = after.map(StreamKey::at);
        let store = &self.publishing.store;
        Box::pin(store.open_streams(&self.name, after, limit))
    }

    /// Once the broker is not away, nor full for as many streams as a start has in hand. Each
    /// stream that found it so has a turn to come, after
    /// its pause, so this ends with the first of them that finds it better, or with the last
    /// that has nothing left. The start has none of them in hand by then.
    fn there(&self) -> BoxFuture<'_, ()> {
        Box::pin(poll_fn(|cx| {
            *self.starting() = Some(cx.waker().clone());
            match self.mail().has_use_for_more() {
                true => Poll::Ready(()),
                false => Poll::Pending,
            }
        }))
    }
}

impl<B, S> Looked for Sweeper<B, S>
where
    B: Publish + 'static,
    S: EventStore + 'static,
{
    fn is_away(&self) -> bool {
        self.mail().is_away()
    }

    fn has(&self, stream: &StreamKey) -> bool {
        self.mail().has(stream)
    }

    fn lowest<'a>(
        &'a self,
        stream: &'a StreamKey,
    ) -> BoxFuture<'a, Result<Option<u64>, StoreError>> {
        Box::pin(async move { Ok(self.waiting(stream, 0, 1).await?.first().copied()) })
    }
}
