//! A start: what the outbox has for a hearer, a handler or a publisher, is taken up, so that what a crash, a stop
//! or a suspension left reaches it with no further event ([`Opener`]).
//!
//! It has 256 streams in hand at most, however many the store has. Each of them is given a
//! turn, and one that has nothing more to do makes room for the next that the store names
//! ([`Waits::open`]). So a new event, and each before it on its stream, waits behind
//! that many at most, and what is remembered does not grow with what waits. A stream that
//! a save tells of meanwhile leaves the start: all that waits there is handed on, as
//! at any other time ([`Opening::round`]). None of them is looked at here: a hub's turn reads
//! the handler's position and finds what follows it, so one whose events came meanwhile is
//! given none twice.

use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use angzarr_ports::trace::Causes;
use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync, StoreError, Time, TimeLimit, Touched};
use angzarr_proto::v1::Cover;
use futures_channel::oneshot;

use super::{Handler, Positions, StreamKey};
use crate::component::Opening;
use crate::{RetryPolicy, Stop};

/// How many streams a start has in hand for one hearer.
pub(super) const STREAMS: usize = 256;

/// One for whom events wait in a store.
pub(super) trait Waits: MaybeSend + MaybeSync + 'static {
    /// The streams on which any do, at most `limit`, after `after` in the store's order: each
    /// with how far that goes.
    fn open<'a>(
        &'a self,
        after: Option<&'a StreamKey>,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>>;

    /// Once there is a use in taking up further streams: whoever has them has to have what
    /// each of them needs. The start waits for it only while it has no stream in hand
    /// ([`Opener::takes_more`]), so what ends the wait must be found out by a turn that the
    /// start does not give.
    fn there(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    /// That cannot be read, for `error`, `failures` reads in a row having failed before this
    /// one. It is read again after a delay.
    fn unlisted(&self, error: &StoreError, failures: u32) {
        let _ = (error, failures);
    }
}

/// A handler, and what waits for it.
pub(super) struct OfHandler<H> {
    pub(super) handler: Arc<H>,
    pub(super) positions: Arc<dyn Positions>,
}

impl<H: Handler> Waits for OfHandler<H> {
    fn open<'a>(
        &'a self,
        after: Option<&'a StreamKey>,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>> {
        self.positions.open(after, limit)
    }

    fn unlisted(&self, error: &StoreError, failures: u32) {
        self.handler.unlisted(error, failures);
    }
}

/// `work`, until it ends, or `stop`.
pub(super) async fn until(stop: Stop, work: impl Future) {
    let (mut work, mut fired) = (pin!(work), pin!(stop.fired()));
    poll_fn(|cx| match fired.as_mut().poll(cx) {
        Poll::Ready(()) => Poll::Ready(()),
        Poll::Pending => work.as_mut().poll(cx).map(|_| ()),
    })
    .await;
}

/// One hearer's start. See the module.
pub(super) struct Opener<W, Req, Resp> {
    pub(super) waits: Arc<W>,
    pub(super) retry: RetryPolicy,
    pub(super) time: Arc<dyn Time>,
    pub(super) opening: Opening<Req, Resp>,
}

impl<W, Req, Resp> Opener<W, Req, Resp>
where
    W: Waits,
    Req: MaybeSend + 'static,
    Resp: MaybeSend + 'static,
{
    /// Its task: until everything had its turn, or `stop`. What is given beside it ends
    /// with it, and it has let go of the store by then.
    pub(super) fn run(
        self,
        stop: Stop,
    ) -> (
        impl Future<Output = ()> + MaybeSend + 'static,
        oneshot::Receiver<()>,
    ) {
        let (ends, ended) = oneshot::channel();
        let task = async move {
            until(stop, self.all()).await;
            self.opening.end();
            // Refused only when nobody waits for the stop.
            let _ = ends.send(());
        };
        (task, ended)
    }

    /// Each stream until nothing is left of it that was there; none, once the component
    /// stops.
    async fn all(&self) -> Option<()> {
        let (mut after, mut in_hand) = (None, Vec::new());
        let mut all_named = false;
        loop {
            let room = STREAMS - in_hand.len();
            if !all_named && room > 0 && self.takes_more(in_hand.is_empty()).await {
                let page = self.page(after.as_ref(), room).await;
                after = page.last().and_then(|(last, _)| last.try_into().ok());
                all_named = page.len() < room || after.is_none();
                in_hand.extend(page);
            }
            if in_hand.is_empty() {
                return Some(());
            }
            in_hand = self.round(in_hand).await?;
        }
    }

    /// Whether further streams are taken up now. With `nothing` in hand it waits until they
    /// are. A stream in hand has more to do and no turn but the one that the start gives it,
    /// so it may be the only one that can find out that there is a use again: it has its
    /// round first.
    async fn takes_more(&self, nothing: bool) -> bool {
        let mut there = self.waits.there();
        poll_fn(|cx| match there.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(true),
            Poll::Pending if nothing => Poll::Pending,
            Poll::Pending => Poll::Ready(false),
        })
        .await
    }

    async fn round(&self, streams: Vec<(Cover, u64)>) -> Option<Vec<(Cover, u64)>> {
        let streams = streams.into_iter().map(|(stream, head)| Touched {
            stream,
            from: head.saturating_sub(1),
            head,
            pages: Vec::new(),
            // No trace is saved, and nothing with one had these read.
            causes: Causes::default(),
        });
        self.opening.round(streams.collect()).await
    }

    /// The next `room` streams after `after`, asked for until the store answers.
    async fn page(&self, after: Option<&StreamKey>, room: usize) -> Vec<(Cover, u64)> {
        let mut failures = 0;
        loop {
            let error = match self.waits.open(after, room).await {
                Ok(page) => return page,
                Err(error) => error,
            };
            self.waits.unlisted(&error, failures);
            let delay = self.retry.after(failures, self.time.draw());
            self.time
                .sleep(Duration::from(TimeLimit::from(delay)))
                .await;
            failures = failures.saturating_add(1);
        }
    }
}
