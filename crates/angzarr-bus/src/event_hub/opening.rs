//! A start: what the outbox has for a handler is taken up, so that what a crash, a stop
//! or a suspension left reaches it with no further event ([`Opener`]).
//!
//! The streams are asked for a page at a time ([`Positions::open`]), and the next page
//! once each stream of this one had a turn: a new event waits behind one page at most,
//! however many streams there are, and a stream that has more to do goes behind all the
//! others. None of them is looked at here: a turn reads the handler's position and finds
//! what follows it, so one whose events came meanwhile is given none twice.

use std::collections::VecDeque;
use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use angzarr_ports::trace::Causes;
use angzarr_ports::{MaybeSend, Time, TimeLimit, Touched};
use angzarr_proto::v1::Cover;
use futures_channel::oneshot;

use super::reader::Through;
use super::{Called, Handler, Positions, StreamKey};
use crate::component::Opening;
use crate::{RetryPolicy, Stop};

/// How many of a start's streams a handler is told of at once.
const STREAMS: usize = 256;

/// One handler's start. See the module.
pub(super) struct Opener<H: Handler> {
    pub(super) handler: Arc<H>,
    pub(super) positions: Arc<dyn Positions>,
    pub(super) retry: RetryPolicy,
    pub(super) time: Arc<dyn Time>,
    pub(super) opening: Opening<Through, Called<H::Answer>>,
}

impl<H: Handler> Opener<H> {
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
            {
                let (mut all, mut fired) = (pin!(self.all()), pin!(stop.fired()));
                poll_fn(|cx| match fired.as_mut().poll(cx) {
                    Poll::Ready(()) => Poll::Ready(()),
                    Poll::Pending => all.as_mut().poll(cx).map(|_| ()),
                })
                .await;
            }
            self.opening.end();
            // Refused only when nobody waits for the stop.
            let _ = ends.send(());
        };
        (task, ended)
    }

    /// Each stream until nothing is left of it that was there; none, once the hub stops.
    async fn all(&self) -> Option<()> {
        let (mut after, mut more) = (None, VecDeque::new());
        loop {
            let page = self.page(after.as_ref()).await;
            let is_last = page.len() < STREAMS;
            after = page.last().and_then(|(last, _)| last.try_into().ok());
            more.extend(self.round(page).await?);
            if is_last || after.is_none() {
                break;
            }
        }
        while !more.is_empty() {
            let next: Vec<_> = more.drain(..more.len().min(STREAMS)).collect();
            more.extend(self.round(next).await?);
        }
        Some(())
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

    /// The streams after `after`, asked for until the store answers.
    async fn page(&self, after: Option<&StreamKey>) -> Vec<(Cover, u64)> {
        let mut failures = 0;
        loop {
            let error = match self.positions.open(after, STREAMS).await {
                Ok(page) => return page,
                Err(error) => error,
            };
            self.handler.unlisted(&error, failures);
            let delay = self.retry.after(failures, self.time.draw());
            self.time
                .sleep(Duration::from(TimeLimit::from(delay)))
                .await;
            failures = failures.saturating_add(1);
        }
    }
}
