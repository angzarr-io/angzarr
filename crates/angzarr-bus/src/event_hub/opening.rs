//! A start: what the outbox has for a handler is taken up, so that what a crash, a stop
//! or a suspension left reaches it with no further event ([`Opener`]).
//!
//! It has 256 streams in hand at most, however many the store has. Each of them is given a
//! turn, and one that has nothing more to do makes room for the next that the store names
//! ([`Positions::open`]). So a new event, and each before it on its stream, waits behind
//! that many at most, and what is remembered does not grow with what waits. A stream that
//! a commit tells of meanwhile leaves the start: the hub hands on all that waits there, as
//! at any other time ([`Opening::round`]). None of them is looked at here: a turn reads
//! the handler's position and finds what follows it, so one whose events came meanwhile is
//! given none twice.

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

/// How many streams a start has in hand for a handler.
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
        let (mut after, mut in_hand) = (None, Vec::new());
        let mut all_named = false;
        loop {
            let room = STREAMS - in_hand.len();
            if !all_named && room > 0 {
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
            let error = match self.positions.open(after, room).await {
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
