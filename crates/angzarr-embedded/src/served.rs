//! A policy's or a reactor's step on one saved event: reacted to, each message
//! it answers sent as a step of its own in its target
//! ([`Run::deliver`]), and its position moved past the event once every
//! message is answered. A handler's hub runs it
//! ([`EventHandler`](crate::EventHandler)).

use angzarr_ports::{tombstone, Message};

use super::*;
use crate::store::Stands;

impl Kernel {
    /// One registered policy (`policy`) on
    /// one event of `source` (`page`, as stored): upcast, reacted to, its
    /// outputs checked and stamped ([`Run::orders`]) and sent
    /// ([`Run::deliver`]); then its position written past the event. A framework
    /// meta-event is never a trigger: its position is written alone. The
    /// step is `sampled` (its host's, [`Sampled::at`]). Failed, the position
    /// is where the failure left it ([`Moves`]), and nothing says that any
    /// message was sent: the event is handed again, the same messages are
    /// sent under the same ids, and a target that has one answers it as it
    /// did. A stop between a target's answer and the position's write comes to
    /// the same. A write another instance covered (it
    /// moved the position past the event: [`StoreError::covers_mark`]) is
    /// the step done.
    pub(crate) async fn react_served<S: Store>(
        &self,
        store: &S,
        policy: &PolicyEntry,
        (source, recorded): (&Cover, impl Into<Stands>),
        (page, typed): (&EventPage, Option<&Message>),
        sampled: Sampled,
    ) -> Result<Recorded, Failure<Infallible>> {
        let letters = CallLetters::new(self.settings.dead_letters(), Some(sampled.now));
        let mut port = self.port(store, &letters);
        port.keep_typed(source, std::slice::from_ref(page), &[typed.cloned()]);
        let mut run = Run::new(self, &sampled, &letters);
        let recorded = recorded.into();
        let position = Advance {
            handler: policy.name(),
            stream: source,
            held: recorded.next,
            next: page.plain_sequence() + 1,
            unfinished: recorded.unfinished,
        };
        let reacted = run.react(&mut port, policy, page, &position).await;
        // What the step raised and did not keep yet (its position held) has
        // no caller left: kept in the store, placed at the trigger. A
        // store failure keeping it is the step's answer over its own
        // failure: a lost letter is never hidden behind the failure it
        // records.
        let kept = port
            .write_letters(Some((source, page.plain_sequence())))
            .await;
        let reacted = match kept {
            Ok(()) => reacted,
            Err(e) => Err(keep_failure(
                reacted.err(),
                Failure::Kernel(KernelError::Store(e)),
            )),
        };
        let handled = reacted.map(|()| Handled::Applied(run.recorded));
        match lettered(handled, letters.take())? {
            Handled::Applied(recorded) => Ok(recorded),
            Handled::Duplicate(..) => unreachable!("a served policy answers what it recorded"),
        }
    }

    /// `page` of `source` as its aggregate's upcaster has it now, as the book
    /// a policy is handed.
    async fn upcast_trigger(
        &self,
        source: &Cover,
        page: &EventPage,
    ) -> Result<EventBook, KernelError> {
        let book = |pages| EventBook {
            cover: Some(source.clone()),
            pages,
            ..EventBook::default()
        };
        (self.registry().catalog())
            .upcast_pages(&source.aggregate, vec![page.clone()])
            .await
            .map(book)
            .map_err(|error| KernelError::Upcast {
                stream: Box::new(source.clone()),
                error,
            })
    }
}

impl Run<'_> {
    /// `policy`'s step on `page`, and `position` moved past it once every
    /// message is answered; failed, it stays, its stream parked when the
    /// failure is its own ([`Moves`]).
    async fn react<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        policy: &PolicyEntry,
        page: &EventPage,
        position: &Advance<'_>,
    ) -> Result<(), Failure<Infallible>> {
        let store_failed = |e| Failure::Kernel(KernelError::Store(e));
        // A stream no mark can name fails the step before it is run.
        position.mark().map_err(store_failed)?;
        if angzarr_router::page_event(page).is_none() || tombstone::is(page) {
            return port.write_mark(position).await.map_err(store_failed);
        }
        let upcast = self.kernel.upcast_trigger(position.stream, page).await;
        let book = upcast.map_err(Failure::Kernel)?;
        let answered = match self.orders(port, policy, &book).await {
            Ok(orders) => self.deliver(port, (policy, &book), orders).await,
            Err((error, moves)) => Err(((Vec::new(), error), moves)),
        };
        let Err(((path, error), moves)) = answered else {
            return port.write_mark(position).await.map_err(store_failed);
        };
        let moved = match moves {
            Moves::Held => Ok(()),
            Moves::Parked => self.held_at_bug(port, position, error.code()).await,
        };
        Err(downstream(match moved {
            Ok(()) => (path, error),
            Err(e) => (path, StepError::Kernel(KernelError::Store(e))),
        }))
    }
}

#[cfg(test)]
#[path = "served.test.rs"]
mod tests;

// What a policy sends, answered within its event's step.
#[cfg(test)]
#[path = "direct.test.rs"]
mod direct_tests;

// A few tries, and then the event is left until its stream is looked at again.
#[cfg(test)]
#[path = "tries.test.rs"]
mod tries_tests;
