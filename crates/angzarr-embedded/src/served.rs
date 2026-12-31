//! A policy's or a reactor's step on one saved event: reacted to, and each
//! message it answers sent as a step of its own in its target
//! ([`Run::deliver`]). A handler's hub runs it
//! ([`EventHandler`](crate::EventHandler)), and saves its position past the
//! event once every message is answered.

use super::*;
use crate::on_heap::on_heap;
use crate::open_calls::Step;
use crate::Timestamp;

impl Kernel {
    /// `policy` on one event of `source` (`page`, as stored): upcast, reacted
    /// to, its outputs checked and stamped ([`Run::orders`]) and sent
    /// ([`Run::deliver`]). The stream's delete and its end are triggers as any
    /// event ([`angzarr_router::page_event`]). The step is at `now`, its calls tried as `tries`
    /// says; `known`, of whether the event was handled before.
    ///
    /// # Errors
    ///
    /// The event is not handled, and nothing says that any message was sent:
    /// it is handed again, the same messages are sent under the same ids, and
    /// a target that has one answers it as it did. A stop between a target's
    /// answer and the position's write comes to the same.
    pub(crate) async fn react_served<S: Store + Delete>(
        &self,
        store: &S,
        policy: &PolicyEntry,
        (source, page): (&Cover, &EventPage),
        (now, tries, known): (Timestamp, &Attempts<'_>, Known),
    ) -> Result<Reacted, Ended> {
        if angzarr_router::page_event(page).is_none() {
            return Ok(Reacted::Sent);
        }
        let mut port = self.port(store);
        let event = tries
            .trying(|| self.upcast_trigger((source, page), tries.step))
            .await?;
        let turn = Turn {
            policy,
            event: &event,
            tries,
            known,
            compensates: false,
        };
        let mut run = Run::new(self, now);
        let calls = self.memory().hearers(policy.name(), source, page);
        run.hearers = Hearers::of(calls, (policy.name(), page.plain_sequence()));
        let due = run.orders(turn).await?;
        let reacted = on_heap(|| run.deliver(&mut port, turn, due)).await?;
        run.tell_untaken(turn);
        Ok(reacted)
    }

    /// `page` of `source` as its aggregate's upcaster has it now, as the book
    /// a policy is handed.
    async fn upcast_trigger(
        &self,
        (source, page): (&Cover, &EventPage),
        step: &Step,
    ) -> Result<EventBook, KernelError> {
        let book = |pages| EventBook {
            cover: Some(source.clone()),
            pages,
        };
        (self.registry().catalog())
            .upcast_event(&source.aggregate, page.clone(), step)
            .await
            .map(book)
            .map_err(|error| KernelError::Upcast {
                stream: Box::new(source.clone()),
                error,
            })
    }
}

#[cfg(test)]
#[path = "served.test.rs"]
mod tests;

// What a policy sends, answered within its event's step.
#[cfg(test)]
#[path = "direct.test.rs"]
mod direct_tests;

// A handler of an aggregate that another process has, or fed by a broker.
#[cfg(test)]
#[path = "feeds.test.rs"]
mod feeds_tests;
// What an event that a broker brings costs where its aggregate is: nothing the first time.
#[cfg(test)]
#[path = "first_time.test.rs"]
mod first_time_tests;
// Two copies at one event, and what no note closes.
#[cfg(test)]
#[path = "first_time_copies.test.rs"]
mod first_time_copies_tests;

#[cfg(test)]
#[path = "refused_copies.test.rs"]
mod refused_copies_tests;

#[cfg(test)]
#[path = "leaving.test.rs"]
mod leaving_tests;
// What a message to a stream that is over leaves.
#[cfg(test)]
#[path = "over.test.rs"]
mod over_tests;

// A delete that a policy sends.
#[cfg(test)]
#[path = "answered_deletes.test.rs"]
mod answered_deletes_tests;

// A few tries, and then the event is left until its stream is looked at again.
#[cfg(test)]
#[path = "tries.test.rs"]
mod tries_tests;

// An event that waited, and waits no more.
#[cfg(test)]
#[path = "released.test.rs"]
mod released_tests;

// What an ingester's program hands in, sent on from the buffer.
#[cfg(test)]
#[path = "ingesters.test.rs"]
mod ingesters_tests;

// The one log line of each command and fact that arrives.
#[cfg(test)]
#[path = "arrivals.test.rs"]
mod arrivals_tests;

// A fact that any aggregate may take.
#[cfg(test)]
#[path = "shared_facts.test.rs"]
mod shared_facts_tests;

// What a caller who waits for a policy or a reactor is told.
#[cfg(test)]
#[path = "waited.test.rs"]
mod waited_tests;

// A command whose refusal was compensated, its event handled again.
#[cfg(test)]
#[path = "compensated.test.rs"]
mod compensated_tests;

// A chain of messages that is longer than the platform allows.
#[cfg(test)]
#[path = "hops.test.rs"]
mod hops_tests;

#[cfg(test)]
#[path = "targets.test.rs"]
mod targets_tests;
