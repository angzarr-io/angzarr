//! A drain to the heads: for tests and tools that serve "what is there now"
//! and stop, the one use idle was put to.
//!
//! A broker cannot say a consumer is caught up, but the event store can
//! say where each stream ends, and the bus reports each event it settles
//! ([`Report`]). [`drain_to_heads`] reads the stream heads once, at the
//! start, asks the serve to catch each stream a subscription is behind on
//! up to its head ([`Standing::ask`]: a serve's start catches nothing up,
//! decision 14.166), and returns a [`Stop`] that fires when every
//! subscription has handled up to them, with the report callback that
//! watches for it: serve with both, and the serve ends having served what
//! was there at the start (and anything the handlers' own work added in
//! the meantime, which is not waited for). It is the store's positions the
//! wait is against, never the broker's: how event-sourcing systems wait
//! for a projection to catch up.

use std::collections::BTreeMap;

use angzarr_ports::{EventRead, MaybeSend, Processed, StoreError, StreamRef};
use angzarr_proto::v1::Cover;

use super::standing::Standing;
use super::stop::{stop, Stop, StopHandle};
use super::transport::OrderingKey;
use super::{Outcome, Report, Scope};

/// What a drain still waits for: per (subscription, stream), the stream
/// and the sequence that must be reached (its head when the drain began);
/// and the served bus's standing, asked again of a stream whose catch-up
/// was held.
struct Owed {
    heads: BTreeMap<(String, OrderingKey), (Cover, u64)>,
    standing: Standing,
    stop: StopHandle,
}

impl Owed {
    /// Subscription `name` has moved its position on `stream` to `mark`.
    fn reached(&mut self, name: &str, stream: &Cover, mark: u64) {
        let at = (name.to_string(), OrderingKey::of(stream));
        if self.heads.get(&at).is_some_and(|(_, head)| mark >= *head) {
            self.heads.remove(&at);
        }
        self.fire_if_done();
    }

    fn fire_if_done(&self) {
        if self.heads.is_empty() {
            self.stop.fire();
        }
    }

    fn report(&mut self, report: &Report<'_>) {
        match report {
            Report::Handled {
                subscription,
                stream,
                sequence,
            } => self.reached(subscription, stream, sequence + 1),
            Report::Failed(failed) if failed.outcome == Outcome::Passed => {
                if let Some(sequence) = failed.sequence {
                    self.reached(&failed.subscription, &failed.stream, sequence + 1);
                }
            }
            Report::Failed(failed) => self.held(&failed.subscription, &failed.stream),
            Report::Unstarted(_) => {}
        }
    }

    /// Subscription `name`'s catch-up of `stream` was held: asked again,
    /// if the drain still waits on it. The lane keeps the hold's retry
    /// delay, so the ask is handed no earlier than it.
    fn held(&self, name: &str, stream: &Cover) {
        let at = (name.to_string(), OrderingKey::of(stream));
        if let Some((cover, head)) = self.heads.get(&at) {
            self.standing.ask(name, cover.clone(), *head);
        }
    }
}

/// A stop, fired once each of `subscriptions` (its name, its scope) has
/// handled every event its scope's streams held when this was called, from
/// the position stored under its name (0 for a subscription that stored
/// none: an ephemeral one); and the report callback to serve with, which
/// does the watching. Compose another callback with it by calling both.
/// Each stream owed is asked of `standing` (the served bus's) to catch up
/// to its head, taken by the serve once the subscription is attached, and
/// asked again each time its catch-up is held (a retryable failure, after
/// its retry delay; a store the hub could not read).
///
/// A stop is fired at once if nothing is owed.
///
/// # Errors
///
/// A store that cannot be read.
pub async fn drain_to_heads<S>(
    store: &S,
    standing: &Standing,
    subscriptions: &[(&str, &Scope)],
) -> Result<(Stop, impl FnMut(&Report<'_>) + MaybeSend), StoreError>
where
    S: EventRead + Processed,
{
    let (handle, stop) = stop();
    let mut owed = Owed {
        heads: BTreeMap::new(),
        standing: standing.clone(),
        stop: handle,
    };
    for (name, scope) in subscriptions {
        let marks = store.processed(name).await?;
        for aggregate in scope.aggregates() {
            for cover in store.covers(aggregate).await? {
                let head = store.head(StreamRef::try_from(&cover)?).await?;
                let key = OrderingKey::of(&cover);
                let mark = marks
                    .iter()
                    .find(|(held, _)| OrderingKey::of(held) == key)
                    .map_or(0, |(_, mark)| *mark);
                if mark < head.next_sequence {
                    standing.ask(name, cover.clone(), head.next_sequence);
                    let owes = (cover.clone(), head.next_sequence);
                    owed.heads.insert((name.to_string(), key), owes);
                }
            }
        }
    }
    owed.fire_if_done();
    Ok((stop, move |report: &Report<'_>| owed.report(report)))
}

#[cfg(test)]
#[path = "drain.test.rs"]
mod tests;
