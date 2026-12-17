//! A drain to the heads, for tests: a stop fired once each subscription
//! has handled up to the stream heads read at the start, and the report
//! callback that watches for it. Serve with both, and the serve ends
//! having served what was there at the start (and anything the handlers'
//! own work added in the meantime, which is not waited for).
//!
//! A broker cannot say a consumer is caught up, but the event store can
//! say where each stream ends, and the bus reports each event it settles
//! ([`Report`]). [`drain_to_heads`] reads the stream heads once, at the
//! start, and asks the serve to catch each stream a subscription is behind
//! on up to its head ([`Standing::ask`]: a serve's start catches up only
//! what changed since its restart cursor, decision 14.166 as amended).
//! Where a subscription is is read from the store's positions
//! ([`Processed`]): a subscription on a tracker of its own (a projector
//! keeping its own position, decision 14.172) is taken to be at 0. A test
//! kit, not a runtime's: a runtime never reads where a projector is from
//! a store that does not keep it.

use std::collections::BTreeMap;

use angzarr_ports::{EventRead, MaybeSend, Processed, StoreError, StreamRef};
use angzarr_proto::v1::Cover;

use crate::{stop, OrderingKey, Outcome, Report, Scope, Standing, Stop, StopHandle};

/// What a drain still waits for: per (subscription, stream), the sequence
/// that must be reached (its head when the drain began).
struct Owed {
    heads: BTreeMap<(String, OrderingKey), u64>,
    stop: StopHandle,
}

impl Owed {
    /// Subscription `name` has moved its position on `stream` to `mark`.
    fn reached(&mut self, name: &str, stream: &Cover, mark: u64) {
        let at = (name.to_string(), OrderingKey::of(stream));
        if self.heads.get(&at).is_some_and(|head| mark >= *head) {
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
            Report::Failed(_) | Report::Unstarted(_) | Report::Anomaly(_) => {}
        }
    }
}

/// A stop, fired once each of `subscriptions` (its name, its scope) has
/// handled every event its scope's streams held when this was called, from
/// the position stored under its name (0 for a subscription that stored
/// none: an ephemeral one); and the report callback to serve with, which
/// does the watching. Compose another callback with it by calling both.
/// Each stream owed is asked of `standing` (the served bus's) to catch up
/// to its head ([`Standing::ask`]), taken by the serve once the
/// subscription is attached, and filled again by the serve each time it is
/// held (a retryable failure, a store the hub could not read), after the
/// hold's delay: the drain depends on no report of a hold, for a fill held
/// past the transport's ack wait is answered with none.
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
                    owed.heads
                        .insert((name.to_string(), key), head.next_sequence);
                }
            }
        }
    }
    owed.fire_if_done();
    Ok((stop, move |report: &Report<'_>| owed.report(report)))
}

#[cfg(test)]
#[path = "drain_contract.test.rs"]
mod tests;
