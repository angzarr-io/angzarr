//! Dead letters put back by their age
//! ([`AppBuilder::put_back_after`](crate::AppBuilder::put_back_after);
//! BUS-STUCK-005): beside each open store, one task on the host's spawner that
//! sleeps on the host's time until the oldest failure that can pass is as old as
//! the host said, and puts that dead letter back as an operator does, but for
//! what the log says of it ([`Kernel::put_back_by_age`]). One after the other: what came due together after a long
//! outage is not handed out at once. What waits behind a dead letter in its stream
//! follows by itself, and the next dead letter does not wait for it.
//!
//! - **It looks only when there is something to find.** As the store opens it reads
//!   which dead letter is the first ([`DeadLetterStore::next_passing`]), and again
//!   once that one is due or a handler failed ([`News`]). Every dead letter waits as
//!   long as every other, so one kept meanwhile is never due before the one
//!   it sleeps for. With none kept it waits for news alone.
//!   News is this process's: one that another process on the same store kept is that
//!   process's to put back, and is found here as the store opens, or with the next
//!   look.
//! - **A failure starts the age again**, for a dead letter's age is that of its
//!   latest failure. One whose failure is permanent now is not found any more.
//! - **What could not be put back is passed over**, so that it holds nothing up and
//!   is not tried without end: its handler is suspended, or something is away. The
//!   task begins with it again once it has nothing else to do, at the earliest after
//!   the age, or the longest pause of the backoff where something was away; and when a
//!   handler is resumed. It begins sooner where it finds one stamped ahead of the
//!   clock (below) while another waits for its age: then as soon as that other is due.
//! - **The clock may be set**, back or forward, and a dead letter is stamped with what
//!   it read. One stamped later than it reads now failed before it was set back, and
//!   has its turn at the next look, before any that waits for its age: else it would
//!   wait until the clock is there again. So a clock set back delays none by more
//!   than one age, and may have one put back early, as one set forward may. What the
//!   task counts itself, it counts on [`Time::steady`].
//! - **While the store cannot be read** it asks again after each pause of the
//!   backoff.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{self, Report, Stop};
use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::{
    Backoff, DeadLetterStore, Delete, Kernel, LetterId, Observed, Store, StoreError, Telling, Time,
    TimeLimit, Timestamp,
};
use angzarr_proto::v1::AngzarrReason;
use angzarr_proto_transport_distributed::v1::replayed_dead_letter::Outcome;
use tokio::sync::Notify;

/// The age that the host set, and what looks after a store of its that keeps dead
/// letters.
pub(crate) struct PutBackAfter<S> {
    age: Duration,
    looks_after: fn(ByAge<S>, Stop) -> BoxFuture<'static, ()>,
}

impl<S> PutBackAfter<S>
where
    S: Store + Delete + DeadLetterStore + Send + Sync + 'static,
{
    pub(crate) fn new(age: Duration) -> PutBackAfter<S> {
        PutBackAfter {
            age,
            looks_after: |by_age, stopped| Box::pin(by_age.until(stopped)),
        }
    }
}

impl<S> PutBackAfter<S> {
    /// # Errors
    ///
    /// An age of zero.
    pub(crate) fn admitted(&self) -> Result<(), PutBackAfterZero> {
        match self.age.is_zero() {
            true => Err(PutBackAfterZero),
            false => Ok(()),
        }
    }

    /// `kernel`'s dead letters in `store` put back by their age, until `stopped`.
    pub(crate) fn looks_after(
        &self,
        (kernel, store): (Kernel, Arc<Observed<S>>),
        (time, backoff): (Arc<dyn Time>, Backoff),
        news: Arc<News>,
        stopped: Stop,
    ) -> BoxFuture<'static, ()> {
        let by_age = ByAge {
            kernel,
            store,
            age: self.age,
            time,
            backoff,
            news,
        };
        (self.looks_after)(by_age, stopped)
    }
}

/// An age of zero would put a dead letter back at once, for as long as its event
/// fails.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PutBackAfterZero;

impl fmt::Display for PutBackAfterZero {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for PutBackAfterZero {}

impl coded_diagnostic::Diagnostic for PutBackAfterZero {
    fn code(&self) -> &str {
        coded_diagnostic::code!("put-back-after-zero")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        Vec::new()
    }
}

/// What happened in an open store that the task beside it is to know of.
#[derive(Default)]
pub(crate) struct News {
    kept: Notify,
    resumed: Notify,
}

impl News {
    /// `told`, heard here first: a dead letter was kept.
    pub(crate) fn hearing(self: &Arc<Self>, told: Telling) -> Telling {
        let news = Arc::clone(self);
        Arc::new(move |report: &Report<'_>| {
            let held = angzarr_bus::Outcome::DeadLettered { behind: false };
            if matches!(report, Report::Failed(failed) if failed.outcome == held) {
                news.kept.notify_one();
            }
            told(report);
        })
    }

    /// A handler of the store was resumed.
    pub(crate) fn resumed(&self) {
        self.resumed.notify_one();
    }
}

/// When a dead letter failed the latest, and its id: its place in the order that
/// they are put back in.
type Place = (Timestamp, LetterId);

/// The dead letters of one open store.
pub(crate) struct ByAge<S> {
    kernel: Kernel,
    store: Arc<Observed<S>>,
    age: Duration,
    time: Arc<dyn Time>,
    backoff: Backoff,
    news: Arc<News>,
}

/// How far the task has come.
#[derive(Default)]
struct Round {
    /// Every dead letter to here had its turn.
    past: Option<Place>,
    /// When all begins anew, on [`Time::steady`]: those of them that are there still
    /// have another.
    again: Option<Duration>,
    /// How often in a row something was away.
    away: u32,
}

/// What the kernel answers of a dead letter that is there no more.
const GONE: AngzarrReason = AngzarrReason::DeadLetterNotFound;

/// How a dead letter's turn ended.
enum Turn {
    /// It is there no more.
    Over,
    /// It is there still: its event failed again, or its handler is suspended.
    Left,
    /// The store, or what the handler needs, was away.
    Away,
}

impl<S> ByAge<S>
where
    S: Store + Delete + DeadLetterStore + Send + Sync + 'static,
{
    async fn until(self, stopped: Stop) {
        tokio::select! {
            biased;
            () = stopped.fired() => {}
            () = self.puts_back() => {}
        }
    }

    async fn puts_back(&self) {
        let mut round = Round::default();
        loop {
            match self.next(&mut round).await {
                Err(_) => self.pauses(&mut round).await,
                Ok(Some(next)) if self.is_due(next) => {
                    self.has_its_turn(next, &mut round).await;
                }
                Ok(next) => self.waits(next, &mut round).await,
            }
        }
    }

    /// The next dead letter that is due, or else the one to wait for.
    async fn next(&self, round: &mut Round) -> Result<Option<Place>, StoreError> {
        let first = self.store.next_passing(round.past).await?;
        let Some(waiting) = first.filter(|first| !self.is_due(*first)) else {
            return Ok(first);
        };
        // One stamped later than the clock reads is due, and comes after it.
        let now = (self.time.now(), LetterId(u64::MAX));
        let ahead = self.store.next_passing(Some(now)).await?;
        if ahead.is_some() {
            // Its turn passes `waiting` too.
            self.again(round, self.left(waiting));
        }
        Ok(ahead.or(first))
    }

    /// Whether the dead letter at `place` is as old as the host said, or stamped
    /// later than the clock reads.
    fn is_due(&self, place: Place) -> bool {
        place.0 > self.time.now() || self.left(place).is_zero()
    }

    /// The time until the dead letter at `place` is as old as the host said.
    fn left(&self, (failed, _): Place) -> Duration {
        let since = self.time.now().duration_since(failed);
        (self.age).saturating_sub(TimeLimit::from(since).into())
    }

    /// The dead letter at `place` put back, and passed.
    async fn has_its_turn(&self, place: Place, round: &mut Round) {
        round.past = Some(place);
        match self.put_back(place.1).await {
            Turn::Over => round.away = 0,
            Turn::Left => {
                round.away = 0;
                self.again(round, self.age);
            }
            Turn::Away => {
                self.again(
                    round,
                    self.age.min(TimeLimit::from(self.backoff.max).into()),
                );
                self.pauses(round).await;
            }
        }
    }

    /// What was passed has another turn after `span`, if not sooner.
    fn again(&self, round: &mut Round, span: Duration) {
        let then = self.time.steady().saturating_add(span);
        round.again = Some(round.again.map_or(then, |sooner| sooner.min(then)));
    }

    /// The dead letter `id`, put back.
    async fn put_back(&self, id: LetterId) -> Turn {
        match self.kernel.put_back_by_age(&*self.store, id).await {
            Ok(Outcome::Handled(_)) => Turn::Over,
            Ok(_) => Turn::Left,
            Err(refused) if refused.key == GONE.as_str_name() => Turn::Over,
            Err(_) => Turn::Away,
        }
    }

    /// One pause of the backoff.
    async fn pauses(&self, round: &mut Round) {
        self.time.backoff(&self.backoff, round.away).await;
        round.away = round.away.saturating_add(1);
    }

    /// Nothing is due: until `next` is, or those passed over are, or there is
    /// news.
    async fn waits(&self, next: Option<Place>, round: &mut Round) {
        round.away = 0;
        let until_again = |again: Duration| again.saturating_sub(self.time.steady());
        let due = next.map(|next| self.left(next));
        let left = due.into_iter().chain(round.again.map(until_again)).min();
        let elapsed = async {
            match left {
                Some(left) => self.time.sleep(left).await,
                None => std::future::pending().await,
            }
        };
        let from_the_start = tokio::select! {
            biased;
            () = self.news.resumed.notified() => true,
            () = self.news.kept.notified() => false,
            () = elapsed => round.again.is_some_and(|again| until_again(again).is_zero()),
        };
        if from_the_start || round.again.is_none() {
            *round = Round::default();
        }
    }
}

#[cfg(test)]
#[path = "by_age.test.rs"]
mod tests;
