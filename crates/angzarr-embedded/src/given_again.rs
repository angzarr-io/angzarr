//! The events of dead letters that are given again ([`DeadLetterStore::give_again`]): on one
//! task for each store, beside its handlers and ended with them ([`Giving`]).
//!
//! What was given again when the program ended is given once more as it starts. Over a store
//! that other copies use ([`Store::is_shared`]) the task looks every ten seconds of the host's
//! time too, for what a copy that is gone for good left: it takes up what was there at its last
//! look already.
//!
//! One that holds its handler is that stream's next event, and the hub does the rest. One that
//! its handler went on past ([`Letter::behind`](angzarr_ports::Letter::behind)) is in no
//! stream's turn: while what it needs is away, it is asked for again here, after a pause.

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::time::Duration;

use angzarr_bus::event_hub::{Called, StreamKey, Turned};
use angzarr_ports::{Backoff, DeadLetterStore, LetterId, Store, StoreError, Time, Touched};
use futures_channel::{mpsc, oneshot};
use futures_util::future::join;
use futures_util::StreamExt as _;

use super::dead_letters::{every, Kept, Named};
use super::event_handlers::{now, Answering, OnTasks};
use super::handle::Kernel;

/// How often a store that other copies use is looked at.
const EVERY: Duration = Duration::from_secs(10);

/// A dead letter whose event its handler was asked to take again, and the answer to come.
pub(crate) struct GivenAgain {
    pub(crate) letter: Named,
    pub(crate) asked: Answering,
}

/// `asked`, which its handler has been asked now.
pub(crate) async fn begun(mut asked: Answering) -> Answering {
    let answered = |cx: &mut std::task::Context<'_>| Poll::Ready(asked.as_mut().poll(cx));
    match std::future::poll_fn(answered).await {
        Poll::Ready(answer) => now(answer),
        Poll::Pending => asked,
    }
}

/// See the module.
pub(crate) struct Giving<S> {
    kernel: Kernel,
    store: Arc<S>,
    retry: Backoff,
    reconnect: Backoff,
    time: Arc<dyn Time>,
    /// Those behind their handlers that are asked for here.
    in_hand: Mutex<BTreeSet<LetterId>>,
}

impl<S: Store + DeadLetterStore> Giving<S> {
    pub(crate) fn new(
        kernel: &Kernel,
        store: &Arc<S>,
        (on, time): (&OnTasks<'_>, &Arc<dyn Time>),
    ) -> Giving<S> {
        Giving {
            kernel: kernel.clone(),
            store: Arc::clone(store),
            retry: on.retry,
            reconnect: on.reconnect,
            time: Arc::clone(time),
            in_hand: Mutex::default(),
        }
    }

    /// Its task, which has no end; `started` hears once what was there at the start is
    /// given. What is given again from here on comes to it.
    pub(crate) fn runs(self, started: oneshot::Sender<()>) -> impl Future<Output = ()> {
        let (give, given) = mpsc::unbounded();
        self.kernel.memory().gives(give);
        let this = Arc::new(self);
        async move {
            let tries = given.for_each_concurrent(None, |one| Arc::clone(&this).tried(one));
            join(this.looks(Some(started)), tries).await;
        }
    }

    async fn looks(&self, mut started: Option<oneshot::Sender<()>>) {
        let mut seen = None;
        let mut failures = 0;
        loop {
            match self.look(seen.as_ref()).await {
                Ok(found) => {
                    (seen, failures) = (Some(found), 0);
                    drop(started.take());
                    if !self.store.is_shared() {
                        return;
                    }
                    self.time.sleep(EVERY).await;
                }
                // The store being away is told of by whoever else reads it.
                Err(_) => {
                    self.time.backoff(&self.reconnect, failures).await;
                    failures += 1;
                }
            }
        }
    }

    /// Those that are there now, each of them given that was `seen` before; at the start, all.
    async fn look(
        &self,
        seen: Option<&BTreeSet<LetterId>>,
    ) -> Result<BTreeSet<LetterId>, StoreError> {
        let all = every(&*self.store, Kept::GivenAgain, (None, None)).await?;
        let found = all.iter().map(|letter| letter.id).collect();
        let is_left = |letter: &Named| seen.is_none_or(|seen| seen.contains(&letter.id));
        for letter in all.into_iter().filter(is_left) {
            self.give(letter);
        }
        Ok(found)
    }

    fn give(&self, letter: Named) {
        let Some(runs) = self.kernel.memory().on_tasks(&letter.handler) else {
            return;
        };
        if !letter.behind {
            runs.told(Touched::at(letter.stream, letter.sequence + 1));
        } else if !self.in_hand().contains(&letter.id) {
            if let Some(asked) = self.asked(&letter) {
                self.kernel.memory().give(GivenAgain { letter, asked });
            }
        }
    }

    /// Its handler asked for `letter`'s event, if it runs yet.
    fn asked(&self, letter: &Named) -> Option<Answering> {
        let runs = self.kernel.memory().on_tasks(&letter.handler)?;
        let stream = StreamKey::try_from(&letter.stream).ok()?;
        runs.put_back(&stream, letter.sequence)
    }

    fn in_hand(&self) -> MutexGuard<'_, BTreeSet<LetterId>> {
        self.in_hand.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `letter`'s event handled, or failed for good; a held stream goes on by itself.
    async fn tried(self: Arc<Self>, GivenAgain { letter, mut asked }: GivenAgain) {
        self.in_hand().insert(letter.id);
        let mut failures = 0;
        while let (Ok(Called { turned, .. }), true) = (asked.await, letter.behind) {
            if !matches!(turned, Turned::Away(_) | Turned::NeedAway(_)) {
                break;
            }
            self.time.backoff(&self.retry, failures).await;
            failures += 1;
            let Some(again) = self.asked(&letter) else {
                break;
            };
            asked = again;
        }
        self.in_hand().remove(&letter.id);
    }
}

#[cfg(test)]
#[path = "given_again.test.rs"]
mod tests;
