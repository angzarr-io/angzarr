//! What one open store says of each component's readiness, and when it
//! changed.

use std::future::Future;

use angzarr_embedded::angzarr_bus::Standing;
use angzarr_embedded::angzarr_ports::{
    held_at_failure, Changes, FeedCursors, HeldCovers, Holds, LetterCount,
};
use angzarr_embedded::v1::{ComponentKind, ComponentReadiness, Cover};
use angzarr_embedded::{
    CommitNotify, DeadLetterStore, ListStreams, Outbox, Processed, Sampled, Store, StoreError,
};

use crate::app::App;
use crate::open::Open;
use crate::stores::Stores;

impl<S> Open<S>
where
    S: Store + DeadLetterStore + Outbox + ListStreams + Processed + Changes + FeedCursors,
{
    /// Component `component`'s readiness now ([`App::readiness_in`]).
    /// `None` for a name no component of the application has.
    pub(crate) async fn readiness(
        &self,
        component: &str,
    ) -> Result<Option<ComponentReadiness>, StoreError> {
        let Some(kind) = self.kernel.registry().kind_of(component) else {
            return Ok(None);
        };
        // A replay a self-positioned projector applied before a crash lost
        // its record is settled from its position before its letters are
        // read (decision 14.172; `Kernel::settle_replays`). A failure to
        // settle is the kernel's to log: the letters are read as they are.
        let (store, sampled) = (self.store.inner(), Sampled::at(self.kernel.time()));
        let _unsettled = self.kernel.settle_replays(store, component, &sampled).await;
        // A receiver of a served bus stands as the bus says; an aggregate,
        // and a receiver of a driven one, as the store and memory say.
        let receiver = kind != ComponentKind::Aggregate;
        let Some(standing) = self.standing.get().filter(|_| receiver) else {
            let (letters, parked, halted) = self.halts(component).await?;
            let mut held = parked.clone();
            for stream in self.kernel.held_in_memory(component) {
                if !held.contains(&stream) {
                    held.push(stream);
                }
            }
            let holds = Holds {
                streams: held,
                halted,
            };
            let ready = letters.readiness(component, kind, holds);
            return Ok(Some(marking_parked(ready, &parked)));
        };
        loop {
            // The bus holds a stream only once the park mark its failure
            // wrote has landed: a hold read before the store has its mark
            // in the store's answer. A hold or release landing between
            // the two reads is read again, never answered beside marks
            // read before it (a held stream not yet halted).
            let before = standing.held(component);
            let (letters, parked, halted) = self.halts(component).await?;
            let ready = standing.readiness(component, kind, letters, halted);
            if ready.held_covers() == before {
                return Ok(Some(marking_parked(ready, &parked)));
            }
        }
    }

    /// Component `component`'s letters counted in the store, the streams
    /// its letters hold (a parked stream among them), and so whether its
    /// failure setting halts it (decision 14.163).
    async fn halts(&self, component: &str) -> Result<(LetterCount, Vec<Cover>, bool), StoreError> {
        let store = self.store.inner();
        let letters = store.letter_counts().await?.of(component);
        let aggregates = self.kernel.registry().catalog().aggregates();
        let held = held_at_failure(store, component, aggregates).await?;
        let halted = self.kernel.halted(component, held.len());
        Ok((letters, held, halted))
    }

    /// Component `component`'s readiness once it differs from `last`
    /// ([`App::readiness_change_in`]).
    async fn readiness_change(
        &self,
        component: &str,
        last: &ComponentReadiness,
    ) -> Result<Option<ComponentReadiness>, StoreError>
    where
        S: CommitNotify,
    {
        loop {
            // Armed before the read: a change after it ends the wait.
            let committed = self.store.next_commit();
            let remembered = self.kernel.memory().changed();
            let standing = self.standing.get().map(Standing::changed);
            let now = self.readiness(component).await?;
            if now.as_ref() != Some(last) {
                return Ok(now);
            }
            let mut committed = std::pin::pin!(committed);
            let mut remembered = std::pin::pin!(remembered);
            let mut standing = standing.map(Box::pin);
            std::future::poll_fn(|cx| {
                let moved = standing
                    .as_mut()
                    .is_some_and(|wait| wait.as_mut().poll(cx).is_ready())
                    || remembered.as_mut().poll(cx).is_ready();
                match moved || committed.as_mut().poll(cx).is_ready() {
                    true => std::task::Poll::Ready(()),
                    false => std::task::Poll::Pending,
                }
            })
            .await;
        }
    }
}

/// Readiness (decision 14.159): each component's second status, beside the
/// host's `grpc.health.v1`, which it never changes: a component is SERVING
/// whatever its readiness, behind included.
impl<R: Stores> App<R>
where
    R::Store: DeadLetterStore,
{
    /// Component `component`'s readiness now, its letters counted in the
    /// store of `key` (`DeadLetterStore::letter_counts`): a bus
    /// subscription's held streams as its bus says
    /// (`Standing::readiness`); no condition says a component is behind
    /// (decision 14.166), and for one the kernel runs inline a stream it
    /// holds at a failure,
    /// its position kept at a trigger it dead-lettered
    /// (`angzarr_ports::held_at_failure`), is DEGRADED and among its held
    /// streams (decision 14.161), as is a stream it holds in the runtime's
    /// memory at a retryable failure it did not retry, which no letter
    /// records ([`Kernel::held_in_memory`]; decision 14.165); either way it
    /// is HALTED while the streams its park marks hold call for its failure
    /// setting's halt ([`Kernel::halted`]; decisions 14.163 and 14.176);
    /// an aggregate's is empty. A served handler's held
    /// streams and its letters are read as one state: a hold is never
    /// answered beside park marks read before it. A projector keeping its
    /// own position first has the letters a crash left unsettled settled
    /// from its position (`Kernel::settle_replays`; decision 14.172), so a
    /// replay it applied keeps it DEGRADED no longer. `None` for a name no
    /// component of the App has.
    pub async fn readiness_in(
        &self,
        key: &R::Key,
        component: &str,
    ) -> Result<Option<ComponentReadiness>, StoreError> {
        if self.registry().kind_of(component).is_none() {
            return Ok(None);
        }
        self.open_in(key).await?.readiness(component).await
    }

    /// Component `component`'s readiness once it differs from `last`: at
    /// once if it does now, else woken by the next change that may move it
    /// (a bus subscription's standing, a commit of the store of `key`: a
    /// letter kept or removed, or a change of what the runtime's memory of
    /// that store holds: a stream held or released, a halt; decision
    /// 14.165), never by polling. `None` for a name no
    /// component of the App has. What a host streams readiness from.
    pub async fn readiness_change_in(
        &self,
        key: &R::Key,
        component: &str,
        last: &ComponentReadiness,
    ) -> Result<Option<ComponentReadiness>, StoreError>
    where
        R::Store: CommitNotify,
    {
        let open = self.open_in(key).await?;
        open.readiness_change(component, last).await
    }
}

impl<R: Stores<Key = ()>> App<R>
where
    R::Store: DeadLetterStore,
{
    /// [`App::readiness_in`] its one store.
    pub async fn readiness(
        &self,
        component: &str,
    ) -> Result<Option<ComponentReadiness>, StoreError> {
        self.readiness_in(&(), component).await
    }

    /// [`App::readiness_change_in`] its one store.
    pub async fn readiness_change(
        &self,
        component: &str,
        last: &ComponentReadiness,
    ) -> Result<Option<ComponentReadiness>, StoreError>
    where
        R::Store: CommitNotify,
    {
        self.readiness_change_in(&(), component, last).await
    }
}

/// `ready`, each held stream among `parked` said to be: letters park it, so
/// it waits for a person.
fn marking_parked(mut ready: ComponentReadiness, parked: &[Cover]) -> ComponentReadiness {
    for held in &mut ready.held {
        held.parked = (held.stream.as_ref()).is_some_and(|stream| parked.contains(stream));
    }
    ready
}
