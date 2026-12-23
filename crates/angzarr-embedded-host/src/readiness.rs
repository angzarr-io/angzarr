//! What one open store says of each component's readiness, and when it
//! changed.

use std::future::Future;

use angzarr_embedded::angzarr_bus::Standing;
use angzarr_embedded::angzarr_ports::{
    held_at_failure, Changes, FeedCursors, Holds, LetterCount, Waiting,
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
        // A receiver of a served bus stands as the bus says; any other
        // component, as the store says.
        let receiver = kind != ComponentKind::Aggregate;
        let Some(standing) = self.standing.get().filter(|_| receiver) else {
            let marks = self.marks(component).await?;
            let held = marks.parked.clone();
            return Ok(Some(marks.readiness(component, kind, held)));
        };
        loop {
            // The bus holds a stream only once the park mark its failure
            // wrote has landed: a hold read before the store has its mark
            // in the store's answer. A hold or release landing between
            // the two reads is read again, never answered beside marks
            // read before it (a held stream not yet halted).
            let held = standing.held(component);
            let marks = self.marks(component).await?;
            if standing.held(component) == held {
                return Ok(Some(marks.readiness(component, kind, held)));
            }
        }
    }

    /// What the store holds of component `component`'s failures.
    async fn marks(&self, component: &str) -> Result<Marks, StoreError> {
        let store = self.store.inner();
        let letters = store.letter_counts().await?.of(component);
        let catalog = self.kernel.registry().catalog();
        let mut waiting = store.waiting(component).await?;
        // A stream of an aggregate the application no longer has is waited on
        // by nobody.
        waiting.retain(|(stream, ..)| catalog.aggregates().any(|one| one == stream.aggregate));
        let parks = waiting.iter().filter(|(_, _, letters)| !letters.is_empty());
        let mut parked: Vec<Cover> = parks.map(|(stream, ..)| stream.clone()).collect();
        // One parked by the failure of an output its step had already written
        // waits on nothing, its position being past the event.
        let parks = held_at_failure(store, component, catalog.aggregates()).await?;
        join(&mut parked, parks);
        Ok(Marks {
            letters,
            halted: self.kernel.halted(component, parked.len()),
            parked,
            failed: (waiting.into_iter())
                .filter_map(|(stream, position, _)| match position.waiting? {
                    Waiting::Failed(code) => Some((stream, code)),
                    Waiting::Unfinished | Waiting::Target { .. } => None,
                })
                .collect(),
        })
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
    /// (decision 14.166). For any other handler the store says it: a stream
    /// whose waiting mark names a failure, or that a letter parks, is among
    /// its held streams, with the failure's code and whether a person is
    /// awaited, and it is DEGRADED (decision 14.161); it is HALTED while the streams its park marks hold call for its failure
    /// setting's halt ([`Kernel::halted`](angzarr_embedded::Kernel::halted); decisions 14.163 and 14.176);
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

/// What a store holds of one component's failures: what a start finds
/// again, whatever ran before it.
struct Marks {
    /// The component's letters.
    letters: LetterCount,
    /// The streams its letters park: a person is awaited on each.
    parked: Vec<Cover>,
    /// Whether its failure setting halts it on those (decision 14.163).
    halted: bool,
    /// The streams a failure stopped it on, each with the failure's code. A
    /// stream it only has work left on is not among them.
    failed: Vec<(Cover, String)>,
}

impl Marks {
    /// The readiness of `component`, of `kind`: `held`, the streams its
    /// runtime holds, and those the marks name besides; each with the code
    /// its mark has, and whether letters park it.
    fn readiness(
        &self,
        component: &str,
        kind: ComponentKind,
        mut held: Vec<Cover>,
    ) -> ComponentReadiness {
        join(
            &mut held,
            self.failed.iter().map(|(stream, _)| stream.clone()),
        );
        let holds = Holds {
            streams: held,
            halted: self.halted,
        };
        let mut ready = self.letters.readiness(component, kind, holds);
        for held in &mut ready.held {
            let Some(stream) = &held.stream else { continue };
            held.parked = self.parked.contains(stream);
            if let Some((_, code)) = self.failed.iter().find(|(failed, _)| failed == stream) {
                held.code.clone_from(code);
            }
        }
        ready
    }
}

/// `held` and each of `more` not in it, after it.
fn join(held: &mut Vec<Cover>, more: impl IntoIterator<Item = Cover>) {
    for stream in more {
        if !held.contains(&stream) {
            held.push(stream);
        }
    }
}
