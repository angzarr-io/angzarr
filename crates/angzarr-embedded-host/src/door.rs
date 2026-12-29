//! The door of an application ([`Door`]): what a call from outside passes on
//! its way to an aggregate, and what a stop closes.
//!
//! - **Room**: each aggregate has as many calls under way as the application
//!   gives it room for ([`AppBuilder::calls_at_once`](crate::AppBuilder::calls_at_once)).
//!   One more is turned away at once, `ANGZARR_REASON_COMPONENT_BUSY`. Nothing
//!   waits for a place.
//! - **A stop** closes it: a later call is `ANGZARR_REASON_COMPONENT_STOPPED`.
//!   The calls under way are served until the stop's time is over, and what has
//!   recorded nothing by then is cut off with the same answer.
//! - **A write that the store still has in hand** as the stop's time is over is cut
//!   off too: a store that does not answer would hold the stop for as long. What it
//!   leaves is what a crash leaves. It may have landed, and its caller is told that
//!   the store has not said so ([`CutOff::Unsure`]); so is one whose store failed at
//!   the write, with what the store said.
//! - **A caller whose input is recorded** is told so: the call goes on to its answer,
//!   and what it waits for ends with the stop, the handlers that are cut off and the
//!   publish that is given up ([`Hurried`]).
//! - **A caller that leaves** takes with it a call that has written nothing, or
//!   that has nothing left but to wait. A write in hand, and the publish after it,
//!   go to the host's executor; the publish keeps no other caller out.
//!
//! What a policy or a reactor sends does not pass the door: it
//! is never turned away for want of room, and is taken while the application
//! stops, so what is inside never waits for itself.

use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use angzarr_embedded::angzarr_bus::{self, Fired, Stop, StopHandle};
use angzarr_embedded::angzarr_ports::{Arg as CauseArg, Cause, Uuid};
use angzarr_embedded::angzarr_ports::{
    BoxFuture, Delete, EventStore, Head, Hearer, PositionKey, PositionStore, RuntimeStore, Slice,
    SnapshotStore, Store, StreamRef, Write, Written,
};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::v1::{Cover, EventMeta, EventPage, Snapshot};
use angzarr_embedded::{Observed, PublishFailure, Publishes, SignedDuration, Spawn, StoreError};
use angzarr_proto::v1::{reason_args, AngzarrReason};
use coded_diagnostic::{Arg, Diagnostic};
use tokio::sync::Notify;

/// How many calls of one aggregate are under way at most, until the application
/// says so.
pub(crate) const ROOM: NonZeroUsize = match NonZeroUsize::new(256) {
    Some(room) => room,
    None => NonZeroUsize::MIN,
};

/// The door. See the module.
pub(crate) struct Door {
    room: NonZeroUsize,
    inside: Mutex<Inside>,
    /// Told as a call leaves.
    fewer: Notify,
    cutting: StopHandle,
    cut: Stop,
    /// Fired once the stop's time is over with calls under way.
    hurrying: StopHandle,
    hurry: Stop,
    /// Whether what a call records is published before it is answered.
    publishes: bool,
}

/// What is under way.
#[derive(Default)]
pub(crate) struct Inside {
    /// How many calls of each component; none is zero.
    pub(crate) calls: BTreeMap<String, usize>,
    /// How many whose callers left have what they recorded still to publish.
    leaving: usize,
    /// No call enters any more.
    closed: bool,
    /// No write begins any more.
    cut: bool,
}

impl Inside {
    /// One call of `component` fewer.
    fn has_left(&mut self, component: &str) {
        if let Some(calls) = self.calls.get_mut(component) {
            *calls -= 1;
            if *calls == 0 {
                self.calls.remove(component);
            }
        }
    }

    /// Whether no call is under way.
    fn is_idle(&self) -> bool {
        self.calls.is_empty() && self.leaving == 0
    }
}

/// `component` turned a call away, or cut it off, for `reason`.
fn refusal(component: &str, reason: AngzarrReason) -> CodedError {
    let component = (reason_args::COMPONENT.to_string(), component.to_string());
    CodedError::spec(reason, [component])
}

impl Door {
    /// With `room` for each aggregate's calls. Whether what they record is
    /// published (`publishes`), through [`Door::hurried`].
    pub(crate) fn new(room: NonZeroUsize, publishes: bool) -> Arc<Door> {
        let (cutting, cut) = angzarr_bus::stop();
        let (hurrying, hurry) = angzarr_bus::stop();
        Arc::new(Door {
            room,
            inside: Mutex::default(),
            fewer: Notify::new(),
            cutting,
            cut,
            hurrying,
            hurry,
            publishes,
        })
    }

    /// `publisher`, given up on once a stop's time is over.
    pub(crate) fn hurried(&self, publisher: Arc<dyn Publishes>) -> Arc<dyn Publishes> {
        Arc::new(Hurried {
            publisher,
            hurry: self.hurry.clone(),
        })
    }

    fn inside(&self) -> MutexGuard<'_, Inside> {
        self.inside.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A call to `component` enters, and is under way until its place is
    /// dropped.
    ///
    /// # Errors
    ///
    /// It has no room, or the application stops.
    pub(crate) fn enter(self: &Arc<Self>, component: String) -> Result<Arc<Place>, CodedError> {
        let mut inside = self.inside();
        if inside.closed {
            return Err(refusal(&component, AngzarrReason::ComponentStopped));
        }
        let calls = inside.calls.entry(component.clone()).or_default();
        if *calls >= self.room.get() {
            return Err(refusal(&component, AngzarrReason::ComponentBusy));
        }
        *calls += 1;
        drop(inside);
        Ok(Arc::new(Place {
            door: Arc::clone(self),
            component,
            at: Mutex::default(),
        }))
    }

    /// No call enters from here on, and those under way end within `left`, a wait
    /// that is over with the stop's time. Those that have not by then are cut
    /// off. Whether they all ended.
    pub(crate) async fn close(&self, left: Option<BoxFuture<'_, ()>>) -> bool {
        self.inside().closed = true;
        let ended = match left {
            Some(left) => {
                tokio::select! {
                    biased;
                    () = self.until(Inside::is_idle) => true,
                    () = left => false,
                }
            }
            None => self.inside().is_idle(),
        };
        self.inside().cut = true;
        self.cutting.fire();
        if !ended {
            self.hurrying.fire();
        }
        ended
    }

    /// Whether no write of a call begins any more.
    pub(crate) fn is_cut(&self) -> bool {
        self.cut.is_fired()
    }

    /// Resolves once no write of a call begins any more.
    pub(crate) fn cut(&self) -> Fired {
        self.cut.fired()
    }

    /// Wait until what is under way is `so`.
    pub(crate) async fn until(&self, so: impl Fn(&Inside) -> bool) {
        loop {
            let mut fewer = std::pin::pin!(self.fewer.notified());
            // Before the look: what ends after it is heard of.
            fewer.as_mut().enable();
            if so(&self.inside()) {
                return;
            }
            fewer.await;
        }
    }
}

/// How far a call has come.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Step {
    /// It has written nothing.
    #[default]
    Deciding,
    /// The store has its write in hand.
    Writing,
    /// Its write has landed. What is left is to publish it and to wait for
    /// handlers.
    Written,
    /// Its input was recorded before it. What is left is to wait for handlers.
    Found,
}

/// Where a call is.
#[derive(Default)]
struct At {
    step: Step,
    /// What the store said of a write that may have landed.
    unsure: Option<StoreError>,
    /// Its caller left, and its room is another's.
    left: bool,
}

/// What a call that a stop cut off is answered.
pub(crate) enum CutOff {
    /// Nothing is recorded.
    Stopped(CodedError),
    /// Its write failed like this, and may have landed.
    Unsure(StoreError),
}

/// One call's place inside, until it is dropped.
pub(crate) struct Place {
    door: Arc<Door>,
    component: String,
    at: Mutex<At>,
}

impl Place {
    fn at(&self) -> MutexGuard<'_, At> {
        self.at.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn step(&self) -> Step {
        self.at().step
    }

    /// Whether the call has nothing left but to wait for handlers.
    fn only_waits(&self) -> bool {
        match self.step() {
            Step::Deciding | Step::Writing => false,
            Step::Written => !self.door.publishes,
            Step::Found => true,
        }
    }

    /// The caller of a call that has written has left: its room is another's.
    fn leaves(&self) {
        let mut inside = self.door.inside();
        if std::mem::replace(&mut self.at().left, true) {
            return;
        }
        inside.leaving += 1;
        inside.has_left(&self.component);
        drop(inside);
        self.door.fewer.notify_waiters();
    }

    /// The store holds what the call's input recorded, `found`: nothing, if it is
    /// empty.
    fn found(&self, found: &[EventPage]) {
        let mut at = self.at();
        at.unsure = None;
        if !found.is_empty() {
            at.step = Step::Found;
        }
    }

    /// `written`, a write of the call, made; never, once the stop's time is over.
    async fn writes<T>(
        &self,
        written: impl Future<Output = Result<T, StoreError>>,
    ) -> Result<T, StoreError> {
        let Some(mut writing) = self.write_begins() else {
            return std::future::pending().await;
        };
        let written = written.await;
        match &written {
            Ok(_) => writing.ends = Step::Written,
            Err(error) if matches!(error.first(), StoreError::Unavailable { .. }) => {
                self.at().unsure = Some(error.clone());
            }
            Err(_) => {}
        }
        written
    }

    fn write_begins(&self) -> Option<Writing<'_>> {
        if self.door.inside().cut {
            return None;
        }
        let ends = std::mem::replace(&mut self.at().step, Step::Writing);
        Some(Writing { place: self, ends })
    }

    /// The stop's time is over. Whether that cuts the call off: its input is not
    /// known to be recorded.
    fn is_cut_off(&self) -> bool {
        match self.step() {
            Step::Deciding => true,
            Step::Writing => {
                let component = CauseArg::Str(self.component.clone());
                let reason = AngzarrReason::ComponentStopped.as_str_name();
                let cause = Cause::new(reason, [(reason_args::COMPONENT, component)]);
                self.at().unsure = Some(StoreError::transient(cause));
                true
            }
            Step::Written | Step::Found => false,
        }
    }

    /// What the stop answers the call that it cut off.
    pub(crate) fn cut_off(&self) -> CutOff {
        match self.at().unsure.take() {
            Some(error) => CutOff::Unsure(error),
            None => CutOff::Stopped(self.stopped()),
        }
    }

    /// The application stopped, and nothing of the call is recorded.
    pub(crate) fn stopped(&self) -> CodedError {
        refusal(&self.component, AngzarrReason::ComponentStopped)
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut inside = self.door.inside();
        match self.at().left {
            true => inside.leaving -= 1,
            false => inside.has_left(&self.component),
        }
        drop(inside);
        self.door.fewer.notify_waiters();
    }
}

/// A write that the store has in hand, until it is dropped.
struct Writing<'p> {
    place: &'p Place,
    /// What the call has come to once it ends: where it was, unless it landed.
    ends: Step,
}

impl Drop for Writing<'_> {
    fn drop(&mut self) {
        self.place.at().step = self.ends;
    }
}

/// A call under way. Dropped, by a caller that leaves, it is over, unless it has
/// a write in hand or a publish to make: that is then the host's executor's.
pub(crate) struct Call<T: Send + 'static> {
    work: Option<Work<T>>,
    spawn: Arc<dyn Spawn>,
}

impl<T: Send + 'static> Call<T> {
    /// `call`, that has `place`.
    pub(crate) fn new(
        place: Arc<Place>,
        call: impl Future<Output = T> + Send + 'static,
        spawn: Arc<dyn Spawn>,
    ) -> Call<T> {
        let work = Work {
            cut: place.door.cut.fired(),
            call: Box::pin(call),
            place,
        };
        let work = Some(work);
        Call { work, spawn }
    }
}

impl<T: Send + 'static> Future for Call<T> {
    /// What it answered; none, a stop cut it off.
    type Output = Option<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        // Out while it is polled: one that panics is over.
        let Some(mut work) = self.work.take() else {
            return Poll::Ready(None);
        };
        let polled = work.poll(cx);
        if polled.is_pending() {
            self.work = Some(work);
        }
        polled
    }
}

impl<T: Send + 'static> Drop for Call<T> {
    fn drop(&mut self) {
        let Some(mut work) = self.work.take() else {
            return;
        };
        if work.is_over() {
            return;
        }
        self.spawn.spawn(Box::pin(std::future::poll_fn(move |cx| {
            let ended = work.poll(cx).is_ready();
            match ended || work.is_over() {
                true => Poll::Ready(()),
                false => Poll::Pending,
            }
        })));
    }
}

/// What is left of a call.
struct Work<T> {
    call: BoxFuture<'static, T>,
    place: Arc<Place>,
    cut: Fired,
}

impl<T> Work<T> {
    /// Whether nothing is left to do of it with its caller gone: it has written
    /// nothing, its write that failed included, or has only to wait.
    fn is_over(&self) -> bool {
        if self.place.step() == Step::Written {
            self.place.leaves();
        }
        self.place.step() == Step::Deciding || self.place.only_waits()
    }

    /// Its answer; none, it is cut off. Not once its input is recorded.
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let cut = Pin::new(&mut self.cut).poll(cx).is_ready();
        let deciding = || self.place.step() == Step::Deciding;
        if cut && deciding() {
            return Poll::Ready(None);
        }
        match self.call.as_mut().poll(cx) {
            Poll::Ready(answer) => Poll::Ready(Some(answer)),
            Poll::Pending if cut && self.place.is_cut_off() => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// A publisher until a stop's time is over: what it is at then, and all it is
/// asked after, has failed.
struct Hurried {
    publisher: Arc<dyn Publishes>,
    hurry: Stop,
}

impl Publishes for Hurried {
    fn publish_committed<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> BoxFuture<'a, Result<(), Box<dyn PublishFailure + 'a>>> {
        Box::pin(async move {
            tokio::select! {
                biased;
                published = self.publisher.publish_committed(stream, pages) => published,
                () = self.hurry.fired() => Err(Box::new(StoppedPublishing) as Box<_>),
            }
        })
    }
}

/// A publish was given up on, as the application stopped.
#[derive(Debug)]
struct StoppedPublishing;

impl std::fmt::Display for StoppedPublishing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for StoppedPublishing {}

impl Diagnostic for StoppedPublishing {
    fn code(&self) -> &str {
        AngzarrReason::ComponentStopped.as_str_name()
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![(reason_args::COMPONENT, "publisher".into())]
    }
}

/// The store as one call has it: its writes known to its place at the door, and
/// everything else the store's.
pub(crate) struct AtDoor<S> {
    pub(crate) store: Arc<Observed<S>>,
    pub(crate) place: Arc<Place>,
}

impl<S: Store + Send + Sync> Store for AtDoor<S> {
    fn runtime_store(&self) -> &impl RuntimeStore {
        self.store.runtime_store()
    }
}

impl<S: Delete + Send + Sync> Delete for AtDoor<S> {
    async fn delete(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &EventMeta,
        hearers: &[Hearer<'_>],
    ) -> Result<u64, StoreError> {
        let deleted = self.store.delete(stream, expected, meta, hearers);
        self.place.writes(deleted).await
    }
}

impl<S: EventStore + Send + Sync> EventStore for AtDoor<S> {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        self.place.writes(self.store.write(write)).await
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.store.read(stream, from, to).await
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        self.store.head(stream).await
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        let found = self.store.find_command(stream, command_id).await?;
        self.place.found(&found);
        Ok(found)
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.store.covers(aggregate).await
    }

    async fn probe(&self) -> Result<(), StoreError> {
        self.store.probe().await
    }

    fn lock_wait(&self) -> Option<SignedDuration> {
        self.store.lock_wait()
    }

    fn name(&self) -> &str {
        EventStore::name(&*self.store)
    }

    async fn identity(&self) -> Result<Option<Uuid>, StoreError> {
        self.store.identity().await
    }

    async fn open_streams(
        &self,
        hearer: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.store.open_streams(hearer, after, limit).await
    }

    async fn waiting(
        &self,
        stream: StreamRef<'_>,
        hearer: &str,
        from: u64,
        limit: usize,
    ) -> Result<Vec<u64>, StoreError> {
        self.store.waiting(stream, hearer, from, limit).await
    }

    async fn backlog(
        &self,
        hearers: &[&str],
    ) -> Result<Vec<angzarr_embedded::angzarr_ports::Backlog>, StoreError> {
        self.store.backlog(hearers).await
    }
}

impl<S: SnapshotStore + Send + Sync> SnapshotStore for AtDoor<S> {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.store.read_snapshot(stream).await
    }
}

impl<S: PositionStore + Send + Sync> PositionStore for AtDoor<S> {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        self.store.position(key).await
    }
}
