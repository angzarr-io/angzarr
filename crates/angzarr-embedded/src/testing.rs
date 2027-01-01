//! What an application's tests need of the kernel, published once (feature
//! `test-support`) instead of re-written in every crate:
//!
//! - [`block_on_ready`] (and [`Ready::ready`], its method form): run a
//!   future whose every await is ready at once, as the in-memory stores'
//!   are, with no runtime.
//! - [`Samples`]: a deterministic source of instants, a second apart, each
//!   under its own command id.
//! - [`Harness`]: given/when/then on one stream of an aggregate, its commands
//!   and its facts, through the kernel ([`Kernel::handle`]) over angzarr-ports' in-memory store
//!   wrapped in its [`FaultyStore`], so a test can also fail the store or
//!   change it between calls.
//! - angzarr-ports' [`MemoryStore`] and [`FaultyStore`] (its `memory` and
//!   `faulty` features), re-exported: the store-agnostic half lives with
//!   the ports, and this module adds what needs the kernel.
//! - angzarr-ports' [`ManualTime`]: a clock that a test moves.
//! - [`Intake`]: an ingester's coordinator in memory.
//! - [`Logged`]: the kernel's log seam ([`crate::log`]) captured, its
//!   events by target and their fields as text.

use std::future::Future;
use std::marker::PhantomData;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

pub use angzarr_ports::faulty::{At, Fault, FaultyStore, Meanwhile, WriteRecord, INJECTED};
pub use angzarr_ports::manual_time::ManualTime;
pub use angzarr_ports::memory::MemoryStore;

#[path = "logged.rs"]
mod logged;
pub use logged::{Logged, LoggedEvent};

#[path = "attended.rs"]
mod attended;
pub use attended::{Attended, Managed};

#[path = "intake.rs"]
mod intake;
pub use intake::{Intake, TakenIn};

use std::convert::Infallible;

use crate::markup::AggregateRoot;
use crate::settings::whole;
use crate::v1::event_meta::Causation;
use crate::v1::{
    command_cause, event_page, ClientCause, CommandBook, CommandCause, Cover, EventMeta, EventPage,
    FactOrigin, ReferenceBook, Sequence, Uuid,
};
use crate::{
    Aggregate, Answer, CommandBookExt, EventStore, Failure, Handled, Kernel, OnRetryable, Payload,
    ReferenceBookExt, Register, Registry, Rejected, Settings, Stream, StreamRef, Timestamp,
    WireTime, Write,
};

/// An AGGREGATE_HANDLES handler's window of `events`, oldest first, as the
/// kernel hands it ([`crate::markup::Window`]): so a test calls the pure
/// handler itself, with the window it means, and no kernel (the owner's
/// ruling R8). A handler still answers only through [`Window::resolve`].
///
/// [`Window::resolve`]: crate::markup::Window::resolve
pub fn window<E>(events: Vec<E>) -> crate::markup::Window<E> {
    crate::markup::Window::of(events)
}

/// Move `handler`'s position on `stream` to `next` from where it stands:
/// its own write, conditional on the position read just before (a test's
/// way to set where a handler is).
pub async fn mark<S: crate::Store>(
    store: &S,
    handler: &str,
    stream: StreamRef<'_>,
    next: u64,
) -> Result<(), crate::StoreError> {
    let key = crate::PositionKey { handler, stream };
    let marks = [crate::Mark {
        stream,
        expected: store.position(key).await?,
        next,
    }];
    store.write(Write::marks(handler, &marks)).await.map(drop)
}

/// The catch-up `asked` for, run to its end: each stream's answer, or the
/// error that ended the call.
///
/// # Errors
///
/// The call's own, at its start or on the way.
pub async fn to_end<P>(
    asked: impl Future<Output = Result<crate::CatchUp<P>, crate::CatchUpError>>,
) -> Result<Vec<crate::angzarr_proto_transport_distributed::v1::StreamCatchUp>, crate::CatchUpError>
where
    P: std::ops::Deref,
    P::Target: crate::Store + crate::Processed + Sized,
{
    let mut caught = asked.await?;
    let mut answers = Vec::new();
    while let Some(answer) = caught.next().await {
        answers.push(answer?);
    }
    Ok(answers)
}

/// Run `future`, whose every await is ready at once (an in-memory store's,
/// a fake's), to its end with no runtime. Panics if it waits.
pub fn block_on_ready<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(out) => out,
        Poll::Pending => {
            panic!("not ready at once: block_on_ready runs only futures that never wait")
        }
    }
}

/// [`block_on_ready`], as a method: `kernel.handle(..).ready()`.
pub trait Ready: Future + Sized {
    fn ready(self) -> Self::Output {
        block_on_ready(self)
    }
}

impl<F: Future> Ready for F {}

/// A deterministic source of what a caller says and a clock reads: the `n`th
/// sample (from 1) is at `start + n` seconds, under
/// [`Samples::command_id`]`(n)`.
#[derive(Clone, Debug, Default)]
pub struct Samples {
    start: i64,
    taken: u32,
}

impl Samples {
    /// Samples from `start + 1` seconds on.
    pub fn starting_at(start: i64) -> Samples {
        Samples { start, taken: 0 }
    }

    /// The next sample.
    pub fn next_sample(&mut self) -> (Timestamp, Uuid) {
        self.taken += 1;
        let seconds = self.start + i64::from(self.taken);
        let now = Timestamp::constant(seconds, 0);
        (now, Samples::command_id(self.taken))
    }

    /// The `n`th sample's command id: distinct for each `n`, never nil.
    pub fn command_id(n: u32) -> Uuid {
        let mut bytes = [0xa5; 16];
        bytes[12..].copy_from_slice(&n.to_be_bytes());
        Uuid::from_bytes(bytes)
    }
}

/// Given/when/then on the stream `cover` of the aggregate `D`, through the
/// kernel over an in-memory store that fails what the test says.
pub struct Harness<D: Aggregate> {
    registry: Arc<Registry>,
    cover: Cover,
    store: FaultyStore<MemoryStore>,
    samples: Samples,
    aggregate: PhantomData<fn() -> D>,
}

impl<D: Aggregate> Harness<D> {
    /// The empty stream `cover`, its aggregate registered in `registry`,
    /// sampled from second 1 ([`Samples::starting_at`]`(0)`); retrying is
    /// off, so a retryable failure comes back at once, and the registry's
    /// event handlers run beside each call ([`Attended`]), so every reaction
    /// has run when it returns.
    pub fn new(registry: Registry, cover: Cover) -> Harness<D> {
        Harness {
            registry: Arc::new(registry),
            cover,
            store: FaultyStore::default(),
            samples: Samples::starting_at(0),
            aggregate: PhantomData,
        }
    }

    /// `aggregate` alone (`adapters::Wallet(value)`), on an empty stream
    /// ([`Harness::new`]).
    pub fn of(aggregate: D) -> Harness<D>
    where
        D: Register,
    {
        let mut registry = Registry::new();
        let registered = registry.with(aggregate);
        registered.expect("the aggregate is registered");
        let cover = Cover {
            aggregate: D::NAME.to_string(),
            root: Some(Uuid::from_bytes([0x5a; 16])),
            edition: None,
        };
        Harness::new(registry, cover)
    }

    /// The same harness, on the stream that `root` names: where a command or a fact
    /// says itself, in its root field, for which stream it is.
    pub fn on<R: AggregateRoot>(self, root: &R) -> Harness<D> {
        let cover = root.stream();
        Harness { cover, ..self }
    }

    /// The same harness, sampled from `samples` on.
    pub fn with_samples(self, samples: Samples) -> Harness<D> {
        Harness { samples, ..self }
    }

    /// **Given**: `events` recorded on the stream, one write at the next
    /// sample, stamped as the kernel stamps a command's events (its
    /// sample's command id their cause and correlation, the program version
    /// `D` is registered at, the sample's instant).
    pub fn given(&mut self, events: impl IntoIterator<Item = D::Event>) -> &mut Harness<D> {
        let (now, id) = self.samples.next_sample();
        let stream = StreamRef::try_from(&self.cover).expect("a well-formed cover");
        let head = self.store.inner().head(stream).ready();
        let head = head.expect("the in-memory store reads").next_sequence;
        let meta = EventMeta {
            causation: Some(Causation::Command(CommandCause {
                command_id: Some(id.clone()),
                provenance: Some(command_cause::Provenance::Client(ClientCause {})),
            })),
            correlation_id: Some(id),
            recorded_at: Some(WireTime::of(whole(now))),
            program_version: self
                .registry
                .catalog()
                .program_version(D::NAME)
                .unwrap_or_default(),
        };
        let pages: Vec<EventPage> = (head..)
            .zip(events)
            .map(|(sequence, event)| EventPage {
                sequence: Some(Sequence::at(sequence)),
                body: Some(event_page::Body::Event(event.into_any())),
                meta: Some(meta.clone()),
                serialization: None,
            })
            .collect();
        let write = Write::append(stream.aggregate, stream, head, &pages);
        self.store
            .inner()
            .write(write)
            .ready()
            .expect("the given events are written");
        self
    }

    /// **When**: `command` sent to the stream as a client sends it, at the
    /// next sample, under its id.
    pub fn when(&mut self, command: impl Into<D::Command>) -> Then<D> {
        let (now, id) = self.samples.next_sample();
        let book = CommandBook::command_of(self.cover.clone(), command.into());
        self.sent(book.with_id(id), now)
    }

    /// **When**: `book` handled as sent, at the next sample.
    pub fn when_book(&mut self, book: CommandBook) -> Then<D> {
        let (now, _) = self.samples.next_sample();
        self.sent(book, now)
    }

    /// **When**: `fact` told to the stream by an outside source, at the next
    /// sample, under an id of its own.
    pub fn when_fact(&mut self, fact: impl Into<D::Fact>) -> Then<D> {
        let (now, id) = self.samples.next_sample();
        let origin = FactOrigin {
            description: "test".to_string(),
            external_id: id.to_string(),
        };
        let book = ReferenceBook::fact_of(self.cover.clone(), fact.into(), origin);
        let kernel = self.kernel();
        let recorded = kernel.record::<D, _>(&self.store, book, now);
        self.then(recorded.ready().map(Answer::Accepted))
    }

    /// The kernel, as one call is made to it.
    fn kernel(&self) -> Attended {
        Attended::new(Kernel::new(
            Settings::new(Arc::clone(&self.registry)).on_retryable(OnRetryable {
                max_retries: 0,
                ..OnRetryable::default()
            }),
        ))
    }

    fn sent(&self, book: CommandBook, now: Timestamp) -> Then<D> {
        let kernel = self.kernel();
        let handled = kernel.handle::<D, _>(&self.store, book, now);
        self.then(handled.ready())
    }

    fn then(&self, handled: Result<Answer, Failure<Infallible>>) -> Then<D> {
        Then {
            handled,
            cover: self.cover.clone(),
            aggregate: PhantomData,
        }
    }

    /// The stream's pages as stored, oldest first.
    pub fn pages(&self) -> Vec<EventPage> {
        let stream = StreamRef::try_from(&self.cover).expect("a well-formed cover");
        let slice = self.store.inner().read(stream, 0, None).ready();
        slice.expect("the in-memory store reads").pages
    }

    /// The stream's state, replayed from the store as the next process
    /// would, through its aggregate's one upcaster ([`Stream::replay`]),
    /// which answers at once here, as the harness's every call does.
    pub fn state(&self) -> D::State {
        Stream::<D>::replay(self.cover.clone(), &self.pages(), &self.registry)
            .ready()
            .expect("the stream replays")
            .state()
            .clone()
    }

    /// The store: to fail it, change it between calls, or read it.
    pub fn store(&self) -> &FaultyStore<MemoryStore> {
        &self.store
    }

    /// The registry the kernel runs with.
    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// The stream.
    pub fn cover(&self) -> &Cover {
        &self.cover
    }
}

/// **Then**: what one handling answered.
pub struct Then<D: Aggregate> {
    handled: Result<Answer, Failure<Infallible>>,
    cover: Cover,
    aggregate: PhantomData<fn() -> D>,
}

impl<D: Aggregate> Then<D> {
    /// The events the decision recorded on the stream, decoded. Panics on
    /// anything but an applied command.
    #[track_caller]
    pub fn events(self) -> Vec<D::Event> {
        match self.result() {
            Ok(events) => events,
            Err(failure) => panic!("events, not {failure:?}"),
        }
    }

    /// The refusal. Panics on anything else.
    #[track_caller]
    pub fn refused(self) -> Rejected {
        match self.handled {
            Ok(Answer::Refused(rejected)) => rejected,
            Err(other) => panic!("a refusal, not {other:?}"),
            Ok(Answer::Accepted(handled)) => panic!("a refusal, not {}", outcome(&handled)),
        }
    }

    /// The events the decision recorded on the stream, or the failure.
    /// Its stream's end is none of `D`'s: [`handled`](Self::handled) has it.
    /// Panics on a refusal and on a duplicate.
    #[track_caller]
    pub fn result(self) -> Result<Vec<D::Event>, Failure<Infallible>> {
        let recorded = match self.handled? {
            Answer::Accepted(Handled::Applied(recorded)) => recorded,
            Answer::Accepted(other) => panic!("events, not {}", outcome(&other)),
            Answer::Refused(rejected) => panic!("events, not the refusal {rejected:?}"),
        };
        let pages = recorded
            .books()
            .iter()
            .filter(|book| book.cover.as_ref() == Some(&self.cover))
            .flat_map(|book| &book.pages);
        Ok(pages
            .filter_map(angzarr_router::stream_event)
            .map(|any| D::Event::from_any(any).expect("a recorded event decodes"))
            .collect())
    }

    /// The kernel's answer as it gave it.
    pub fn handled(self) -> Result<Answer, Failure<Infallible>> {
        self.handled
    }
}

/// What `handled` came to, by name.
fn outcome(handled: &Handled) -> &'static str {
    match handled {
        Handled::Applied(_) => "an applied command",
        Handled::Duplicate(..) => "a duplicate",
    }
}

#[cfg(test)]
#[path = "testing.test.rs"]
mod tests;
