//! angzarr's bus interface: subscriptions served from a stream store, ONE
//! trait for the in-process bus over the event store (angzarr-embedded's
//! `Bus`) and the distributed one (the coordinator's), so either stands in
//! for the other. Normative: angzarr-project's
//! `docs/design/bus-interface.md`.
//!
//! A [`Bus`] serves [`Subscription`]s. Each is a handler of one of two
//! kinds ([`Handler`]) and how much of its scope it may have in flight
//! ([`Credit`]):
//!
//! - **a projector**, a sink over every stream of a [`Scope`]: its answer is
//!   handled or a failure, and the bus routes nothing (its instances may
//!   record through a runtime as a side effect, each record with its own
//!   identity);
//! - **a policy**, over its one input aggregate: its answer is outputs, which
//!   the bus routes (addressed, stamped, checked, their command ids
//!   derived by `ids::reaction_id`) and commits with the policy's
//!   position.
//!
//! What every implementation guarantees:
//!
//! - **At least once.** A position is written after its handler answers;
//!   what a crash left past the stored position is handed again, exactly
//!   that, when an event of its stream next arrives, or at a catch-up an
//!   operator triggers ([`Standing::catch_up`]): never by a serve's start
//!   (decision 14.166).
//! - **A position is a mark** per (subscription, stream): every sequence
//!   below it handled, the watermark of the distributed `Subscribe`.
//! - **One event of a stream in flight, in order**; nothing orders two
//!   streams.
//! - **Events missing or out of order are recovered and applied in stream
//!   order**; the transport's own copies, arriving later, are dropped as
//!   duplicates (settled handled, never handed again). A sequence is never
//!   skipped: what cannot be recovered holds its stream.
//! - **A policy's position moves with its outputs**: never past a trigger
//!   whose outputs are not all durable, and a re-run delivers nothing
//!   twice.
//! - **A handler's failure is held and handed again**, or, for a policy,
//!   what its router's bug setting says (dead-lettered, the position past
//!   it, or held). The retry and the dead-lettering are each transport's, by
//!   its broker's own mechanism ([`Settle`]); the bus says only that the
//!   delivery failed, or that it is poison. **The bus's own problems** (a
//!   store that cannot be read) are never a redelivery: it retries them in
//!   place, the delivery unsettled ([`Patience`]), but for a store lost
//!   for good ([`Lost`]), whether the bus's own call or a handler's step
//!   meets it ([`Answer::Lost`]): never retried in place nor dead-lettered
//!   for, it ends the serve at once, its deliveries unsettled as a crash
//!   leaves them, to be handed again after the restart that mends it.
//! - **A serve ends when it is stopped**, never on a quiet moment: no
//!   broker can say a consumer is caught up. [`stop`] makes the signal; on it
//!   the bus takes no new delivery, settles what is in flight (positions
//!   recorded first) and closes its transports, and returns what it
//!   reported ([`Report`], as each delivery settles). Where each subscription stands,
//!   served or not and the streams a failure holds, is [`Standing`] (a
//!   host's readiness, beside its health, decision 14.159), while the
//!   serve goes on.
//! - **Served or driven** (decision 14.171): one hub, two drivers. Served,
//!   a task the host gives runs [`Bus::serve`]; driven, there is no task,
//!   and the call that committed runs [`Hub::drive`] until the hub is quiet,
//!   its reactions and their reactions handed before it returns. A drive
//!   retries, backs off and dead-letters nothing: a failure leaves its work
//!   owed, handed again at its stream's next event or the next start
//!   ([`Since`]). Drives over one store run at once, each taking the turn
//!   of a subscription on a stream ([`Turns`], [`Hub::turning`]) where it
//!   reads the mark it hands from. There is no driven hub over a broker.
//! - **A purged stream** is no special case: its tombstone
//!   ([`angzarr_ports::tombstone`]) is an event delivered at its sequence, a
//!   projector's reset and nothing a policy is called for.
//!
//! **Two layers.** [`Bus`] is the application's interface. Under it, a
//! [`Transport`] carries each subscription's deliveries (a broker, the
//! coordinator's message bus, or the event store itself,
//! [`StoreTransport`]) and takes back each one's settlement: every delivery
//! carries a token, its stream, sequence, attempt and [`OrderingKey`], and
//! the event or a reference to it, and is settled handled, held or
//! dead-lettered, never dropped. [`Hub`] is the one generic bus over any
//! transport, the coordinator's role whether in process or distributed:
//! positions, dedup by the mark, order and gaps recovered through a
//! [`Recover`] (the event store's, [`StoreRead`], unless the transport
//! re-sends): a stream is caught up from it when an event of it arrives
//! (the feed is opened at [`Start::Now`]; decision 14.166), or when an
//! operator triggers it ([`Standing::catch_up`]), never at a serve's
//! start; references resolved through a [`Resolve`], attempts and the
//! [`RetryPolicy`] (each delay jittered either side by
//! [`angzarr_ports::jitter::jittered`], from the host's randomness), its
//! own retries ([`Patience`]), credit, and the stop and drain of a serve; its
//! handlers are reached through a [`Dispatch`]. A transport is assembled from shared components: the
//! [`CreditGate`], [`Delayed`] for held deliveries, and the recovery and
//! resolution above.
//!
//! **Components on tasks.** [`component`] runs one component on tasks of its
//! own, on the host's [`Spawn`](angzarr_ports::Spawn), reached by the streams
//! written and by calls through a [`LocalClient`](component::LocalClient).
//! [`Hub`] and [`Bus`] do not run on it; [`event_hub`] does, and it is there
//! for the aggregates.
//!
//! **The hub of handlers on tasks.** [`event_hub`] decides what one event
//! handler gets, in what order, and what waits: told by the store's commits
//! and by any [`Feed`](event_hub::Feed), it reads each stream from the
//! handler's position, holds and marks one that fails, and answers a feed's
//! message once nothing of it can be lost.
//!
//! The handler types are the implementation's ([`Bus::Projector`],
//! [`Bus::Policy`]): angzarr-router's `ProjectorHandler` and
//! `PolicyComponent` depend on this workspace, so nothing here names them.
//!
//! # Features
//!
//! - `contract`: the conformance suite, [`contract`] and
//!   [`bus_contract!`](crate::bus_contract) for a bus,
//!   [`contract::transport`] and
//!   [`transport_contract!`](crate::transport_contract) for a transport, and
//!   [`contract::reference`], the suites' reference run, whose live feed is
//!   any transport's (it takes angzarr-ports' in-memory and faulty stores,
//!   prost-types and tokio's timer).

pub mod component;
pub mod event_hub;

mod credit;
mod decode;
mod hub;
mod lost;
mod positions;
mod pump;
mod recovery;
mod retry;
mod served;
mod standing;
mod stop;
mod store;
mod subscription;
mod transport;
mod turns;

#[cfg(feature = "contract")]
pub mod contract;

use std::future::Future;

pub use credit::CreditGate;
pub use decode::DecodeOnce;
pub use hub::{Admitted, Answer, CursorKeep, Dispatch, Fault, Hub, Item, Since, MISSING};
pub use lost::Lost;
pub use positions::{DurablePositions, MemoryPositions, Positions};
pub use pump::Pumped;
pub use recovery::{Pages, Recover, Recovered, Resolve, StorePages, StoreRead};
pub use retry::{Delayed, Patience, RetryPolicy};
pub use served::{Anomalous, Anomaly, Failed, Outcome, Report, Unstarted};
pub use standing::{Filled, Standing};
pub use stop::{stop, Fired, Stop, StopHandle};
pub use store::{ChangeSource, Following, StoreFeed, StoreToken, StoreTransport};
pub use subscription::{Credit, Handler, Scope, Subscription};
pub use transport::{
    Body, Delivery, Feed, Opening, OrderingKey, Publish, PullTransport, Settle, Sink, Start,
    Transport,
};
pub use turns::{Turn, Turns};

/// The host's time, which the bus waits on and draws its jitter from, and
/// the backoff curve its retry policy and patience wait on.
pub use angzarr_ports::{Backoff, Time};
// The page a bus carries, and the codec a byte transport turns it into
// bytes and back with: a transport's crate names them here.
pub use angzarr_ports::{Codec, CodecError, Message, Opaque, Page, PageBody};
/// The ports' bounds that differ by target, as the bus uses them.
pub use angzarr_ports::{MaybeSend, MaybeSync};
/// The wire types, as the bus names them.
pub use angzarr_proto;
/// The diagnostic crate a failure's cause is, as the bus uses it.
pub use coded_diagnostic;

/// This crate's en-US messages, its name first: what an edge's catalog
/// embeds to render its diagnostics.
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

/// A bus: subscriptions served from a stream store. See the crate.
pub trait Bus {
    /// What a projector subscription is served by: a sink.
    type Projector;
    /// What a policy subscription is served by: a policy, whose outputs
    /// the bus routes.
    type Policy;
    /// Why a subscription is refused: a name another subscription on the
    /// bus has (the name keys its positions and, for a policy, its
    /// outputs' ids), or a handler the bus cannot serve.
    type Refused: coded_diagnostic::Diagnostic;
    /// Why serving stopped: what the bus cannot go on after, which is a
    /// subscription that cannot be opened (a policy's pending outputs that
    /// cannot be relayed), a transport that fails, or a store lost for good
    /// ([`Lost::is_lost`], decision 14.164): never retried in place nor
    /// dead-lettered for, it ends the serve at once, the delivery that met
    /// it unsettled, to be handed again by the serve after the restart. A
    /// store that fails otherwise inside a delivery is not one: the bus
    /// retries it in place, and past its patience lets the delivery go held
    /// and reports it ([`Failed`]).
    type Error: coded_diagnostic::Diagnostic + Lost;

    /// Serve `subscription` too, from the next [`Bus::serve`] on.
    fn subscribe(
        &mut self,
        subscription: Subscription<Self::Projector, Self::Policy>,
    ) -> Result<(), Self::Refused>;

    /// Serve every subscription until `stop` fires, then drain: take no new
    /// delivery, settle what is in flight (each position recorded before
    /// its delivery is settled), close the transports, and return. What
    /// was served is what `report` was told. A serve has no other end but an error the bus cannot hold,
    /// which ends it at once with nothing drained. Dropping the future is a
    /// crash, not a stop: the next serve hands again what the stored
    /// positions do not cover.
    ///
    /// `report` is called as each delivery settles (not batched, and never
    /// at an "idle" moment: no broker has one), one call at a time, from
    /// whichever task settled it. It may fire the [`StopHandle`] of `stop`
    /// (a test's ready-made one: `contract::drain_to_heads`).
    fn serve(
        &mut self,
        stop: Stop,
        report: impl FnMut(&Report<'_>) + MaybeSend,
    ) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend;
}
