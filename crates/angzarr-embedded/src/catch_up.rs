//! The triggered catch-up, in process (angzarr-project's
//! `docs/design/readiness-admin.md` §6; decision 14.166):
//! ReadinessAdminService's CatchUp as this runtime answers it for the event
//! handlers its registry runs, an internal API its host calls in process
//! (decision 14.167). It answers the service's own messages
//! (`StreamCatchUp`) and takes its request's scope (`CatchUpRequest.scope`),
//! the local fast path standing in for the RPC.
//!
//! It never runs on its own. An event handler catches a stream up when an
//! event of it arrives: the stream is read from the handler's position
//! before the new event is handed. A start hands it what was saved for it
//! and it has not had, such as what a crash left. This one is for a stream
//! that neither reaches: a handler added over existing history, an import, a
//! suspension lifted with no start since.
//!
//! [`Kernel::catch_up`] hands one named stream, or every stream the handler
//! is behind on as the call starts, from the handler's position, through the
//! running handler ([`EventHandlers`](crate::EventHandlers)), as an arriving
//! event's catch-up hands it: the same steps, positions, dead letters and
//! retries. A handler that is not running is answered
//! [`CatchUpError::ComponentNotFound`]. It answers a [`CatchUp`], which gives
//! each stream's end as it comes ([`CatchUp::next`]): [`CatchUpOutcome::CaughtUp`]
//! at the head read as the stream began (or past it), [`CatchUpOutcome::Level`]
//! when nothing was owed, [`CatchUpOutcome::Failed`] at an event that failed,
//! [`CatchUpOutcome::Suspended`] where the handler is, [`CatchUpOutcome::Away`]
//! before an event whose own need is away, such as the target of its message, with why
//! ([`StreamCatchUp::reason`]); and the
//! next stream goes on. Where what every event of the handler needs is away, its
//! store or its logic, the call fails ([`CatchUpError::Away`]), and what is done
//! stays done. A stream that waits for something away is tried at once, once, and
//! goes on if that is back.
//!
//! [`Kernel::catch_up`] itself hands nothing: a stream is caught up while
//! [`CatchUp::next`] is awaited.
//!
//! It asks for one event at a time, so a caller that leaves, dropping the
//! [`CatchUp`], ends the call after the event in hand. It is an operator's act:
//! one line of the log says what it came to (`crate::log::ACTS`).

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::ops::Deref;

use angzarr_bus::event_hub::{StreamKey, Turned};
use angzarr_ports::{DeadLetterStore, EventRead, Processed, StreamRef};
use angzarr_proto::unreachable::Logic;
use angzarr_proto::v1::{reason_args as args, AngzarrReason, ComponentKind, Sequence};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::{CatchUpBehind, CatchUpOutcome, StreamCatchUp};
use angzarr_router::error::{Code, CodedError};
use coded_diagnostic::{Arg, Diagnostic};

use super::*;
use crate::dead_letters::{every, Kept};
use crate::error::cover_text;
use crate::event_handlers::Runs;
use crate::sources::Sources;
use angzarr_ports::trace::Untraced;

/// Why a catch-up was refused, under the spec's keys
/// (readiness-admin.md §1).
#[derive(Clone, PartialEq, Debug)]
pub enum CatchUpError {
    /// A component the runtime does not run: NOT_FOUND
    /// `ANGZARR_REASON_COMPONENT_NOT_FOUND`.
    ComponentNotFound { component: String },
    /// A component that receives no events, an aggregate:
    /// FAILED_PRECONDITION `ANGZARR_REASON_COMPONENT_NOT_EVENT_HANDLER`.
    NotEventHandler { component: String },
    /// An aggregate the handler does not read: FAILED_PRECONDITION
    /// `ANGZARR_REASON_CATCH_UP_SCOPE_UNREAD`.
    ScopeUnread {
        component: String,
        aggregate: String,
    },
    /// A request field missing or malformed (`field`, its name):
    /// INVALID_ARGUMENT `ANGZARR_REASON_CATCH_UP_REQUEST_INVALID`.
    RequestInvalid { field: &'static str },
    /// The store failed the call, its error the `cause`, answered under
    /// the key the cause's class has on every call: a store lost for good
    /// UNAVAILABLE `ANGZARR_REASON_STORE_LOST`, a damaged one DATA_LOSS
    /// `ANGZARR_REASON_STORE_DAMAGED`, any other UNAVAILABLE
    /// `ANGZARR_REASON_STORE_UNAVAILABLE`.
    StoreUnavailable { cause: StoreError },
    /// What every event of the handler needs is away, for this, or its process stops
    /// (`ANGZARR_REASON_COMPONENT_STOPPED`): that error's own key, args and
    /// status.
    Away(CodedError),
}

impl CatchUpError {
    /// The status the spec answers it under (readiness-admin.md §1), for
    /// a host serving the call over the wire.
    pub fn status(&self) -> Code {
        match self {
            CatchUpError::ComponentNotFound { .. } => Code::NotFound,
            CatchUpError::NotEventHandler { .. } | CatchUpError::ScopeUnread { .. } => {
                Code::FailedPrecondition
            }
            CatchUpError::RequestInvalid { .. } => Code::InvalidArgument,
            CatchUpError::StoreUnavailable { cause }
                if matches!(cause.first(), StoreError::Damaged { .. }) =>
            {
                Code::DataLoss
            }
            CatchUpError::StoreUnavailable { .. } => Code::Unavailable,
            CatchUpError::Away(error) => error.code,
        }
    }
}

impl fmt::Display for CatchUpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for CatchUpError {}

impl Diagnostic for CatchUpError {
    fn code(&self) -> &str {
        let reason = match self {
            CatchUpError::ComponentNotFound { .. } => AngzarrReason::ComponentNotFound,
            CatchUpError::NotEventHandler { .. } => AngzarrReason::ComponentNotEventHandler,
            CatchUpError::ScopeUnread { .. } => AngzarrReason::CatchUpScopeUnread,
            CatchUpError::RequestInvalid { .. } => AngzarrReason::CatchUpRequestInvalid,
            CatchUpError::StoreUnavailable { cause } => match cause.first() {
                StoreError::Lost { .. } => AngzarrReason::StoreLost,
                StoreError::Damaged { .. } => AngzarrReason::StoreDamaged,
                StoreError::FormatChanged => AngzarrReason::StoreFormatChanged,
                _ => AngzarrReason::StoreUnavailable,
            },
            CatchUpError::Away(error) => return &error.key,
        };
        reason.as_str_name()
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            CatchUpError::ComponentNotFound { component } => {
                vec![(args::COMPONENT, component.as_str().into())]
            }
            CatchUpError::NotEventHandler { component } => vec![
                (args::COMPONENT, component.as_str().into()),
                (
                    args::COMPONENT_KIND,
                    ComponentKind::Aggregate.as_str_name().into(),
                ),
            ],
            CatchUpError::ScopeUnread {
                component,
                aggregate,
            } => vec![
                (args::COMPONENT, component.as_str().into()),
                (args::AGGREGATE, aggregate.as_str().into()),
            ],
            CatchUpError::RequestInvalid { field } => vec![(args::FIELD, (*field).into())],
            CatchUpError::StoreUnavailable {
                cause: StoreError::FormatChanged,
            } => Vec::new(),
            CatchUpError::StoreUnavailable { cause } => vec![(args::CAUSE, Arg::nested(cause))],
            CatchUpError::Away(error) => (error.args.iter())
                .map(|(name, value)| (name.as_str(), value.as_str().into()))
                .collect(),
        }
    }
}

/// Each [`CatchUpError`] variant, for the catalog parity test.
pub(crate) fn catch_up_samples() -> Vec<CatchUpError> {
    vec![
        CatchUpError::ComponentNotFound {
            component: "shipping".to_string(),
        },
        CatchUpError::NotEventHandler {
            component: "order".to_string(),
        },
        CatchUpError::ScopeUnread {
            component: "order-summary".to_string(),
            aggregate: "payment".to_string(),
        },
        CatchUpError::RequestInvalid {
            field: "stream.root",
        },
        CatchUpError::StoreUnavailable {
            cause: StoreError::DeleteNotEnabled,
        },
        CatchUpError::Away(stopped("order-summary")),
    ]
}

/// The runtime stops, and with it `component`.
pub(crate) fn stopped(component: &str) -> CodedError {
    CodedError::spec(
        AngzarrReason::ComponentStopped,
        Logic::Component(component).args(),
    )
}

/// The store's failure, as the call answers it.
fn unavailable(cause: StoreError) -> CatchUpError {
    CatchUpError::StoreUnavailable { cause }
}

/// A stream as positions and listings tell streams apart.
type Key = (String, Vec<u8>, Option<String>);

fn key(cover: &Cover) -> Key {
    let root = cover.root.as_ref().map(|root| root.value.to_vec());
    (
        cover.aggregate.clone(),
        root.unwrap_or_default(),
        cover.edition.clone(),
    )
}

/// Each stream that `store` has something of `handler`'s on, and the handler's position
/// there: 0 where it has none but a dead letter, as after a failure at the first event.
async fn known(
    store: &(impl Processed + DeadLetterStore),
    handler: &str,
) -> Result<BTreeMap<Key, (Cover, u64)>, StoreError> {
    let processed = store.processed(handler).await?.into_iter();
    let mut known: BTreeMap<_, _> = processed.map(|one| (key(&one.0), one)).collect();
    for kept in [Kept::Resting, Kept::GivenAgain] {
        for letter in every(store, kept, (Some(handler), None)).await? {
            let on = letter.stream;
            known.entry(key(&on)).or_insert((on, 0));
        }
    }
    Ok(known)
}

impl Kernel {
    /// The streams of `component`'s sources (only `aggregate`'s, when named)
    /// whose head is past its position, in the store's order: a deleted one
    /// too, for the handler is owed the mark that the delete left. A source elsewhere
    /// lists no deleted stream, so what `store` itself has of the handler's is asked
    /// after as well ([`known`]). Reads that once, and of each stream no more than says
    /// where it ends.
    async fn behind<S: EventRead + Processed + DeadLetterStore>(
        &self,
        store: &S,
        component: &str,
        aggregate: Option<&str>,
    ) -> Result<Vec<Cover>, CatchUpError> {
        let sources = self.sources_read(component, aggregate)?;
        let mut known = known(store, component).await.map_err(unavailable)?;
        let mut behind = Vec::new();
        let events = Sources::new(store, self);
        for source in &sources {
            let listed = EventRead::covers(&events, source).await;
            let mut streams = Vec::new();
            for cover in listed.map_err(unavailable)? {
                let at = known.remove(&key(&cover)).map_or(0, |(_, at)| at);
                streams.push((cover, at));
            }
            let unlisted = known
                .values()
                .filter(|(cover, _)| cover.aggregate == *source);
            streams.extend(unlisted.cloned());
            for (cover, at) in streams {
                let stream = StreamRef::try_from(&cover).map_err(unavailable)?;
                if events.goes_past(stream, at).await.map_err(unavailable)? {
                    behind.push(cover);
                }
            }
        }
        Ok(behind)
    }

    /// CatchUp: `component` handed `scope`'s streams in `store`, each from its
    /// position to its head, in turn (see the module). Every refusal is
    /// answered here, before anything is handed.
    ///
    /// `scope` is one stream ([`Scope::Stream`]) or every stream that it is
    /// behind on ([`Scope::Behind`]); the type is at
    /// [`angzarr_proto_transport_distributed::v1::catch_up_request`](crate::angzarr_proto_transport_distributed::v1::catch_up_request).
    /// `None`, which a request without one brings, is refused
    /// ([`CatchUpError::RequestInvalid`]).
    pub async fn catch_up<P>(
        &self,
        store: P,
        component: &str,
        scope: impl Into<Option<Scope>>,
    ) -> Result<CatchUp<P>, CatchUpError>
    where
        P: Deref,
        P::Target: Store + Processed + DeadLetterStore + Sized,
    {
        let scope = scope.into();
        let mut act = log::Act::asked(
            &**self.settings().traced_by(),
            log::CATCH_UP,
            asked_for(component, scope.as_ref()),
        );
        let whole = matches!(scope, Some(Scope::Behind(_)));
        match self.streams_of(&*store, component, scope).await {
            Ok(streams) => {
                act.of(streams.len());
                Ok(CatchUp {
                    kernel: self.clone(),
                    store,
                    component: component.to_string(),
                    total: streams.len() as u64,
                    streams: streams.into(),
                    apart: whole,
                    act,
                })
            }
            Err(refused) => {
                act.failed(refused.code().as_ref());
                Err(refused)
            }
        }
    }

    /// The streams `scope` names, or that `component` is behind on. A scope is
    /// asked for: with none, the call names nothing.
    async fn streams_of<S>(
        &self,
        store: &S,
        component: &str,
        scope: Option<Scope>,
    ) -> Result<Vec<Cover>, CatchUpError>
    where
        S: EventRead + Processed + DeadLetterStore,
    {
        self.handler_named(component)?;
        match scope.ok_or(CatchUpError::RequestInvalid { field: "scope" })? {
            Scope::Stream(cover) => {
                valid_stream(&cover)?;
                self.sources_read(component, Some(&cover.aggregate))?;
                Ok(vec![cover])
            }
            Scope::Behind(CatchUpBehind { aggregate }) => {
                self.behind(store, component, aggregate.as_deref()).await
            }
        }
    }

    /// Refused unless the registry runs an event handler as `component`.
    pub(crate) fn handler_named(&self, component: &str) -> Result<(), CatchUpError> {
        if component.is_empty() {
            return Err(CatchUpError::RequestInvalid { field: "component" });
        }
        let named = || component.to_string();
        match self.registry().kind_of(component) {
            // An ingester reads no aggregate: nothing is ever behind for it.
            Some(
                ComponentKind::Projector
                | ComponentKind::Policy
                | ComponentKind::Reactor
                | ComponentKind::Ingester,
            ) => Ok(()),
            Some(ComponentKind::Aggregate) => {
                Err(CatchUpError::NotEventHandler { component: named() })
            }
            _ => Err(CatchUpError::ComponentNotFound { component: named() }),
        }
    }

    /// The source aggregates `component` reads, only `aggregate` when
    /// named; refused for one it does not read.
    pub(crate) fn sources_read(
        &self,
        component: &str,
        aggregate: Option<&str>,
    ) -> Result<Vec<String>, CatchUpError> {
        let sources = self.registry().sources_of(component);
        let Some(aggregate) = aggregate else {
            return Ok(sources);
        };
        match sources.iter().any(|source| source == aggregate) {
            true => Ok(vec![aggregate.to_string()]),
            false => Err(CatchUpError::ScopeUnread {
                component: component.to_string(),
                aggregate: aggregate.to_string(),
            }),
        }
    }
}

/// How a turn of a handler ended, for an operator's call of one event.
///
/// # Errors
///
/// What the handler needs is away: no event's failure.
pub(crate) fn ended(turned: Turned) -> Result<Turned, CodedError> {
    match turned {
        Turned::Away(error) | Turned::NeedAway(error) => Err(error),
        turned => Ok(turned),
    }
}

/// A catch-up asked for ([`Kernel::catch_up`]), stream by stream. No task runs
/// it: a stream is caught up while [`CatchUp::next`] is polled. Dropped, it ends
/// after the event in hand, and what was handed stays handled.
#[must_use = "a stream is caught up only while `next` is polled"]
pub struct CatchUp<P> {
    kernel: Kernel,
    store: P,
    component: String,
    /// What is left, the first the one in hand.
    streams: VecDeque<Cover>,
    total: u64,
    /// Each stream in a trace of its own: of everything that the handler is behind on,
    /// one trace would be larger than a tracing system takes.
    apart: bool,
    act: log::Act,
}

impl<P> CatchUp<P>
where
    P: Deref,
    P::Target: Store + Processed + Sized,
{
    /// The next stream's end, once it has ended; none, once each has. An error
    /// is the call's, and ends it.
    pub async fn next(&mut self) -> Option<Result<StreamCatchUp, CatchUpError>> {
        let Some(cover) = self.streams.front().cloned() else {
            self.act.end();
            return None;
        };
        let step = self.step(&cover);
        let answer = self.caught_up_on(cover).instrument(step).await;
        self.streams.pop_front();
        match &answer {
            Ok(one) => self.act.one(word(one.outcome())),
            Err(error) => {
                self.act.failed(error.code().as_ref());
                self.streams.clear();
            }
        }
        Some(answer)
    }

    /// The step that `cover`'s events are handled under: the request's; or, where the
    /// streams are apart, one of the stream's own, linked to the request's.
    fn step(&self, cover: &Cover) -> Span {
        let request = self.act.step();
        if !self.apart {
            return request;
        }
        let traces = &**self.kernel.settings().traced_by();
        let asked = request.in_scope(|| traces.present());
        let of = (&*self.component, cover);
        trace_steps::apart(traces, log::CATCH_UP, of, asked.as_ref())
    }

    /// The handler caught up on `cover`'s stream, to the head it has now: how
    /// it ended.
    async fn caught_up_on(&self, cover: Cover) -> Result<StreamCatchUp, CatchUpError> {
        let mut port = self.kernel.port(&*self.store);
        let name = &self.component;
        let from = port.position(name, &cover).await.map_err(unavailable)?;
        let events = Sources::new(&*self.store, &self.kernel);
        let head = StreamRef::try_from(&cover).map_err(unavailable)?;
        let head = events.end(head, from).await.map_err(unavailable)?;
        let Some(runs) = self.kernel.memory().on_tasks(name) else {
            // The registry has it, or the call was refused.
            return Err(CatchUpError::Away(stopped(name)));
        };
        let stream = StreamKey::try_from(&cover).map_err(unavailable)?;
        let turned = self.handed(&*runs, &stream, (from, head)).await?;
        let position = port.position(name, &cover).await.map_err(unavailable)?;
        let outcome = match &turned {
            None => CatchUpOutcome::Level,
            // All of them older than its start time: nothing was owed.
            Some(Turned::To { .. }) if position == from => CatchUpOutcome::Level,
            Some(_) if position >= head => CatchUpOutcome::CaughtUp,
            Some(Turned::Paused) => CatchUpOutcome::Suspended,
            Some(Turned::NeedAway(_)) => CatchUpOutcome::Away,
            Some(_) => CatchUpOutcome::Failed,
        };
        let reason = match (outcome, &turned) {
            (CatchUpOutcome::Away, Some(Turned::NeedAway(why))) => Some(why.diagnostic()),
            _ => None,
        };
        Ok(StreamCatchUp {
            cover: Some(cover),
            from_position: (from > 0).then(|| Sequence::at(from)),
            position: Some(Sequence::at(position)),
            outcome: outcome.into(),
            dead_lettered: matches!(turned, Some(Turned::Stopped(_))).into(),
            done: self.total + 1 - self.streams.len() as u64,
            total: self.total,
            reason,
        })
    }

    /// The running handler `runs` asked for `stream`'s events from `from` on,
    /// below `head`, one at a time, and no more: its turns on the stream are the
    /// ones an event of it brings, so it is handed nothing beside them. How the
    /// last turn ended; none, there was none to hand.
    async fn handed(
        &self,
        runs: &dyn Runs,
        stream: &StreamKey,
        (from, head): (u64, u64),
    ) -> Result<Option<Turned>, CatchUpError> {
        let (mut at, mut last) = (from, None);
        while at < head {
            let Some(asked) = runs.backfill(stream, at) else {
                return Err(CatchUpError::Away(stopped(&self.component)));
            };
            let turned = asked.await.map_err(CatchUpError::Away)?.turned;
            let next = match turned {
                Turned::To { next } => next,
                Turned::Away(error) => return Err(CatchUpError::Away(error)),
                turned => return Ok(Some(turned)),
            };
            (at, last) = (next, Some(Turned::To { next }));
        }
        Ok(last)
    }
}

/// What the log calls `outcome`.
fn word(outcome: CatchUpOutcome) -> &'static str {
    match outcome {
        CatchUpOutcome::Unspecified => "unspecified",
        CatchUpOutcome::CaughtUp => "caught_up",
        CatchUpOutcome::Level => "level",
        CatchUpOutcome::Failed => "failed",
        CatchUpOutcome::Suspended => "suspended",
        CatchUpOutcome::Away => "away",
    }
}

/// What the log says a catch-up of `component` on `scope` was asked for.
fn asked_for(component: &str, scope: Option<&Scope>) -> String {
    match scope {
        None => format!("{component} on nothing named"),
        Some(Scope::Stream(cover)) => format!("{component} on {}", cover_text(cover)),
        Some(Scope::Behind(CatchUpBehind { aggregate: None })) => {
            format!("{component} on every stream behind")
        }
        Some(Scope::Behind(CatchUpBehind {
            aggregate: Some(aggregate),
        })) => format!("{component} on every stream of {aggregate} behind"),
    }
}

/// A catch-up refused before a kernel was asked, `cause` the store's that could
/// not be opened: logged as every act is.
pub fn catch_up_unopened(
    component: &str,
    scope: Option<&Scope>,
    cause: StoreError,
) -> CatchUpError {
    let refused = unavailable(cause);
    log::Act::asked(&Untraced, log::CATCH_UP, asked_for(component, scope))
        .failed(refused.code().as_ref());
    refused
}

/// A named stream's cover checked: an aggregate, a root of 16 bytes, and no
/// edition ([`Cover::unknown_edition`]).
pub(crate) fn valid_stream(cover: &Cover) -> Result<(), CatchUpError> {
    if cover.aggregate.is_empty() {
        return Err(CatchUpError::RequestInvalid {
            field: "stream.aggregate",
        });
    }
    if cover.root.as_ref().map(|root| root.value.len()) != Some(16) {
        return Err(CatchUpError::RequestInvalid {
            field: "stream.root",
        });
    }
    match cover.unknown_edition() {
        Some(_) => Err(CatchUpError::RequestInvalid {
            field: "stream.edition",
        }),
        None => Ok(()),
    }
}

#[cfg(test)]
#[path = "catch_up.test.rs"]
mod tests;
