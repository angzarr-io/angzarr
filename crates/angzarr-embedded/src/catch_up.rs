//! The behind diagnostic and the triggered catch-up, in process
//! (angzarr-project's `docs/design/readiness-admin.md` §5 and §6; decision
//! 14.166): ReadinessAdminService's ListBehindStreams and CatchUp as this
//! runtime answers them for the event handlers its registry runs and those
//! a bus serves, an internal API its host calls in process (decision
//! 14.167). Each answers the service's own messages (`BehindStream`,
//! `StreamCatchUp`) and takes its request's scope (`CatchUpRequest.scope`),
//! the local fast path standing in for the RPC.
//!
//! Neither runs on its own. An event handler catches a stream up when an
//! event of it arrives: the bus that feeds it (decision 14.171) reads the
//! stream from the handler's position before it hands the new event. These two are for
//! inspection, and for a stream no new event arrives on: work a crash left
//! owed, a lost publish, a handler added over existing history.
//!
//! - **The diagnostic** ([`Kernel::behind_streams`]) lists each source
//!   aggregate's streams with their heads ([`ListStreams`], answered
//!   without reading an event) and the handler's positions
//!   ([`Processed`], one read), and answers each stream whose head is past
//!   the position. Its cost is per stream, never per event.
//! - **The catch-up** ([`Kernel::catch_up`]) hands one named stream, or
//!   every stream the diagnostic finds behind as it starts, from the
//!   handler's position, through the bus, as an arriving event's
//!   catch-up hands it: the same steps, positions, dead letters, retries
//!   and failure setting. A handler of the registry no served bus runs is
//!   handed it by a bus driven for the call with a served bus's semantics. A stream
//!   ends [`CatchUpOutcome::CaughtUp`] at its head (or past it),
//!   [`CatchUpOutcome::Level`] when nothing was owed,
//!   [`CatchUpOutcome::Held`] at a failure that holds its position (the
//!   next stream goes on), or [`CatchUpOutcome::Halted`] when the handler
//!   is halted, which ends the call. This runtime keeps no operator
//!   suspension (decision 14.163 is unbound here, the conformance tag
//!   `unbound_suspension`), so it never answers SUSPENDED.
//! - **From the start** ([`Kernel::catch_up_from_start`]; decision 14.172,
//!   for owner review): a projector that keeps its own position is told
//!   to clear the scope (`ProjectorService.Clear`), then caught up from
//!   sequence 0; any other handler is refused, its positions never moving
//!   back.
//! - **A handler a bus serves** (one the registry does not hold, a bus's
//!   subscription) is caught up through its bus
//!   ([`angzarr_bus::Standing::catch_up`]): the serve that runs it hands
//!   the stream through the stream's lane, as an arriving event's fill
//!   does, and answers once it settled; asked while no serve runs it, it
//!   waits for the next. Its sources are its subscription's scope. Once a
//!   serve of the bus has ended on a store lost for good, none runs again
//!   (decision 14.164): the catch-up is answered
//!   [`CatchUpError::StoreLost`] at once, never left waiting; one waiting
//!   on a bus dropped is answered [`CatchUpError::ComponentNotFound`] at
//!   once, as one asked after the drop is.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use angzarr_bus::event_hub::{StreamKey, Turned};
use angzarr_ports::{Changes, FeedCursors, ListStreams, Processed};
use angzarr_proto::v1::{reason_args as args, AngzarrReason, ComponentKind, Sequence};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::{
    BehindStream, CatchUpBehind, CatchUpOutcome, StreamCatchUp,
};
use angzarr_router::error::Code;
use coded_diagnostic::{Arg, Diagnostic};

use super::*;

/// Why a diagnostic or a catch-up was refused, under the spec's keys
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
    /// The store was lost for good under the bus that serves the handler,
    /// whose serve ended on it and never runs again until the runtime is
    /// restarted (decision 14.164): UNAVAILABLE
    /// `ANGZARR_REASON_STORE_LOST`, the loss the `cause`.
    StoreLost { cause: coded_diagnostic::Report },
    /// A projector that keeps its own position (decision 14.172) did not
    /// say where it is: UNAVAILABLE
    /// `ANGZARR_REASON_PROJECTOR_POSITION_UNANSWERED`, its own failure the
    /// `cause`. Nothing was handed.
    PositionUnanswered {
        component: String,
        cause: coded_diagnostic::Report,
    },
    /// A projector declared to keep its own position has no such call: its
    /// bug, INTERNAL `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR`, the call
    /// named in the `cause`. Nothing was handed, and no retry mends it.
    PositionCallMissing { cause: coded_diagnostic::Report },
    /// The handler `component` waited for did not come to the end of
    /// `stream` ([`EventHandlers::caught_up`](crate::EventHandlers::caught_up)):
    /// it is held there, or parked or halted, for the `cause`.
    /// FAILED_PRECONDITION.
    Stuck {
        component: String,
        stream: Box<Cover>,
        cause: coded_diagnostic::Report,
    },
}

impl CatchUpError {
    /// The status the spec answers it under (readiness-admin.md §1), for
    /// a host serving the call over the wire.
    pub fn status(&self) -> Code {
        match self {
            CatchUpError::ComponentNotFound { .. } => Code::NotFound,
            CatchUpError::NotEventHandler { .. }
            | CatchUpError::ScopeUnread { .. }
            | CatchUpError::Stuck { .. } => Code::FailedPrecondition,
            CatchUpError::RequestInvalid { .. } => Code::InvalidArgument,
            CatchUpError::StoreUnavailable { cause }
                if matches!(cause.first(), StoreError::Damaged { .. }) =>
            {
                Code::DataLoss
            }
            CatchUpError::StoreUnavailable { .. }
            | CatchUpError::StoreLost { .. }
            | CatchUpError::PositionUnanswered { .. } => Code::Unavailable,
            CatchUpError::PositionCallMissing { .. } => Code::Internal,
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
                _ => AngzarrReason::StoreUnavailable,
            },
            CatchUpError::StoreLost { .. } => AngzarrReason::StoreLost,
            CatchUpError::PositionUnanswered { .. } => AngzarrReason::ProjectorPositionUnanswered,
            CatchUpError::PositionCallMissing { .. } => AngzarrReason::UnhandledHandlerError,
            CatchUpError::Stuck { .. } => return coded_diagnostic::code!("handler-not-caught-up"),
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
            CatchUpError::StoreUnavailable { cause } => vec![(args::CAUSE, Arg::nested(cause))],
            CatchUpError::StoreLost { cause } => vec![(args::CAUSE, Arg::nested(cause))],
            CatchUpError::PositionCallMissing { cause } => vec![(args::CAUSE, Arg::nested(cause))],
            CatchUpError::Stuck {
                component,
                stream,
                cause,
            } => vec![
                (args::COMPONENT, component.as_str().into()),
                (args::STREAM, crate::error::cover_text(stream).into()),
                (args::CAUSE, Arg::nested(cause)),
            ],
            CatchUpError::PositionUnanswered { component, cause } => vec![
                (args::COMPONENT, component.as_str().into()),
                (args::CAUSE, Arg::nested(cause)),
            ],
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
            cause: StoreError::PurgeNotEnabled,
        },
        CatchUpError::StoreLost {
            cause: coded_diagnostic::Report::of(&StoreError::Lost {
                cause: angzarr_ports::Cause::new(
                    "angzarr-store-sqlite-unavailable",
                    [
                        ("errno", angzarr_ports::Arg::Uint(10)),
                        (
                            "ext_err_txt",
                            angzarr_ports::Arg::Str("disk I/O error".to_string()),
                        ),
                    ],
                ),
            }),
        },
        CatchUpError::PositionUnanswered {
            component: "order-summary".to_string(),
            cause: coded_diagnostic::Report::of(&crate::kept::PositionsUnlisted {
                code: "order-summary-db-closed".to_string(),
            }),
        },
        CatchUpError::PositionCallMissing {
            cause: coded_diagnostic::Report::of(&crate::kept::PositionCallMissing {
                call: angzarr_router::cpb::projector_service_calls::CLEAR.to_string(),
            }),
        },
        CatchUpError::Stuck {
            component: "order-summary".to_string(),
            stream: Box::new(crate::sample_stream()),
            cause: coded_diagnostic::Report::of(&StoreError::PurgeNotEnabled),
        },
    ]
}

/// A self-positioned projector's silence, as the call answers it: `error`
/// is [`KernelError::PositionUnanswered`], its projector and cause kept, or
/// the bug of one without the call ([`crate::kept::silent`]).
fn unanswered(error: KernelError) -> CatchUpError {
    if let KernelError::Router(bug) = &error {
        if let Some(cause) = crate::kept::call_missing(bug) {
            return CatchUpError::PositionCallMissing {
                cause: coded_diagnostic::Report::of(&cause),
            };
        }
    }
    let component = match &error {
        KernelError::PositionUnanswered { projector, .. } => projector.clone(),
        _ => String::new(),
    };
    let cause = match error {
        KernelError::PositionUnanswered { cause, .. } => cause,
        other => coded_diagnostic::Report::of(&other),
    };
    CatchUpError::PositionUnanswered { component, cause }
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

/// The event handler a call names: the registry's, or a bus's.
#[derive(Clone)]
pub(super) enum Handler<'r> {
    Projector(&'r ProjectorEntry),
    /// A policy or a process manager: its steps run as a chain's.
    Stepped,
    /// A subscription a bus serves, caught up through its standing.
    Served(angzarr_bus::Standing),
}

impl Handler<'_> {
    /// The keeper of a projector that keeps its own position (decision
    /// 14.172); none for any other handler.
    fn keeper(&self) -> Option<&dyn angzarr_router::cpb::ProjectorService> {
        match self {
            Handler::Projector(entry) => entry.handler.keeper(),
            Handler::Stepped | Handler::Served(_) => None,
        }
    }
}

/// The next sequence a self-positioned projector `component` is owed on
/// each of `listed`'s streams, asked of `keeper` in one batch under the
/// store's identity (decision 14.172, for owner review): one past the
/// last sequence it answers; a stream it does not answer is absent (it
/// holds none).
async fn kept_positions(
    component: &str,
    (keeper, store): (
        &dyn angzarr_router::cpb::ProjectorService,
        Option<angzarr_proto::uuid::Uuid>,
    ),
    listed: &[(Cover, u64)],
) -> Result<BTreeMap<Key, u64>, CatchUpError> {
    let request = angzarr_router::cpb::PositionsRequest {
        streams: listed.iter().map(|(cover, _)| cover.clone()).collect(),
        store: store.map(|id| crate::kept::stamp(&id)),
    };
    let answered = keeper
        .positions(&request, angzarr_router::Deadline::NONE)
        .await
        .map_err(|error| {
            let call = angzarr_router::cpb::projector_service_calls::POSITIONS;
            unanswered(crate::kept::silent(component, error, call))
        })?;
    let held = (answered.positions.into_iter())
        .filter_map(|held| Some((key(&held.stream?), held.sequence?.sequence + 1)));
    Ok(held.collect())
}

/// Where one stream's run left its handler.
struct Ran {
    from: u64,
    head: u64,
    lettered: u32,
}

impl Kernel {
    /// ListBehindStreams: each stream of `component`'s sources (only
    /// `aggregate`'s, when named) whose head is past its position, in the
    /// store's listing order. Lists the streams with their heads and reads
    /// the handler's positions once; no event is read.
    pub async fn behind_streams<S: angzarr_ports::EventStore + ListStreams + Processed>(
        &self,
        store: &S,
        component: &str,
        aggregate: Option<&str>,
    ) -> Result<Vec<BehindStream>, CatchUpError> {
        let handler = self.handler_named(component)?;
        let sources = self.sources_read(component, aggregate)?;
        let keeper = handler.keeper();
        let positions: BTreeMap<Key, u64> = match keeper {
            Some(_) => BTreeMap::new(),
            None => (store
                .processed(component)
                .await
                .map_err(unavailable)?
                .iter())
            .map(|(cover, position)| (key(cover), *position))
            .collect(),
        };
        let mut behind = Vec::new();
        for source in &sources {
            let listed = store
                .list_streams(Some(source))
                .await
                .map_err(unavailable)?;
            let positions = match keeper {
                Some(keeper) => {
                    let identity = store.identity().await.map_err(unavailable)?;
                    kept_positions(component, (keeper, identity), &listed).await?
                }
                None => positions.clone(),
            };
            for (cover, head) in listed {
                let position = positions.get(&key(&cover)).copied();
                let at = position.unwrap_or_default();
                if head > at {
                    behind.push(BehindStream {
                        cover: Some(cover),
                        position: position.map(Sequence::at),
                        next_sequence: Some(Sequence::at(head)),
                        behind: head - at,
                    });
                }
            }
        }
        Ok(behind)
    }

    /// CatchUp: `component` handed `scope`'s streams, each from its
    /// position to its head, in turn, at `sampled` (see the module). One
    /// answer per stream, in the order they ended; a stream that halts the
    /// handler is the last.
    pub async fn catch_up<S>(
        &self,
        store: &S,
        component: &str,
        scope: Scope,
        sampled: &Sampled,
    ) -> Result<Vec<StreamCatchUp>, CatchUpError>
    where
        S: Store + crate::Outbox + ListStreams + Processed + Changes + FeedCursors,
    {
        let handler = self.handler_named(component)?;
        let streams: Vec<Cover> = match scope {
            Scope::Stream(cover) => {
                valid_stream(&cover)?;
                self.sources_read(component, Some(&cover.aggregate))?;
                vec![cover]
            }
            Scope::Behind(CatchUpBehind { aggregate }) => {
                let behind = self.behind_streams(store, component, aggregate.as_deref());
                (behind.await?.into_iter())
                    .filter_map(|b| b.cover)
                    .collect()
            }
        };
        let total = streams.len() as u64;
        let mut answers = Vec::with_capacity(streams.len());
        for (done, cover) in streams.into_iter().enumerate() {
            let answer = self.caught_up_on(store, (component, handler.clone()), cover, sampled);
            let mut answer = answer.await?;
            (answer.done, answer.total) = (done as u64 + 1, total);
            let halted = answer.outcome() == CatchUpOutcome::Halted;
            answers.push(answer);
            if halted {
                break;
            }
        }
        Ok(answers)
    }

    /// CatchUp from the start (`CatchUpRequest.from_start`; decision
    /// 14.172, for owner review): a projector that keeps its own position
    /// told to clear `scope` (`ProjectorService.Clear`: the named stream;
    /// every stream of `aggregate`'s; or, behind with no aggregate, all it
    /// holds),
    /// under the store's identity, and only once it answered, caught up as
    /// [`Kernel::catch_up`] does, each stream from sequence 0. Its rebuild:
    /// angzarr never moves a position back, so a projector that ignores
    /// what it holds is told to forget it first. Refused
    /// [`CatchUpError::RequestInvalid`] (`from_start`) for any other
    /// handler, whose positions angzarr keeps and never moves back, nothing
    /// handed; a Clear that fails is [`CatchUpError::PositionUnanswered`],
    /// nothing handed.
    pub async fn catch_up_from_start<S>(
        &self,
        store: &S,
        component: &str,
        scope: Scope,
        sampled: &Sampled,
    ) -> Result<Vec<StreamCatchUp>, CatchUpError>
    where
        S: Store + crate::Outbox + ListStreams + Processed + Changes + FeedCursors,
    {
        let handler = self.handler_named(component)?;
        let Some(keeper) = handler.keeper() else {
            return Err(CatchUpError::RequestInvalid {
                field: "from_start",
            });
        };
        let (streams, all) = match &scope {
            Scope::Stream(cover) => {
                valid_stream(cover)?;
                self.sources_read(component, Some(&cover.aggregate))?;
                (vec![cover.clone()], false)
            }
            Scope::Behind(CatchUpBehind { aggregate: None }) => (Vec::new(), true),
            Scope::Behind(CatchUpBehind {
                aggregate: Some(aggregate),
            }) => {
                self.sources_read(component, Some(aggregate))?;
                let listed = store.list_streams(Some(aggregate)).await;
                let listed = listed.map_err(unavailable)?;
                (listed.into_iter().map(|(cover, _)| cover).collect(), false)
            }
        };
        let identity = store.identity().await.map_err(unavailable)?;
        let clear = angzarr_router::cpb::ClearRequest {
            streams,
            all,
            store: identity.map(|id| crate::kept::stamp(&id)),
        };
        keeper
            .clear(&clear, angzarr_router::Deadline::NONE)
            .await
            .map_err(|error| {
                let call = angzarr_router::cpb::projector_service_calls::CLEAR;
                unanswered(crate::kept::silent(component, error, call))
            })?;
        self.catch_up(store, component, scope, sampled).await
    }

    /// The event handler the registry runs as `component`, else the
    /// subscription a bus serves under that name.
    pub(super) fn handler_named(&self, component: &str) -> Result<Handler<'_>, CatchUpError> {
        if component.is_empty() {
            return Err(CatchUpError::RequestInvalid { field: "component" });
        }
        let named = || component.to_string();
        // A receiver a served bus runs is caught up by its serve.
        if let Some(standing) = self.memory().served_by(component) {
            return Ok(Handler::Served(standing));
        }
        let projector = (self.registry().projectors().iter()).find(|entry| entry.name == component);
        match (self.registry().kind_of(component), projector) {
            (Some(ComponentKind::Projector), Some(entry)) => Ok(Handler::Projector(entry)),
            (
                Some(
                    ComponentKind::Policy | ComponentKind::Reactor | ComponentKind::ProcessManager,
                ),
                _,
            ) => Ok(Handler::Stepped),
            (Some(ComponentKind::Aggregate), _) => {
                Err(CatchUpError::NotEventHandler { component: named() })
            }
            _ => match self.memory().served_by(component) {
                Some(standing) => Ok(Handler::Served(standing)),
                None => Err(CatchUpError::ComponentNotFound { component: named() }),
            },
        }
    }

    /// The source aggregates `component` reads, only `aggregate` when
    /// named; refused for one it does not read.
    fn sources_read(
        &self,
        component: &str,
        aggregate: Option<&str>,
    ) -> Result<Vec<String>, CatchUpError> {
        let mut sources = self.registry().sources_of(component);
        if sources.is_empty() {
            let served = self.memory().served_by(component);
            let read = served.and_then(|standing| standing.sources(component));
            sources = read.unwrap_or_default();
        }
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

    /// `handler` (named `name`) caught up on `cover`'s stream: its
    /// answer, numbered by the caller.
    async fn caught_up_on<S>(
        &self,
        store: &S,
        (name, handler): (&str, Handler<'_>),
        cover: Cover,
        sampled: &Sampled,
    ) -> Result<StreamCatchUp, CatchUpError>
    where
        S: Store + crate::Outbox + Processed + Changes + FeedCursors,
    {
        let letters = CallLetters::new(self.settings.dead_letters(), Some(sampled.now));
        let mut port = self.port(store, &letters);
        let from = self.handler_at(&mut port, (name, &handler), &cover).await?;
        let head = port.head(&cover).await.map_err(unavailable)?;
        let ran = Ran {
            from,
            head,
            lettered: 0,
        };
        let ran = match &handler {
            _ if self.memory().on_tasks(name).is_some() => self.told(name, &cover, ran).await,
            Handler::Projector(_) | Handler::Stepped => {
                self.driven_owed(store, name, &cover, ran).await
            }
            Handler::Served(standing) => served_owed(standing, name, &cover, ran).await,
        }?;
        let _unkept = port.write_letters(None).await;
        let position = self.handler_at(&mut port, (name, &handler), &cover).await?;
        let halted = self.halted_in(&mut port, name).await.map_err(unavailable)?;
        let outcome = match () {
            () if halted => CatchUpOutcome::Halted,
            () if ran.from >= ran.head => CatchUpOutcome::Level,
            () if position >= ran.head => CatchUpOutcome::CaughtUp,
            () => CatchUpOutcome::Held,
        };
        Ok(StreamCatchUp {
            cover: Some(cover),
            from_position: (ran.from > 0).then(|| Sequence::at(ran.from)),
            position: Some(Sequence::at(position)),
            outcome: outcome.into(),
            dead_lettered: ran.lettered,
            done: 0,
            total: 0,
        })
    }

    /// `name`, which runs on tasks of its own, told of `cover`'s stream up to
    /// the head read, and waited for: its turns on the stream are the ones an
    /// event of it brings, so it is handed nothing beside them. Its failure is
    /// in the outcome. A stream this parks was parked by one letter.
    async fn told(&self, name: &str, cover: &Cover, mut ran: Ran) -> Result<Ran, CatchUpError> {
        let stream = StreamKey::try_from(cover).map_err(unavailable)?;
        let Some(runs) = self.memory().on_tasks(name) else {
            return Ok(ran);
        };
        if ran.from >= ran.head {
            return Ok(ran);
        }
        let before = runs.is_paused(&stream).await.map_err(unavailable)?;
        let turned = runs.tell(&stream, ran.head).await;
        ran.lettered = u32::from(!before && turned == Turned::Paused);
        Ok(ran)
    }

    /// Where `handler` (named `name`) is on `cover`'s stream: its position
    /// in the store, or, for a projector keeping its own (decision 14.172),
    /// its answer.
    async fn handler_at<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        (name, handler): (&str, &Handler<'_>),
        cover: &Cover,
    ) -> Result<u64, CatchUpError> {
        match handler.keeper() {
            Some(keeper) => {
                let store = port.identity().await.map_err(unavailable)?;
                (crate::kept::next_of(name, (keeper, store), cover).await).map_err(unanswered)
            }
            None => port.position(name, cover).await.map_err(unavailable),
        }
    }

    /// `name`, a receiver of the registry no served bus runs, handed
    /// `cover`'s stream from its position up to the head read, by a bus
    /// driven for the call (decision 14.171) with a served bus's semantics
    /// ([`angzarr_bus::Hub::drive_served`]): its standing asked the
    /// catch-up, the drive runs it through the stream's lane as a serve's
    /// fill does, the handler's retries and failure setting holding (a
    /// parked stream is handed nothing, a halt halts it), and what the
    /// steps wrote is driven in turn. A registry the bus refuses (an App
    /// refuses it at its build) hands nothing, and the stream is held.
    async fn driven_owed<S>(
        &self,
        store: &S,
        name: &str,
        cover: &Cover,
        mut ran: Ran,
    ) -> Result<Ran, CatchUpError>
    where
        S: Store + crate::Outbox + Processed + Changes + FeedCursors,
    {
        if ran.from >= ran.head {
            return Ok(ran);
        }
        let since = store.changes_cursor().await.map_err(unavailable)?;
        // A read that fails is the store's failure, as in `handler_at`:
        // never a drive under no identity.
        let identity = store.identity().await.map_err(unavailable)?;
        let following = angzarr_bus::Following::FullScan;
        let host = crate::Host::new(store, self, self.time(), Duration::MAX, following);
        let mut bus = crate::Bus::driven(host.restarting(store, store).identified(identity));
        if bus.registered().is_err() {
            return Ok(ran);
        }
        let standing = bus.standing();
        let asked = standing.catch_up(name, cover.clone(), ran.head);
        let driving = bus.drive_served(angzarr_bus::Since::After(&since), |_| {});
        // Boxed: a bus's drive is a large future, and a catch-up is
        // awaited deep in a host's own (an App's start, a replay).
        let (filled, drove) = Box::pin(both(asked, driving)).await;
        if let Err(KernelError::Store(cause)) = drove {
            return Err(unavailable(cause));
        }
        if let Some(Ok(filled)) = filled {
            ran.lettered = filled.lettered;
        }
        Ok(ran)
    }
}

/// `asked` and `driving` polled together, `asked` first (so a catch-up is
/// asked before the drive's first round takes it) until the drive ends:
/// the drive's answer, and the catch-up's if it was answered by then.
async fn both<A: std::future::Future, D: std::future::Future>(
    asked: A,
    driving: D,
) -> (Option<A::Output>, D::Output) {
    let (mut asked, mut driving) = (std::pin::pin!(asked), std::pin::pin!(driving));
    let mut answered = None;
    std::future::poll_fn(|cx| {
        if answered.is_none() {
            if let std::task::Poll::Ready(answer) = asked.as_mut().poll(cx) {
                answered = Some(answer);
            }
        }
        let std::task::Poll::Ready(drove) = driving.as_mut().poll(cx) else {
            return std::task::Poll::Pending;
        };
        if answered.is_none() {
            if let std::task::Poll::Ready(answer) = asked.as_mut().poll(cx) {
                answered = Some(answer);
            }
        }
        std::task::Poll::Ready((answered.take(), drove))
    })
    .await
}

/// Subscription `name`'s bus asked to hand `cover`'s stream from its
/// position to the head read, through its lane; what it dead-lettered in
/// the answer. Its handler's failure is in the outcome, never the call's;
/// a store lost for good under the bus is the call's, and so is the bus
/// dropped while the call waited for its serve (the handler not found).
async fn served_owed(
    standing: &angzarr_bus::Standing,
    name: &str,
    cover: &Cover,
    mut ran: Ran,
) -> Result<Ran, CatchUpError> {
    if ran.from >= ran.head {
        return Ok(ran);
    }
    let filled = (standing.catch_up(name, cover.clone(), ran.head).await).map_err(|cause| {
        match cause.code() == AngzarrReason::ComponentStopped.as_str_name() {
            // The bus was dropped while the catch-up waited for its serve:
            // no bus serves the handler now, as one asked after finds.
            true => CatchUpError::ComponentNotFound {
                component: name.to_string(),
            },
            false => CatchUpError::StoreLost { cause },
        }
    })?;
    ran.lettered = filled.lettered;
    Ok(ran)
}

/// A named stream's cover checked: an aggregate, and a root of 16 bytes.
fn valid_stream(cover: &Cover) -> Result<(), CatchUpError> {
    if cover.aggregate.is_empty() {
        return Err(CatchUpError::RequestInvalid {
            field: "stream.aggregate",
        });
    }
    match cover.root.as_ref().map(|root| root.value.len()) {
        Some(16) => Ok(()),
        _ => Err(CatchUpError::RequestInvalid {
            field: "stream.root",
        }),
    }
}

#[cfg(test)]
#[path = "catch_up.test.rs"]
mod tests;
