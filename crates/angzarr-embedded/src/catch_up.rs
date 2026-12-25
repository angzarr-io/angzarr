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
//! before the new event is handed. This one is for a stream no new event
//! arrives on: work a crash left owed, a lost publish, a handler added over
//! existing history.
//!
//! [`Kernel::catch_up`] hands one named stream, or every stream the handler
//! is behind on as the call starts, from the handler's position, through the
//! running handler ([`EventHandlers`](crate::EventHandlers)), as an arriving
//! event's catch-up hands it: the same steps, positions, dead letters, retries
//! and failure setting. A handler that is not running is answered
//! [`CatchUpError::ComponentNotFound`]. A stream
//! ends [`CatchUpOutcome::CaughtUp`] at its head (or past it),
//! [`CatchUpOutcome::Level`] when nothing was owed,
//! [`CatchUpOutcome::Held`] at a failure that holds its position (the
//! next stream goes on), or [`CatchUpOutcome::Halted`] when the handler
//! is halted, which ends the call. This runtime keeps no operator
//! suspension (decision 14.163 is unbound here, the conformance tag
//! `unbound_suspension`), so it never answers SUSPENDED.

use std::collections::BTreeMap;
use std::fmt;

use angzarr_bus::event_hub::StreamKey;
use angzarr_ports::{ListStreams, Processed};
use angzarr_proto::v1::{reason_args as args, AngzarrReason, ComponentKind, Sequence};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::{CatchUpBehind, CatchUpOutcome, StreamCatchUp};
use angzarr_router::error::Code;
use coded_diagnostic::{Arg, Diagnostic};

use super::*;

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
    ]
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

/// Where one stream's run left its handler.
struct Ran {
    from: u64,
    head: u64,
    lettered: u32,
}

impl Kernel {
    /// The streams of `component`'s sources (only `aggregate`'s, when named)
    /// whose head is past its position, in the store's listing order. Lists
    /// the streams with their heads and reads the handler's positions once;
    /// no event is read.
    async fn behind<S: ListStreams + Processed>(
        &self,
        store: &S,
        component: &str,
        aggregate: Option<&str>,
    ) -> Result<Vec<Cover>, CatchUpError> {
        let sources = self.sources_read(component, aggregate)?;
        let processed = store.processed(component).await.map_err(unavailable)?;
        let positions: BTreeMap<Key, u64> = (processed.iter())
            .map(|(cover, position)| (key(cover), *position))
            .collect();
        let at = |cover: &Cover| positions.get(&key(cover)).copied().unwrap_or_default();
        let mut behind = Vec::new();
        for source in &sources {
            let listed = store.list_streams(Some(source)).await;
            let listed = listed.map_err(unavailable)?.into_iter();
            behind.extend(listed.filter_map(|(cover, head)| (head > at(&cover)).then_some(cover)));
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
        S: Store + crate::Outbox + ListStreams + Processed,
    {
        self.handler_named(component)?;
        let streams: Vec<Cover> = match scope {
            Scope::Stream(cover) => {
                valid_stream(&cover)?;
                self.sources_read(component, Some(&cover.aggregate))?;
                vec![cover]
            }
            Scope::Behind(CatchUpBehind { aggregate }) => {
                self.behind(store, component, aggregate.as_deref()).await?
            }
        };
        let total = streams.len() as u64;
        let mut answers = Vec::with_capacity(streams.len());
        for (done, cover) in streams.into_iter().enumerate() {
            let answer = self.caught_up_on(store, component, cover, sampled);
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

    /// Refused unless the registry runs an event handler as `component`.
    pub(super) fn handler_named(&self, component: &str) -> Result<(), CatchUpError> {
        if component.is_empty() {
            return Err(CatchUpError::RequestInvalid { field: "component" });
        }
        let named = || component.to_string();
        match self.registry().kind_of(component) {
            Some(ComponentKind::Projector | ComponentKind::Policy | ComponentKind::Reactor) => {
                Ok(())
            }
            Some(ComponentKind::Aggregate) => {
                Err(CatchUpError::NotEventHandler { component: named() })
            }
            _ => Err(CatchUpError::ComponentNotFound { component: named() }),
        }
    }

    /// The source aggregates `component` reads, only `aggregate` when
    /// named; refused for one it does not read.
    fn sources_read(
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

    /// Handler `name` caught up on `cover`'s stream: its
    /// answer, numbered by the caller.
    async fn caught_up_on<S>(
        &self,
        store: &S,
        name: &str,
        cover: Cover,
        sampled: &Sampled,
    ) -> Result<StreamCatchUp, CatchUpError>
    where
        S: Store + crate::Outbox + Processed,
    {
        let letters = CallLetters::new(self.settings.dead_letters(), Some(sampled.now));
        let mut port = self.port(store, &letters);
        let from = port.position(name, &cover).await.map_err(unavailable)?;
        let head = port.head(&cover).await.map_err(unavailable)?;
        let ran = Ran {
            from,
            head,
            lettered: 0,
        };
        let ran = self.told(name, &cover, ran).await?;
        let _unkept = port.write_letters(None).await;
        let position = port.position(name, &cover).await.map_err(unavailable)?;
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
    /// in the outcome.
    async fn told(&self, name: &str, cover: &Cover, ran: Ran) -> Result<Ran, CatchUpError> {
        let stream = StreamKey::try_from(cover).map_err(unavailable)?;
        let Some(runs) = self.memory().on_tasks(name) else {
            return Err(CatchUpError::ComponentNotFound {
                component: name.to_string(),
            });
        };
        if ran.from >= ran.head {
            return Ok(ran);
        }
        // Where it stands afterwards says how that went.
        let _turned = runs.tell(&stream, ran.head).await;
        Ok(ran)
    }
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
