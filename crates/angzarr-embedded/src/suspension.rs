//! An event handler that angzarr suspends, and the operator's resume of it.
//!
//! - **What suspends it** is its own streams: once as many as
//!   [`Settings::suspend_after`](crate::Settings::suspend_after) says stand
//!   stopped by it for good, or by a crash of it, it is taken to be broken, and
//!   is suspended whole. The store counts, and suspends in the write of the
//!   dead letter that is one too many
//!   ([`FailedEvent::counts`](crate::FailedEvent::counts)), so that of two
//!   copies of the handler one suspends it, and one alert is raised.
//! - **What does not count**: a failure that may pass, whatever it was tried,
//!   though a stream that counts already goes on counting; a failure on a
//!   stream's delete; a stream whose event has been handled since, or that is
//!   deleted; and every stream that stopped it before its last resume.
//! - **While it is suspended** it is handed no event of any stream, by whoever
//!   asks: a caller that waits for it is told at once. Its positions stay where
//!   they are, so nothing is lost. An event it is working on already is
//!   finished.
//! - **[`Kernel::resume`]** ends it, and nothing else does, a restart and a
//!   corrected release included. It hands the handler nothing: each stream goes
//!   on from its position with its next event, at the program's next start, or
//!   when an operator asks for it; over a store that other copies use, by itself
//!   some twenty seconds later.
//!   [`Kernel::resume_suspension`] is it as an operator's request names it.
//! - **[`Kernel::component_readiness`]** answers whether it is suspended, and since
//!   when.

use crate::WireTime;
use angzarr_ports::trace::Untraced;
use angzarr_ports::{RuntimeStore as _, Store, StoreError, StreamRef, Suspended, Suspension};

use angzarr_coordinator_base::{DiagnosticToWire as _, Refusal as _};
use angzarr_proto::v1::{
    self, reason_args as args, AngzarrReason, ComponentReadiness, Cover, ReadinessCondition,
};
use angzarr_proto::CodedError;
use angzarr_proto_transport_distributed::v1::ResumeSuspensionRequest;

use super::error::cover_text;
use super::handle::catch_up::{valid_stream, CatchUpError};
use super::handle::Kernel;
use super::log;

/// Whether handler `name` is suspended on `stream`, as `store` says now.
pub(crate) async fn holds<S: Store>(
    store: &S,
    name: &str,
    stream: StreamRef<'_>,
) -> Result<bool, StoreError> {
    store.runtime_store().is_suspended(name, stream).await
}

impl Kernel {
    /// Lift `suspension`, exactly the one it names, from the handler it names:
    /// [`Suspension::of_handler`] for one that angzarr suspended. See the
    /// module. An operator's act, told in one line of the log
    /// (`crate::log::ACTS`).
    ///
    /// # Errors
    ///
    /// [`StoreError::SuspensionNotFound`] where it is not in place, nothing
    /// changed; or the store's failure.
    pub async fn resume<S: Store>(
        &self,
        store: &S,
        suspension: &Suspension,
    ) -> Result<(), StoreError> {
        let lifted = store.runtime_store().resume_suspension(suspension).await;
        let asked = asked_for(&suspension.component, &suspension.scope());
        let mut act = log::Act::asked(&**self.settings().traced_by(), log::RESUME, asked);
        match &lifted {
            Ok(()) => {
                self.measured_by().suspended(&suspension.component, false);
                act.one("resumed");
            }
            Err(error) => act.failed(&error.coded().key),
        }
        lifted
    }

    /// [`Kernel::resume`] as `SuspensionAdminService.ResumeSuspension` asks for
    /// it: of the stream that `request` names, or else of the aggregate, or with
    /// neither of the whole handler.
    ///
    /// # Errors
    ///
    /// Nothing is lifted: a component that this runtime does not run, or that
    /// is no event handler; an aggregate that the handler does not read
    /// (`ANGZARR_REASON_SUSPENSION_SCOPE_UNREAD`); a field that is wrong
    /// (`ANGZARR_REASON_SUSPENSION_REQUEST_INVALID`); and as [`Kernel::resume`].
    pub async fn resume_suspension<S: Store>(
        &self,
        store: &S,
        request: &ResumeSuspensionRequest,
    ) -> Result<(), CodedError> {
        match self.named(request) {
            Ok(suspension) => {
                let lifted = self.resume(store, &suspension).await;
                lifted.map_err(|error| error.coded())
            }
            Err(refused) => Err(not_asked(request, refused)),
        }
    }

    /// How the component `component` stands, as `ReadinessAdminService.GetComponentReadiness`
    /// asks for it: each suspension of it that is in place, and since when, and
    /// the condition that says so; none of either for an aggregate. It reads, and
    /// neither writes nor hands on anything.
    ///
    /// It says too that a connection its events come over is down
    /// ([`Settings::fed_by`](crate::Settings::fed_by)). It does not say how far
    /// the handler is behind, or on what it failed, which its dead letters do.
    ///
    /// # Errors
    ///
    /// A component that this runtime does not run
    /// (`ANGZARR_REASON_COMPONENT_NOT_FOUND`), and the store's failure.
    pub async fn component_readiness<S: Store>(
        &self,
        store: &S,
        component: &str,
    ) -> Result<ComponentReadiness, CodedError> {
        let Some(kind) = self.registry().kind_of(component) else {
            let component = component.to_string();
            let unknown = CatchUpError::ComponentNotFound { component };
            return Err(CodedError::from_diagnostic(
                unknown.status(),
                &unknown.to_wire(),
            ));
        };
        let held = store.runtime_store().suspensions(component).await;
        let held = held.map_err(|error| error.coded())?;
        let suspended = (!held.is_empty()).then_some(ReadinessCondition::Suspended);
        let disconnected =
            (self.memory().is_disconnected(component)).then_some(ReadinessCondition::Disconnected);
        Ok(ComponentReadiness {
            component: component.to_string(),
            component_kind: kind.into(),
            conditions: (suspended.into_iter().chain(disconnected))
                .map(i32::from)
                .collect(),
            suspensions: held.into_iter().map(reported).collect(),
        })
    }

    /// The suspension that `request` names.
    fn named(&self, request: &ResumeSuspensionRequest) -> Result<Suspension, CodedError> {
        let component = &request.component;
        let checked = || {
            self.handler_named(component)?;
            let aggregate = match &request.stream {
                Some(stream) => {
                    valid_stream(stream)?;
                    stream.aggregate.as_str()
                }
                None => request.aggregate.as_str(),
            };
            let aggregate = (!aggregate.is_empty()).then_some(aggregate);
            self.sources_read(component, aggregate)
        };
        checked().map_err(of_a_resume)?;
        match &request.stream {
            Some(stream) => {
                let stream = StreamRef::try_from(stream).map_err(|error| error.coded())?;
                Ok(Suspension::of_stream(stream, component))
            }
            None => Ok(Suspension::of_aggregate(&request.aggregate, component)),
        }
    }
}

/// `held` as an operator is told of it.
fn reported(held: Suspended) -> v1::Suspension {
    let Suspended { suspension, since } = held;
    v1::Suspension {
        stream: suspension.stream().map(|stream| stream.to_cover()),
        component: suspension.component,
        aggregate: suspension.aggregate,
        since: Some(WireTime::of(since)),
    }
}

/// The resume that `request` asks for, refused before a kernel was asked,
/// `cause` the store's that could not be opened: logged as every act is.
pub fn resume_unopened(request: &ResumeSuspensionRequest, cause: StoreError) -> CodedError {
    not_asked(request, cause.coded())
}

/// `refused`, why nothing was looked for, logged.
fn not_asked(request: &ResumeSuspensionRequest, refused: CodedError) -> CodedError {
    let whole = Cover {
        aggregate: request.aggregate.clone(),
        ..Cover::default()
    };
    let scope = request.stream.as_ref().unwrap_or(&whole);
    let asked = asked_for(&request.component, scope);
    log::Act::asked(&Untraced, log::RESUME, asked).failed(&refused.key);
    refused
}

/// What the log says a resume of `component` on `scope` was asked for.
fn asked_for(component: &str, scope: &Cover) -> String {
    match (&scope.root, scope.aggregate.as_str()) {
        (None, "") => component.to_string(),
        (None, aggregate) => format!("{component} on every stream of {aggregate}"),
        (Some(_), _) => format!("{component} on {}", cover_text(scope)),
    }
}

/// `error`, of a handler or a stream looked for as a catch-up looks for them,
/// under the keys of a suspension.
fn of_a_resume(error: CatchUpError) -> CodedError {
    let arg = |name: &str, value: String| (name.to_string(), value);
    match error {
        CatchUpError::RequestInvalid { field } => CodedError::spec(
            AngzarrReason::SuspensionRequestInvalid,
            [arg(args::FIELD, field.to_string())],
        ),
        CatchUpError::ScopeUnread {
            component,
            aggregate,
        } => CodedError::spec(
            AngzarrReason::SuspensionScopeUnread,
            [
                arg(args::COMPONENT, component),
                arg(args::AGGREGATE, aggregate),
            ],
        ),
        error => CodedError::from_diagnostic(error.status(), &error.to_wire()),
    }
}

#[cfg(test)]
#[path = "suspension.test.rs"]
mod tests;
