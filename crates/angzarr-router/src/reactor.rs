//! A reactor as a runtime holds it (decision 14.173): the event handler
//! that may do I/O. Its business process serves `ReactorService`: the
//! effect for one trigger, a book of events ([`ReactorComponent::react`]),
//! or for one command it sent come back refused or its target moved
//! ([`ReactorComponent::handle_refusal`]), each answering the commands and
//! facts it feeds back with the state it keeps; and, for a reactor not
//! declared idempotent, the verdicts taken before every effect
//! ([`ReactorVerdict::verdict`]), a capability of its own. A reactor
//! declared idempotent implements no verdict: its runtime answers DELIVER
//! in the verdict's place.
//!
//! Kernel-facing, as [`CommandHandler`](crate::router::CommandHandler) is:
//! its calls are awaited, since its effect may do I/O. Each trait has an
//! object-safe twin, its futures boxed ([`DynReactorComponent`],
//! [`DynReactorVerdict`]), which every implementation is.

use std::future::Future;

use crate::cpb;
use crate::error::{AngzarrReason, CodedError};
use crate::send::{BoxFuture, MaybeSend, MaybeSync};

/// A reactor's effects (`ReactorService.React` and `HandleRefusal`). Its
/// name, sources and `sends` are its descriptor's; the runtime addresses,
/// stamps and checks its outputs as a policy's, and takes a verdict before
/// each call.
pub trait ReactorComponent: MaybeSend + MaybeSync {
    /// `ReactorService.React`: run the effect for one trigger, the book's
    /// events its verdicts DELIVER, answering the outputs it feeds back,
    /// each naming its cause in the book, and its new state when it
    /// declares one.
    fn react(
        &self,
        req: &cpb::ReactorTrigger,
    ) -> impl Future<Output = Result<cpb::ReactorResponse, CodedError>> + MaybeSend;

    /// `ReactorService.HandleRefusal`: run the effect for one refusal of a
    /// command it sent, or for its target having moved past the sequence
    /// it stated (decision 14.196). By default it has none: a reactor that sends no
    /// command is never called on it, and one that does
    /// answers ANGZARR_REASON_NO_REFUSAL_HANDLER, as a policy with no
    /// refusal callback does.
    fn handle_refusal(
        &self,
        req: &cpb::ReactorRefusal,
    ) -> impl Future<Output = Result<cpb::HandleRefusalResponse, CodedError>> + MaybeSend {
        let _ = req;
        std::future::ready(Err(CodedError::spec(AngzarrReason::NoRefusalHandler, [])))
    }
}

/// [`ReactorComponent`], object-safe: its futures boxed.
pub trait DynReactorComponent: MaybeSend + MaybeSync {
    /// [`ReactorComponent::react`], boxed.
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactorTrigger,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>>;
    /// [`ReactorComponent::handle_refusal`], boxed.
    fn handle_refusal<'a>(
        &'a self,
        req: &'a cpb::ReactorRefusal,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>>;
}

impl<T: ReactorComponent> DynReactorComponent for T {
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactorTrigger,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        Box::pin(ReactorComponent::react(self, req))
    }
    fn handle_refusal<'a>(
        &'a self,
        req: &'a cpb::ReactorRefusal,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(ReactorComponent::handle_refusal(self, req))
    }
}

/// A reactor's verdicts (`ReactorService.Verdict`), one per event of the
/// trigger's book, or one for a refusal: whether the effect for it is to
/// run, DELIVER, or is applied already, SKIP, with the outputs the applied
/// effect fed back. The SKIPs come first. Only a reactor not
/// declared idempotent has one.
pub trait ReactorVerdict: MaybeSend + MaybeSync {
    /// `ReactorService.Verdict` on the trigger or refusal whose effect is
    /// next, handed exactly as the effect would be.
    fn verdict(
        &self,
        req: &cpb::VerdictRequest,
    ) -> impl Future<Output = Result<cpb::VerdictResponse, CodedError>> + MaybeSend;
}

/// [`ReactorVerdict`], object-safe: its future boxed.
pub trait DynReactorVerdict: MaybeSend + MaybeSync {
    /// [`ReactorVerdict::verdict`], boxed.
    fn verdict<'a>(
        &'a self,
        req: &'a cpb::VerdictRequest,
    ) -> BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>>;
}

impl<T: ReactorVerdict> DynReactorVerdict for T {
    fn verdict<'a>(
        &'a self,
        req: &'a cpb::VerdictRequest,
    ) -> BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        Box::pin(ReactorVerdict::verdict(self, req))
    }
}

#[cfg(test)]
#[path = "reactor.test.rs"]
mod tests;
