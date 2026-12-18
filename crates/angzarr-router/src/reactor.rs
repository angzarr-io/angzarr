//! A reactor as a runtime holds it (decision 14.173): the event handler
//! that may do I/O. Its business process serves `ReactorService`: the
//! effect for one trigger ([`ReactorComponent::react`]) or one refusal of a
//! command it sent ([`ReactorComponent::react_to_refusal`]), each answering
//! the commands and facts it feeds back; and, for a reactor not declared
//! idempotent, the verdict taken before every effect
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

/// A reactor's effects (`ReactorService.React` and `ReactToRefusal`). Its
/// name, sources and `sends` are its descriptor's; the runtime addresses,
/// stamps and checks its outputs as a policy's, and takes a verdict before
/// each call.
pub trait ReactorComponent: MaybeSend + MaybeSync {
    /// `ReactorService.React`: run the effect for one trigger (one stored
    /// event, every part of it), answering the outputs it feeds back, each
    /// naming the trigger as its cause.
    fn react(
        &self,
        req: &cpb::ReactorTrigger,
    ) -> impl Future<Output = Result<cpb::ReactResponse, CodedError>> + MaybeSend;

    /// `ReactorService.ReactToRefusal`: run the effect for one refusal of a
    /// command it sent. By default it has none: a reactor that sends no
    /// command that can be refused is never called on it, and one that does
    /// answers ANGZARR_REASON_NO_REFUSAL_HANDLER, as a policy with no
    /// refusal callback does.
    fn react_to_refusal(
        &self,
        req: &cpb::ReactorRefusal,
    ) -> impl Future<Output = Result<cpb::ReactResponse, CodedError>> + MaybeSend {
        let _ = req;
        std::future::ready(Err(CodedError::keyed(AngzarrReason::NoRefusalHandler, [])))
    }
}

/// [`ReactorComponent`], object-safe: its futures boxed.
pub trait DynReactorComponent: MaybeSend + MaybeSync {
    /// [`ReactorComponent::react`], boxed.
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactorTrigger,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>>;
    /// [`ReactorComponent::react_to_refusal`], boxed.
    fn react_to_refusal<'a>(
        &'a self,
        req: &'a cpb::ReactorRefusal,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>>;
}

impl<T: ReactorComponent> DynReactorComponent for T {
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactorTrigger,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(ReactorComponent::react(self, req))
    }
    fn react_to_refusal<'a>(
        &'a self,
        req: &'a cpb::ReactorRefusal,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(ReactorComponent::react_to_refusal(self, req))
    }
}

/// A reactor's verdict (`ReactorService.Verdict`): whether the effect for
/// a trigger or a refusal is to run, DELIVER, or is applied already, SKIP,
/// with the outputs the applied effect fed back. Only a reactor not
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
