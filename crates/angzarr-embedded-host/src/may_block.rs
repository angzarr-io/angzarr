//! [`MayBlock`]: a component's logic, served by a program of its own, that may block
//! its thread.

use std::sync::Arc;

use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_proto::v1::RefusedCommand;
use angzarr_proto::{CodedError, Deadline};
use angzarr_proto_component::v1 as cpb;

use crate::spawn::off_worker;

/// A component's logic whose calls may block the thread that they are polled on
/// ([`off_worker`]): the program that serves it answers its other calls meanwhile, its
/// health checks among them, on one processor too. Not on a current-thread runtime.
///
/// It is around the logic and not around the gRPC service, which runs some calls' logic
/// before its answer and others' while the answer is sent.
pub struct MayBlock<S: ?Sized>(pub Arc<S>);

/// What a component's logic answers.
type Answered<'a, T> = BoxFuture<'a, Result<T, CodedError>>;

impl<S: Send + Sync + ?Sized> MayBlock<S> {
    /// `call` of the logic, made and awaited where it may block.
    fn called<'a, T: 'a>(
        &'a self,
        call: impl FnOnce(&'a S) -> Answered<'a, T> + Send + 'a,
    ) -> Answered<'a, T> {
        Box::pin(off_worker(true, async move { call(&self.0).await }))
    }
}

impl<S: cpb::CommandHandlerService + ?Sized> cpb::CommandHandlerService for MayBlock<S> {
    fn handle<'a>(
        &'a self,
        call: &'a cpb::HandleCall,
        deadline: Deadline,
    ) -> Answered<'a, cpb::HandleResponse> {
        self.called(move |logic| logic.handle(call, deadline))
    }

    fn record<'a>(
        &'a self,
        call: &'a cpb::RecordCall,
        deadline: Deadline,
    ) -> Answered<'a, cpb::RecordResponse> {
        self.called(move |logic| logic.record(call, deadline))
    }
}

impl<S: cpb::PolicyService + ?Sized> cpb::PolicyService for MayBlock<S> {
    fn react<'a>(
        &'a self,
        call: &'a cpb::EventCall,
        deadline: Deadline,
    ) -> Answered<'a, cpb::ReactResponse> {
        self.called(move |logic| logic.react(call, deadline))
    }

    fn handle_refusal<'a>(
        &'a self,
        refused: &'a RefusedCommand,
        deadline: Deadline,
    ) -> Answered<'a, cpb::HandleRefusalResponse> {
        self.called(move |logic| logic.handle_refusal(refused, deadline))
    }
}

impl<S: cpb::ProjectorService + ?Sized> cpb::ProjectorService for MayBlock<S> {
    fn project<'a>(
        &'a self,
        call: &'a cpb::EventCall,
        deadline: Deadline,
    ) -> Answered<'a, cpb::ProjectResponse> {
        self.called(move |logic| logic.project(call, deadline))
    }
}

impl<S: cpb::ReactorService + ?Sized> cpb::ReactorService for MayBlock<S> {
    fn verdict<'a>(
        &'a self,
        asked: &'a cpb::VerdictRequest,
        deadline: Deadline,
    ) -> Answered<'a, cpb::VerdictResponse> {
        self.called(move |logic| logic.verdict(asked, deadline))
    }

    fn react<'a>(
        &'a self,
        trigger: &'a cpb::ReactorTrigger,
        deadline: Deadline,
    ) -> Answered<'a, cpb::ReactorResponse> {
        self.called(move |logic| logic.react(trigger, deadline))
    }

    fn handle_refusal<'a>(
        &'a self,
        refused: &'a cpb::ReactorRefusal,
        deadline: Deadline,
    ) -> Answered<'a, cpb::HandleRefusalResponse> {
        self.called(move |logic| logic.handle_refusal(refused, deadline))
    }
}

impl<S: cpb::UpcasterService + ?Sized> cpb::UpcasterService for MayBlock<S> {
    fn upcast<'a>(
        &'a self,
        call: &'a cpb::UpcastCall,
        deadline: Deadline,
    ) -> Answered<'a, Vec<cpb::UpcastResponse>> {
        self.called(move |logic| logic.upcast(call, deadline))
    }
}
