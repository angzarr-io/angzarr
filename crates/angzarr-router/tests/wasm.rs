//! On wasm32 the kernel-facing dispatch traits ask no `Send` (owner rulings
//! 2026-10-27 and 2026-10-30): a browser coordinator's components, whose
//! handles are not `Send`, implement the same one trait set, and the
//! router hosts them. `RcAggregate`, `RcPolicy`, `RcProcessManager` and
//! `RcProjector` stand for
//! such components: each holds an `Rc`, so neither it nor its dispatch
//! future (which holds the `Rc` across an await) is `Send`.
//!
//! This file is compiled only for wasm32 (the native build of the same
//! traits asks `Send`, and these impls would not compile there):
//! `just wasm-router-test` runs it under node with wasm-bindgen-test-runner,
//! in CI's wasm job.

#![cfg(target_arch = "wasm32")]

use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use angzarr_router::cpb;
use angzarr_router::error::CodedError;
use angzarr_router::router::{
    CommandHandler, DynCommandHandler, DynPolicyComponent, DynProcessManagerHandler,
    DynProjectorHandler, PolicyComponent, ProcessManagerHandler, ProjectorHandler, RouterBuilder,
};
use wasm_bindgen_test::wasm_bindgen_test;

/// An await point holding `held` across it: makes the future not `Send`.
async fn across_an_await(held: Rc<str>) -> String {
    std::future::ready(()).await;
    held.to_string()
}

struct RcAggregate(Rc<str>);

impl CommandHandler for RcAggregate {
    fn name(&self) -> &str {
        &self.0
    }
    fn command_types(&self) -> Vec<String> {
        Vec::new()
    }
    async fn handle(&self, _req: &cpb::HandleRequest) -> Result<cpb::HandleResponse, CodedError> {
        Ok(cpb::HandleResponse {
            rules_version: across_an_await(Rc::clone(&self.0)).await,
            ..Default::default()
        })
    }
    async fn record(&self, _req: &cpb::RecordRequest) -> Result<cpb::RecordResponse, CodedError> {
        Ok(cpb::RecordResponse {
            rules_version: across_an_await(Rc::clone(&self.0)).await,
            ..Default::default()
        })
    }
}

struct RcProcessManager(Rc<str>);

impl ProcessManagerHandler for RcProcessManager {
    fn name(&self) -> &str {
        &self.0
    }
    async fn react(
        &self,
        _req: &cpb::ProcessManagerRequest,
    ) -> Result<cpb::ProcessManagerResponse, CodedError> {
        Ok(cpb::ProcessManagerResponse {
            rules_version: across_an_await(Rc::clone(&self.0)).await,
            ..Default::default()
        })
    }
    async fn react_to_refusal(
        &self,
        _req: &cpb::ProcessManagerReactToRefusalRequest,
    ) -> Result<cpb::ProcessManagerResponse, CodedError> {
        Ok(cpb::ProcessManagerResponse {
            rules_version: across_an_await(Rc::clone(&self.0)).await,
            ..Default::default()
        })
    }
}

struct RcPolicy(Rc<str>);

impl PolicyComponent for RcPolicy {
    fn name(&self) -> &str {
        &self.0
    }
    fn input_aggregates(&self) -> &[String] {
        &[]
    }
    fn sends(&self) -> &[String] {
        &[]
    }
    async fn react(&self, _req: &cpb::ReactRequest) -> Result<cpb::ReactResponse, CodedError> {
        across_an_await(Rc::clone(&self.0)).await;
        Ok(cpb::ReactResponse::default())
    }
    async fn react_to_refusal(
        &self,
        _req: &angzarr_router::pb::RefusedCommand,
    ) -> Result<cpb::ReactResponse, CodedError> {
        across_an_await(Rc::clone(&self.0)).await;
        Ok(cpb::ReactResponse::default())
    }
}

struct RcProjector(Rc<str>);

impl ProjectorHandler for RcProjector {
    fn name(&self) -> &str {
        &self.0
    }
    async fn dispatch(
        &self,
        _req: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
        Ok(cpb::ProjectResponse {
            projection: Some(angzarr_proto::Any {
                type_url: across_an_await(Rc::clone(&self.0)).await,
                value: Default::default(),
            }),
        })
    }
}

fn now<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(answer) => answer,
        Poll::Pending => panic!("nothing here waits"),
    }
}

#[wasm_bindgen_test]
fn a_router_hosts_components_that_are_not_send() {
    let router = RouterBuilder::new()
        .aggregate(RcAggregate(Rc::from("rc")))
        .build()
        .expect("one aggregate");
    let answer = now(router.dispatch_handle(&cpb::HandleRequest::default()));
    assert_eq!(answer.expect("answered").rules_version, "rc");
    let answer = now(router.dispatch_record(&cpb::RecordRequest::default()));
    assert_eq!(answer.expect("answered").rules_version, "rc");

    let router = RouterBuilder::new()
        .process_manager(RcProcessManager(Rc::from("rc")))
        .build()
        .expect("one process manager");
    let answer = now(router.dispatch_pm_react(&cpb::ProcessManagerRequest::default()));
    assert_eq!(answer.expect("answered").rules_version, "rc");

    let router = RouterBuilder::new()
        .projector(RcProjector(Rc::from("rc")))
        .build()
        .expect("one projector");
    let answer = now(router.dispatch_project(&cpb::ProjectRequest::default()));
    assert_eq!(
        answer.expect("answered").projection.map(|p| p.type_url),
        Some("rc".to_string())
    );
}

#[wasm_bindgen_test]
fn components_that_are_not_send_box_through_their_twins() {
    let aggregate: Box<dyn DynCommandHandler> = Box::new(RcAggregate(Rc::from("rc")));
    let policy: Box<dyn DynPolicyComponent> = Box::new(RcPolicy(Rc::from("rc")));
    let pm: Box<dyn DynProcessManagerHandler> = Box::new(RcProcessManager(Rc::from("rc")));
    let projector: Box<dyn DynProjectorHandler> = Box::new(RcProjector(Rc::from("rc")));
    assert!(now(CommandHandler::handle(&aggregate, &Default::default())).is_ok());
    assert!(now(CommandHandler::record(&aggregate, &Default::default())).is_ok());
    assert!(now(ProcessManagerHandler::react(&pm, &Default::default())).is_ok());
    assert!(now(ProcessManagerHandler::react_to_refusal(
        &pm,
        &Default::default()
    ))
    .is_ok());
    assert!(now(PolicyComponent::react(&policy, &Default::default())).is_ok());
    assert!(now(PolicyComponent::react_to_refusal(
        &policy,
        &Default::default()
    ))
    .is_ok());
    assert!(now(ProjectorHandler::dispatch(&projector, &Default::default())).is_ok());
}
