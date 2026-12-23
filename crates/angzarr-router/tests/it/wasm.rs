//! On wasm32 the services' generated traits ask no `Send` (owner rulings
//! 2026-10-27 and 2026-10-30): a browser coordinator's components, whose
//! handles are not `Send`, implement the same traits, and the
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
use angzarr_router::cpb::{CommandHandlerService, PolicyService, ProjectorService};
use angzarr_router::error::CodedError;
use angzarr_router::router::RouterBuilder;
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;
use wasm_bindgen_test::wasm_bindgen_test;

/// An await point holding `held` across it: makes the future not `Send`.
async fn across_an_await(held: Rc<str>) -> String {
    std::future::ready(()).await;
    held.to_string()
}

struct RcAggregate(Rc<str>);

impl CommandHandlerService for RcAggregate {
    fn handle<'a>(
        &'a self,
        _req: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::HandleResponse {
                rules_version: across_an_await(Rc::clone(&self.0)).await,
                ..Default::default()
            })
        })
    }
    fn record<'a>(
        &'a self,
        _req: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::RecordResponse {
                rules_version: across_an_await(Rc::clone(&self.0)).await,
                ..Default::default()
            })
        })
    }
}

struct RcProcessManager(Rc<str>);

impl CommandHandlerService for RcProcessManager {
    fn record<'a>(
        &'a self,
        _req: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::RecordResponse {
                rules_version: across_an_await(Rc::clone(&self.0)).await,
                ..Default::default()
            })
        })
    }
}

struct RcPolicy(Rc<str>);

impl PolicyService for RcPolicy {
    fn react<'a>(
        &'a self,
        _req: &'a cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            across_an_await(Rc::clone(&self.0)).await;
            Ok(cpb::ReactResponse::default())
        })
    }
    fn handle_refusal<'a>(
        &'a self,
        _req: &'a angzarr_router::pb::RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move {
            across_an_await(Rc::clone(&self.0)).await;
            Ok(cpb::HandleRefusalResponse::default())
        })
    }
}

struct RcProjector(Rc<str>);

impl ProjectorService for RcProjector {
    fn project<'a>(
        &'a self,
        _req: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::ProjectResponse {
                projection: Some(angzarr_proto::Any {
                    type_url: across_an_await(Rc::clone(&self.0)).await,
                    value: Default::default(),
                }),
                ..Default::default()
            })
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
        .aggregate("rc", RcAggregate(Rc::from("rc")))
        .build()
        .expect("one aggregate");
    let answer = now(router.dispatch_handle(&cpb::HandleRequest::default()));
    assert_eq!(answer.expect("answered").rules_version, "rc");
    let answer = now(router.dispatch_record(&cpb::RecordRequest::default()));
    assert_eq!(answer.expect("answered").rules_version, "rc");

    let router = RouterBuilder::new()
        .process_manager("rc", RcProcessManager(Rc::from("rc")))
        .build()
        .expect("one process manager");
    let answer = now(router.dispatch_record(&cpb::RecordRequest::default()));
    assert_eq!(answer.expect("answered").rules_version, "rc");

    let router = RouterBuilder::new()
        .projector("rc", RcProjector(Rc::from("rc")))
        .build()
        .expect("one projector");
    let answer = now(router.dispatch_project(&cpb::ProjectRequest::default()));
    assert_eq!(
        answer.expect("answered").projection.map(|p| p.type_url),
        Some("rc".to_string())
    );
}

#[wasm_bindgen_test]
fn components_that_are_not_send_are_held_by_their_services_traits() {
    let none = Deadline::NONE;
    let aggregate: Box<dyn CommandHandlerService> = Box::new(RcAggregate(Rc::from("rc")));
    let policy: Box<dyn PolicyService> = Box::new(RcPolicy(Rc::from("rc")));
    let pm: Box<dyn CommandHandlerService> = Box::new(RcProcessManager(Rc::from("rc")));
    let projector: Box<dyn ProjectorService> = Box::new(RcProjector(Rc::from("rc")));
    assert!(now(aggregate.handle(&Default::default(), none)).is_ok());
    assert!(now(aggregate.record(&Default::default(), none)).is_ok());
    assert!(now(pm.record(&Default::default(), none)).is_ok());
    assert!(now(policy.react(&Default::default(), none)).is_ok());
    assert!(now(policy.handle_refusal(&Default::default(), none)).is_ok());
    assert!(now(projector.project(&Default::default(), none)).is_ok());
}
