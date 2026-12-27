//! Cucumber harness for the handler-contract tier's
//! `policy_dispatch.feature`: drives it against the Rust router's
//! PolicyDispatch, through React (one stream's book of events, decision
//! 14.118).
//! Every router binds the same feature; only this step-definition layer
//! differs.

mod common;

use angzarr_router::cpb;
use angzarr_router::cpb::PolicyService;
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;
use angzarr_router_conformance as conf;
use cucumber::writer::Stats as _;
use cucumber::{given, then, when, World};

#[derive(Debug, Default, World)]
struct PolicyWorld {
    /// Outcome of the dispatched trigger.
    result: Option<Result<cpb::ReactResponse, CodedError>>,
    /// The trigger sequences the policy handler saw.
    seen: conf::SequenceSink,
}

impl PolicyWorld {
    /// Reacts through the kernel-facing [`PolicyService`], awaiting its
    /// answer.
    async fn react(&mut self, req: cpb::ReactRequest) {
        let policy = conf::order_policy(self.seen.clone());
        self.result = Some(PolicyService::react(&policy, &req, Deadline::NONE).await);
    }
}

#[given(regex = r#"^an order policy delivering to "([^"]*)"$"#)]
async fn an_order_policy(_w: &mut PolicyWorld, _target: String) {
    // Each dispatch builds a fresh policy; where its outputs go is their
    // types', never the policy's to say (decision 14.180).
}

#[when(
    regex = r"^(?:React is handed a book holding only an|an) Increased event at sequence (\d+)(?: is dispatched)?$"
)]
async fn increased_at(w: &mut PolicyWorld, seq: u64) {
    w.react(conf::policy_event_source("test.counter.Increased", seq))
        .await;
}

#[then(regex = r"^the policy handler saw source sequence (\d+)$")]
async fn handler_saw_sequence(w: &mut PolicyWorld, seq: u64) {
    assert_eq!(*w.seen.lock().unwrap(), vec![seq]);
}

#[tokio::main]
async fn main() {
    let tier = PolicyWorld::cucumber()
        .fail_on_skipped()
        .run(common::tier("policy_dispatch.feature"))
        .await;
    common::exit(tier.execution_has_failed());
}
