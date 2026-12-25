//! What a generated handler does with an event it is handed and does not
//! name (C-2144): the delete and the end of a stream it follows fail as
//! unimplemented until their function is written, so that they leave a dead
//! letter and are never passed over; any other event is nothing to do.

use angzarr_embedded::markup::{AsyncProjector as _, ProjectionContext, Received};
use angzarr_embedded::testing::block_on_ready;
use angzarr_embedded::v1::{Cover, EventRef};
use angzarr_embedded::{Any, Policy as _, Timestamp};

use crate::adapters;
use crate::domain::*;
use crate::fixtures::*;

const ENDS: [&str; 2] = ["io.angzarr.v1.StreamDeleted", "io.angzarr.v1.StreamEnded"];

/// The event of type `name`, as the store holds it.
fn event(name: &str) -> Any {
    Any {
        type_url: format!("type.googleapis.com/{name}"),
        value: Default::default(),
    }
}

fn policy_context() -> PolicyContext {
    PolicyContext::new(EventRef::default(), root(), Timestamp::default())
}

fn projection_context() -> ProjectionContext {
    ProjectionContext::new(Cover::default(), 0, Timestamp::default())
}

/// `failure` names the event that no answer was written to.
fn is_unwritten(failure: &str, event: &str) {
    assert!(failure.contains("answer-unwritten"), "{failure}");
    assert!(failure.contains(event), "{failure}");
}

#[test]
fn an_unwritten_delete_or_end_fails_the_policy_and_the_projector() {
    for name in ENDS {
        let event = event(name);
        let received = Received::packed(&event);
        let policy = <adapters::BuyInWalletPolicy>::default();
        let bug = policy.on_event(&received, &policy_context()).unwrap_err();
        is_unwritten(&bug.to_string(), name);

        let mut balances = <adapters::Balances>::default();
        let ctx = projection_context();
        let projecting = balances.project(&received, &ctx).expect("it is handled");
        let bug = block_on_ready(projecting).unwrap_err();
        is_unwritten(&bug.to_string(), name);
    }
}

#[test]
fn an_event_no_handler_names_is_nothing_to_do() {
    let expired = any(BuyInFailed { short: 1 });
    let policy = <adapters::BuyInWalletPolicy>::default();
    let answer = policy.on_event(&Received::packed(&expired), &policy_context());
    assert!(matches!(answer, Ok(None)), "the buy-in's failure");

    let opened = any(Opened {});
    let mut balances = <adapters::Balances>::default();
    let ctx = projection_context();
    assert!(balances.project(&Received::packed(&opened), &ctx).is_none());
}

/// A policy whose author says in one line that a delete is nothing to do.
#[derive(Clone, Debug, Default)]
struct Forgetful;

impl BuyInWalletPolicy for Forgetful {
    fn buy_in_started(
        &self,
        _event: &BuyInStarted,
        _ctx: &PolicyContext,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        Ok(Outputs::new())
    }

    fn stream_deleted(&self, _ctx: &PolicyContext) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        Ok(Outputs::new())
    }

    fn refused(
        &self,
        _command: BuyInWalletPolicyCommand,
        _refusal: BuyInWalletPolicyRefusal,
        _ctx: &Refused,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        Ok(Outputs::new())
    }
}

#[test]
fn a_written_answer_to_a_delete_is_the_policys() {
    let policy = adapters::BuyInWalletPolicy(Forgetful);
    let deleted = event(ENDS[0]);
    let answer = policy.on_event(&Received::packed(&deleted), &policy_context());
    let sent = answer.expect("the author answered").expect("it is handled");
    assert!(sent.is_empty(), "{sent:?}");
}
