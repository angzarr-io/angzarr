//! A reactor's traits (decision 14.173): its effects and its verdict, each
//! reached through its object-safe twin as a runtime holds them.

use super::*;
use crate::test_support::now;

/// A reactor that answers React with one output and has no refusal
/// callback of its own, and a verdict answering SKIP.
struct Booker;

impl ReactorComponent for Booker {
    async fn react(&self, req: &cpb::ReactorTrigger) -> Result<cpb::ReactorResponse, CodedError> {
        let root = req.keys.first().cloned();
        let payload = angzarr_proto::Any::default();
        Ok(cpb::ReactorResponse {
            outputs: vec![crate::policy::fact(root, payload)],
            state: None,
        })
    }
}

impl ReactorVerdict for Booker {
    async fn verdict(&self, _: &cpb::VerdictRequest) -> Result<cpb::VerdictResponse, CodedError> {
        Ok(cpb::VerdictResponse {
            verdicts: vec![cpb::ReactorVerdict::Skip.into()],
            ..cpb::VerdictResponse::default()
        })
    }
}

/// A runtime holds a reactor boxed: the boxed calls reach its own. Guards
/// the object-safe twins forwarding to another method than their own.
#[test]
fn the_boxed_twins_reach_the_reactors_own_calls() {
    let effects: Box<dyn DynReactorComponent> = Box::new(Booker);
    let verdict: Box<dyn DynReactorVerdict> = Box::new(Booker);
    let key = crate::pb::Uuid::from_bytes([7; 16]);
    let trigger = cpb::ReactorTrigger {
        keys: vec![key.clone()],
        ..cpb::ReactorTrigger::default()
    };
    let answered = now(effects.react(&trigger)).unwrap();
    assert_eq!(answered.outputs.len(), 1);
    let cover = answered.outputs[0].cover.clone().unwrap();
    assert_eq!(cover.root, Some(key), "React's own answer");
    let asked = now(verdict.verdict(&cpb::VerdictRequest::default())).unwrap();
    let verdicts: Vec<_> = asked.verdicts().collect();
    assert_eq!(verdicts, [cpb::ReactorVerdict::Skip]);
}

/// A reactor that writes no refusal callback answers a refusal as a policy
/// with none does, ANGZARR_REASON_NO_REFUSAL_HANDLER: never an empty
/// answer, which would be taken as a compensation that sends nothing.
#[test]
fn a_reactor_with_no_refusal_callback_answers_no_refusal_handler() {
    let effects: Box<dyn DynReactorComponent> = Box::new(Booker);
    let refused = now(effects.handle_refusal(&cpb::ReactorRefusal::default()));
    let error = refused.unwrap_err();
    assert_eq!(error.key, AngzarrReason::NoRefusalHandler.as_str_name());
}
