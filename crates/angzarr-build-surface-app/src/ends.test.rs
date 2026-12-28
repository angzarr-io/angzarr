//! What a generated handler does with an event it is handed and does not
//! name (C-2144): the delete and the end of a stream it follows fail as
//! unimplemented until their function is written, so that they leave a dead
//! letter and are never passed over; any other event is nothing to do.

use std::sync::Arc;

use angzarr_embedded::markup::{AsyncProjector as _, ProjectionContext, Received};
use angzarr_embedded::testing::{Attended, block_on_ready};
use angzarr_embedded::v1::{
    Cover, EventPage, EventRef, MetaEvent, Sequence, Uuid, event_page, meta_event,
};
use angzarr_embedded::{
    Any, EventStore as _, Kernel, Policy as _, PositionKey, PositionStore as _, Purge as _,
    Registry, Settings, StreamRef, Timestamp, Write,
};

use crate::adapters;
use crate::domain::surface::v1::*;
use crate::fixtures::*;

pub(crate) const ENDS: [&str; 2] = ["io.angzarr.v1.StreamDeleted", "io.angzarr.v1.StreamEnded"];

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
pub(crate) fn is_unwritten(failure: &str, event: &str) {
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

/// Why (ruling 636): what the marker `unwritten!` fails with is unimplemented, as a
/// function that was left out is: a dead letter at once, never tried again, and it
/// says which line to replace. A command's sender is told the same.
#[test]
fn a_marked_function_fails_as_unwritten_and_says_where() {
    let at = "src/default_wallet.rs:12";
    let bug: angzarr_embedded::markup::Bug =
        <Bug as angzarr_embedded::Unwritten>::unwritten(at).into();
    let args = [("at".to_string(), at.to_string())];
    let unimplemented = angzarr_embedded::markup::Bug::unimplemented("answer-unwritten", args);
    assert_eq!(format!("{bug:?}"), format!("{unimplemented:?}"));
    let refused = <Failed<Unrefusable> as angzarr_embedded::Unwritten>::unwritten(at);
    assert!(matches!(refused, Failed::Bug(_)), "{refused:?}");
    is_unwritten(&format!("{refused:?}"), at);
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
    ) -> Result<Option<HoldLost>, Bug> {
        Ok(None)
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

/// How a stream is over.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Over {
    Deleted,
    Ended,
}

impl Over {
    /// The stream at `cover`, whose next sequence is `next`, is over so.
    pub(crate) async fn is(self, store: &Mem, cover: &Cover, next: u64) {
        let stream = StreamRef::try_from(cover).unwrap();
        match self {
            Over::Deleted => {
                let purged = store.purge(stream, next, &Default::default()).await;
                purged.unwrap();
            }
            Over::Ended => {
                let kind = Some(meta_event::Kind::Ended(Default::default()));
                let page = [EventPage {
                    meta: None,
                    sequence: Some(Sequence::at(next)),
                    body: Some(event_page::Body::MetaEvent(MetaEvent { kind })),
                    serialization: None,
                }];
                let write = Write::append(&cover.aggregate, stream, next, &page);
                store.write(write).await.unwrap();
            }
        }
    }
}

/// A policy and the buy-in of [`root`] that it follows, started and then over.
struct OfPolicy {
    store: Mem,
    buy_in: Cover,
}

impl OfPolicy {
    fn over(policy: impl BuyInWalletPolicy + Clone, over: Over) -> OfPolicy {
        let mut registry = Registry::new();
        registry
            .with(crate::adapters::Wallet(
                crate::default_wallet::DefaultWallet::default(),
            ))
            .unwrap();
        registry
            .with(crate::adapters::BuyIn(
                crate::default_buy_in::DefaultBuyIn::default(),
            ))
            .unwrap();
        registry
            .with(crate::adapters::BuyInWalletPolicy(policy))
            .unwrap();
        let registry = Arc::new(registry);
        let store = Mem::new();
        let wallet = Uuid::from_bytes([0x0b; 16]);
        accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 9 }), wallet).unwrap();
        let start = StartBuyIn {
            wallet: vec![0x0b; 16],
            cents: 5,
        };
        accept::<adapters::BuyIn>(&store, &registry, 1, any(start), root()).unwrap();
        let of = OfPolicy {
            store,
            buy_in: Cover {
                aggregate: "buyin".to_string(),
                root: Some(root()),
                edition: None,
            },
        };
        assert_eq!(of.position(), 1, "the start is handled");
        let kernel = Attended::new(Kernel::new(Settings::new(registry)));
        block_on_ready(kernel.during(&of.store, over.is(&of.store, &of.buy_in, 1)));
        of
    }

    fn stream(&self) -> StreamRef<'_> {
        StreamRef::try_from(&self.buy_in).unwrap()
    }

    /// The policy's position on the buy-in.
    fn position(&self) -> u64 {
        let key = PositionKey {
            handler: "policy-buyin-wallet",
            stream: self.stream(),
        };
        block_on_ready(self.store.position(key)).unwrap()
    }
}

/// Why (ruling 421, GEN-ANSWER-003, C-1317): what an author writes for a
/// stream's delete is what the runtime calls when one is purged. Were the
/// generated policy not asked, the delete would be a dead letter that no code
/// of the author's could ever cure.
#[test]
fn a_purged_stream_is_told_to_the_policys_own_function() {
    let of = OfPolicy::over(Forgetful, Over::Deleted);
    assert_eq!(letters(&of.store), []);
    assert_eq!(of.position(), 2, "past the delete");
}

/// Why (ruling 421): the function that no author wrote fails as unimplemented,
/// and the failure is the dead letter of the delete or the end itself, so an
/// operator learns which answer is missing.
#[test]
fn a_function_nobody_wrote_leaves_the_delete_or_the_end_as_its_dead_letter() {
    for (over, name) in [(Over::Deleted, ENDS[0]), (Over::Ended, ENDS[1])] {
        let of = OfPolicy::over(
            crate::default_buy_in_wallet_policy::DefaultBuyInWalletPolicy,
            over,
        );
        let letters = letters(&of.store);
        assert_eq!(letters.len(), 1, "{over:?}");
        is_unwritten(&format!("{:?}", letters[0].latest), name);
        assert_eq!(of.position(), 1, "{over:?} waits");
    }
}

/// A policy that holds one cent more when the buy-in it follows is deleted.
#[derive(Clone, Debug, Default)]
struct Settling;

impl BuyInWalletPolicy for Settling {
    fn buy_in_started(
        &self,
        _event: &BuyInStarted,
        _ctx: &PolicyContext,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        Ok(Outputs::new())
    }

    fn stream_deleted(&self, _ctx: &PolicyContext) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        let wallet = Uuid::from_bytes([0x0b; 16]);
        Ok(Outputs::new().send(Hold { cents: 1, wallet }))
    }

    fn refused(
        &self,
        _command: BuyInWalletPolicyCommand,
        _refusal: BuyInWalletPolicyRefusal,
        _ctx: &Refused,
    ) -> Result<Option<HoldLost>, Bug> {
        Err(Bug::new("surface-untranslated"))
    }
}

/// Why (C-2280, C-1728): a policy tells another stream of a delete by a
/// message. The mark that a purge leaves has no correlation, and a message
/// sent because of it was refused as malformed: the other stream was never
/// told. It has the correlation of any message that was given none, its id.
#[test]
fn a_message_sent_because_of_a_delete_is_recorded() {
    let of = OfPolicy::over(Settling, Over::Deleted);
    assert_eq!(letters(&of.store), []);
    assert_eq!(of.position(), 2, "past the delete");
    let wallet = Cover {
        aggregate: "wallet".to_string(),
        root: Some(Uuid::from_bytes([0x0b; 16])),
        edition: None,
    };
    let last = pages(&of.store, &wallet).unwrap().pop().unwrap();
    let recorded = angzarr_embedded::angzarr_router::page_event(&last).cloned();
    assert_eq!(recorded, Some(any(Held { cents: 1 })));
    let meta = last.meta.expect("its meta");
    let cause = meta.causation.as_ref().and_then(|cause| cause.input_id());
    assert!(cause.is_some());
    assert_eq!(meta.correlation_id.as_ref(), cause);
}
