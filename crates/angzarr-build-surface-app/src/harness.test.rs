//! An author's own tests, as short as they can be: an aggregate told commands and
//! facts by the harness, and a policy, a reactor, a projector and a callback called as
//! the functions they are, with a context made of a root. What these tests would
//! otherwise need is a registry, a stream's name and ids that say nothing.

use angzarr_embedded::testing::{Harness, Ready as _};

use crate::adapters;
use crate::default_balances::DefaultBalances;
use crate::default_buy_in_wallet_policy::DefaultBuyInWalletPolicy;
use crate::default_label_printer::DefaultLabelPrinter;
use crate::default_wallet::DefaultWallet;
use crate::domain::surface::v1::*;
use crate::fixtures::at;

fn wallet() -> Harness<adapters::Wallet> {
    Harness::of(adapters::Wallet(DefaultWallet::default()))
}

/// Why: a fact is told by a source, not by a client, and is never refused. A test must
/// be able to tell one as shortly as it sends a command, on the state the commands left.
#[test]
fn an_aggregate_is_tested_with_commands_and_facts() {
    let mut wallet = wallet();
    wallet.given([Opened {}.into()]);

    let deposited = Deposited {
        cents: 500,
        at: at(2),
    };
    let rewarded = Rewarded { cents: 50 };
    let deposit = wallet.when(Deposit { cents: 500 });
    assert_eq!(deposit.events(), [deposited.into(), rewarded.into()]);

    let paid = wallet.when_fact(Payout { cents: 250 });
    assert_eq!(paid.events(), [PaidOut { cents: 250 }.into()]);
    let refused = PayoutRefused {
        cents: 400,
        short: 100,
    };
    let paid = wallet.when_fact(Payout { cents: 400 });
    assert_eq!(paid.events(), [refused.into()]);
    assert_eq!(wallet.state().ledger.balance(), 300);
}

/// Why: a type with a (root) field says itself for which stream it is, and one that
/// names another is malformed. So the harness can be put on the stream it names.
#[test]
fn a_command_that_names_its_stream_is_tested_on_it() {
    let alice = WalletRoot::natural("alice").unwrap();
    let mut wallet = wallet().on(&alice);
    wallet.given([Opened {}.into()]);
    let hold = Hold {
        cents: 0,
        wallet: alice.uuid().clone(),
    };
    assert_eq!(wallet.when(hold).events(), [Held { cents: 0 }.into()]);
}

/// Why: what a policy answers is the messages it sends, and to whom. A test says them as
/// the policy does; were they not comparable, it would read packed bytes. One sent to
/// another stream, or saying something else, is another answer.
#[test]
fn what_a_policy_sends_is_compared_as_it_is_written() {
    let alice = WalletRoot::natural("alice").unwrap();
    let started = |cents| {
        let event = BuyInStarted {
            wallet: alice.uuid().value.to_vec(),
            cents,
        };
        let buy_in = BuyInRoot::natural("order-1").unwrap();
        DefaultBuyInWalletPolicy.buy_in_started(&event, &PolicyContext::about(&buy_in))
    };
    let hold = |root: &WalletRoot, cents| {
        let wallet = root.uuid().clone();
        Outputs::new().send(Hold { cents, wallet })
    };
    assert_eq!(started(30).unwrap(), hold(&alice, 30));
    assert_ne!(started(31).unwrap(), hold(&alice, 30));
    let bob = WalletRoot::natural("bob").unwrap();
    assert_ne!(started(30).unwrap(), hold(&bob, 30));
}

/// Why: a reactor is often about the stream its event came from, which the context names;
/// a test that could not say which would build the context from its parts.
#[test]
fn a_reactor_is_told_which_stream_its_event_is_of() {
    let order = OrderRoot::natural("order-1").unwrap();
    let placed = OrderPlaced {
        address: "Elm Street 1".to_string(),
    };
    let printer = DefaultLabelPrinter::default();
    let ctx = ReactorContext::about(&order);
    let sent = printer.order_placed(&placed, &ctx).ready().unwrap();
    assert_eq!(sent, Outputs::new().send_to(order, RecordLabel {}));
}

/// Why: the refusal callback has the refused command and its refusal beside its context,
/// so a test of one needs no refused command book.
#[test]
fn a_callback_is_tested_without_a_command_book() {
    let hold = Hold {
        cents: 30,
        wallet: WalletRoot::natural("alice").unwrap().uuid().clone(),
    };
    let ctx = Refused::about(&BuyInRoot::natural("order-1").unwrap());
    let command = BuyInWalletPolicyCommand::Hold(hold);
    let refusal = BuyInWalletPolicyRefusal::InsufficientFunds(InsufficientFunds { short: 20 });
    let lost = DefaultBuyInWalletPolicy.refused(command, refusal, &ctx);
    assert_eq!(lost, Ok(Some(HoldLost { short: 20 })));
}

/// Why: a projector writes under the stream its event is of, which its context names.
#[test]
fn a_projector_is_told_which_stream_its_event_is_of() {
    let alice = WalletRoot::natural("alice").unwrap();
    let ctx = ProjectionContext::about(&alice);
    assert_eq!((ctx.stream(), ctx.sequence()), (&alice.stream(), 0));
    let deposited = Deposited {
        cents: 5,
        at: at(1),
    };
    let mut balances = DefaultBalances::default();
    assert_eq!(balances.deposited(&deposited, &ctx).ready(), Ok(()));
}
