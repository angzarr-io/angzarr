//! concurrency.feature's late copies (C-1492): a wallet refuses a hold, the
//! wallet changes, and a copy of that hold arrives after all.

use angzarr_embedded::ids::reaction_id;
use angzarr_embedded::v1::{
    command_page, ClientProvenance, CommandBook, ConflictMode, Cover, DeliveryOutcome, EventRef,
    Handling, Produced, Sequence,
};

use crate::tests::answer::Answered;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{rejection, Answer};
use crate::tests::policy::bare;
use crate::tests::world::{package, placed, root, Coordinator};

/// The event that leads a handler to the hold, the hold, and the event that a
/// decided hold records.
const DEPOSITED: &str = "FundsDeposited";
const HOLD: &str = "HoldFunds";
const HELD: &str = "FundsHeld";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^wallet "([\w-]+)" at sequence (\d+) refused (a client|a reactor "(\w+)")'s HoldFunds, its type declared STRICT, which stated (?:expected sequence (\d+)|no expected sequence)$"#,
        |w, c| {
            Box::pin(async move {
                let wallet = w.cover("wallet", c.text(0));
                let held: u64 = c.arg(1);
                opened(w, &wallet, held);
                let hold = match c.text(3) {
                    "" => clients(w, &wallet, c.text(4).parse().ok()),
                    reactor => reactors(w, &wallet, reactor, held - 1),
                };
                w.handle(hold).await;
                let answer = w.answer();
                assert!(matches!(answer, Answered::Refused(_)), "{answer:?}");
            })
        },
    ),
    given(
        r#"^wallet "([\w-]+)" has since recorded a deposit that would cover it$"#,
        |w, c| {
            let wallet = w.cover("wallet", c.text(0));
            w.write(&wallet, &[DEPOSITED]);
            done()
        },
    ),
    when(
        r#"^a copy of that HoldFunds, delayed on the way, reaches wallet "[\w-]+"$"#,
        |w, _| {
            Box::pin(async move {
                w.begin();
                let copy = w.last_command();
                w.handle(copy).await;
            })
        },
    ),
    then(
        r"^it is answered a sequence error, and nothing is recorded$",
        |w, _| {
            let answer = w.answer();
            let reason = Some("ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH");
            assert_eq!(answer.reason(), reason, "{answer:?}");
            assert_eq!(asked(w), 0);
            assert_eq!(since_when(w), Vec::<String>::new());
            done()
        },
    ),
    then(
        r#"^wallet "[\w-]+" decides on it, and records the hold$"#,
        |w, _| {
            assert_eq!(w.answer(), Answered::Ok(DeliveryOutcome::Applied));
            assert_eq!(asked(w), 1);
            assert_eq!(since_when(w), [HELD]);
            done()
        },
    ),
];

/// The scenario's wallet.
fn the_wallet(w: &Coordinator) -> Cover {
    w.cover("wallet", "p-1")
}

/// `wallet`, its next sequence `next` and its last event a deposit, short of
/// funds for the first hold it is asked for and for no later one.
fn opened(w: &mut Coordinator, wallet: &Cover, next: u64) {
    let short = rejection(&package("wallet"), "InsufficientFunds");
    let business = w.business("wallet");
    business.every(|a: &mut Answer| a.events = Some(vec![HELD.into()]));
    business.nth(1, |a| a.refuse = Some(short));
    business.sent(HOLD);
    business.conflict(HOLD, ConflictMode::Unspecified);
    let before = usize::try_from(next - 1).expect("a few");
    w.write(wallet, &vec!["WalletOpened"; before]);
    w.write(wallet, &[DEPOSITED]);
}

/// A client's hold, stating the sequence `stated`.
fn clients(w: &mut Coordinator, wallet: &Cover, stated: Option<u64>) -> CommandBook {
    let mut book = w.command(wallet, HOLD);
    let handling = stated.map(|at| Handling {
        expected_sequence: Some(Sequence::at(at)),
    });
    let client = command_page::Provenance::Client(ClientProvenance { handling });
    book.page.as_mut().expect("a page").provenance = Some(client);
    book
}

/// The hold that the reactor `name` sends because of `wallet`'s own deposit at
/// `deposited`, as its coordinator stamps it.
fn reactors(w: &mut Coordinator, wallet: &Cover, name: &str, deposited: u64) -> CommandBook {
    let deposit = EventRef {
        stream: Some(wallet.clone()),
        sequence: Some(Sequence::at(deposited)),
    };
    let hold = format!("{}{HOLD}", package("wallet"));
    let id = reaction_id(&deposit, name, placed(wallet, &hold));
    let mut book = w.command(wallet, HOLD);
    let page = book.page.as_mut().expect("a page");
    page.command_id = Some(id.expect("the hold's id"));
    page.correlation_id = Some(root("p-1"));
    page.provenance = Some(command_page::Provenance::Produced(Produced {
        causation: Some(deposit),
        component: name.to_string(),
        depth: 1,
    }));
    book
}

/// How often the wallet's business code was handed the hold since the when.
fn asked(w: &mut Coordinator) -> usize {
    let delivered = w.business("wallet").delivered();
    let payloads = delivered.iter().filter_map(|one| one.payload());
    payloads.filter(|any| bare(any) == HOLD).count()
}

/// The bare types of what the wallet recorded since the when.
fn since_when(w: &Coordinator) -> Vec<String> {
    let persisted = w.persisted(&the_wallet(w));
    (persisted.iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect()
}
