//! policy_refusal.feature's expected sequences (decision 14.196): a
//! process manager or a reactor that answers a wallet's deposit with a
//! hold on that same wallet, stating the sequence it expects the wallet to
//! be at; how the hold is judged; and a target having moved past it told
//! to the handler's refusal callback. The reactor is declared idempotent:
//! its verdicts are reactor_delivery.feature's.

use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_ports::{ChangeCursor, Changes as _};
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::ReactorService;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::ids::reaction_id;
use angzarr_embedded::v1::{
    command_page, component_descriptor, CommandBook, ComponentDescriptor, ConflictMode, Cover,
    DeliveryOutcome, EventRef, Produced, ReactorDescriptor, RefusedCommand, Sequence, TargetMoved,
};
use angzarr_embedded::Registry;

use crate::tests::answer::Answered;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{recorded, rejection, Delivered};
use crate::tests::manager::Answering;
use crate::tests::policies::reaction;
use crate::tests::policy::{bare, locked, payload, Reaction, Root};
use crate::tests::world::{package, root, sref, Coordinator};

/// The event answered, the command it is answered with, and the event a
/// decided hold records.
const DEPOSITED: &str = "FundsDeposited";
const HOLD: &str = "HoldFunds";
const HELD: &str = "FundsHeld";
/// The fact the refusal callback answers, for this "buy-in" root.
const MISSED: &str = "RecordHoldMissed";
const BUY_IN: &str = "the-buy-in";
/// Where the answered deposit is in its wallet's stream.
const TRIGGER: u64 = 3;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^wallet "([\w-]+)" records FundsDeposited at sequence 3, and a (process manager|reactor) "(\w+)" answers it with a HoldFunds for wallet "[\w-]+", expecting it to be at sequence (\d+)$"#,
        |w, c| {
            Box::pin(async move {
                let (wallet, kind): (String, String) = (c.arg(0), c.arg(1));
                answers_deposit(w, &wallet, &kind, c.arg(2), Some(c.arg(3))).await;
            })
        },
    ),
    given(
        r#"^wallet "[\w-]+"'s HoldFunds takes a stale expected sequence as a mismatch$"#,
        |w, _| {
            declares(w, "STRICT");
            done()
        },
    ),
    given(
        r#"^wallet "([\w-]+)" is at sequence (\d+)(?: by then)?$"#,
        |w, c| {
            is_at(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^a reactor "(\w+)" answers wallet "([\w-]+)"'s FundsDeposited at sequence 3 with a HoldFunds for wallet "[\w-]+", expecting it to be at sequence (\d+), and HoldFunds declares (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                declares(w, &c.arg::<String>(3));
                let wallet: String = c.arg(1);
                answers_deposit(w, &wallet, "reactor", c.arg(0), Some(c.arg(2))).await;
            })
        },
    ),
    given(
        r#"^wallet "([\w-]+)" recorded (a deposit|an event) at sequence (\d+)(?: that (commutes with the hold|does not commute with it))?$"#,
        |w, c| {
            recorded_since(w, c.arg(0), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^a reactor "(\w+)" answered wallet "([\w-]+)"'s FundsDeposited with a HoldFunds expecting sequence (\d+), and wallet "[\w-]+" applied it and is now at sequence (\d+)$"#,
        |w, c| {
            Box::pin(async move {
                let (name, wallet): (String, String) = (c.arg(0), c.arg(1));
                let expected = Some(c.arg(2));
                answers_deposit(w, &wallet, "reactor", name.clone(), expected).await;
                let hold = the_hold(w, &name, expected);
                // The hold alone reaches the wallet: the crash is before the
                // deposit is handled, so no reactor is handed it here.
                let desk = w.desk.take();
                w.handle(hold).await;
                w.desk = desk;
                assert_eq!(w.answer(), Answered::Ok(DeliveryOutcome::Applied));
                assert_head(w, c.arg(3));
            })
        },
    ),
    given(
        r#"^"(\w+)"'s coordinator crashed before the FundsDeposited event counted as handled$"#,
        |w, c| {
            let wallet = the_wallet(w);
            assert!(w.position(&c.arg::<String>(0), &wallet) <= TRIGGER, "owed");
            done()
        },
    ),
    given(
        r#"^wallet "([\w-]+)" at sequence (\d+) refused a reactor "(\w+)"'s HoldFunds, sent because of wallet "[\w-]+"'s own FundsDeposited, which (?:expected sequence (\d+), HoldFunds being (STRICT)|stated no expected sequence)$"#,
        |w, c| {
            Box::pin(async move {
                let expected: String = c.arg(3);
                let expected = expected.parse().ok();
                declares(w, &c.arg::<String>(4));
                let (wallet, name): (String, String) = (c.arg(0), c.arg(2));
                answers_deposit(w, &wallet, "reactor", name.clone(), expected).await;
                assert_head(w, c.arg(1));
                refused(w, &name, expected).await;
            })
        },
    ),
    given(
        r#"^wallet "([\w-]+)" has since recorded a deposit that would cover it$"#,
        |w, c| {
            let wallet = w.cover("wallet", &c.arg::<String>(0));
            w.write(&wallet, &[DEPOSITED]);
            done()
        },
    ),
    when(
        r#"^(?:a (?:process manager|reactor) )?"(\w+)" is handed the FundsDeposited event$"#,
        |w, c| Box::pin(async move { handed(w, c.arg(0)).await }),
    ),
    when(
        r#"^the coordinator is handed the FundsDeposited event again, and "(\w+)" answers the same HoldFunds$"#,
        |w, c| {
            Box::pin(async move {
                handed(w, c.arg(0)).await;
                let desk = w.desk.as_ref().expect("a reactor");
                assert_eq!(locked(&desk.calls).answered, 1, "answered again");
            })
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
        r#"^wallet "[\w-]+" records nothing, and its business code is not called$"#,
        |w, _| {
            records_nothing(w);
            assert_eq!(w.business("wallet").delivered(), []);
            done()
        },
    ),
    then(
        r#"^a (?:process manager|reactor) "(\w+)" is told once, through its refusal callback, that the target has moved, expected (\d+) and found (\d+), with no refusal$"#,
        |w, c| {
            told_moved(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^"(\w+)"'s HandleRefusal is told that the target has moved$"#,
        |w, c| {
            told_moved(w, c.arg(0), TRIGGER + 1, TRIGGER + 2);
            records_nothing(w);
            done()
        },
    ),
    then(
        r"^HoldFunds is neither sent again with that expected sequence nor dead-lettered$",
        |w, _| {
            // Sent again, it would be judged again and its handler told
            // again: told once is sent once.
            assert_eq!(w.log.letters(), []);
            done()
        },
    ),
    then(
        r"^the outputs the callback answers are sent as an answer to any refusal$",
        |w, _| {
            callback_sent(w);
            done()
        },
    ),
    then(
        r#"^wallet "[\w-]+" decides on HoldFunds(, handed the deposit as what it has not seen)?$"#,
        |w, c| {
            let handed_deposit = !c.arg::<String>(0).is_empty();
            decides(w, handed_deposit);
            done()
        },
    ),
    then(r#"^wallet "[\w-]+" records the hold$"#, |w, _| {
        records_the_hold(w);
        done()
    }),
    then(
        r#"^wallet "[\w-]+" answers HoldFunds DUPLICATE, and records nothing more$"#,
        |w, _| {
            answers_duplicate(w);
            done()
        },
    ),
    then(
        r"^it is answered that the target has moved, and nothing is recorded$",
        |w, _| {
            let answer = w.answer();
            let reason = Some("ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH");
            assert_eq!(answer.reason(), reason, "{answer:?}");
            records_nothing(w);
            done()
        },
    ),
    then(
        r#"^wallet "[\w-]+" decides on it, and may record the hold$"#,
        |w, _| {
            assert_eq!(w.answer(), Answered::Ok(DeliveryOutcome::Applied));
            decides(w, false);
            records_the_hold(w);
            done()
        },
    ),
];

/// What the reactor was asked.
#[derive(Default)]
struct Calls {
    /// How often its effect answered the deposit.
    answered: usize,
    /// Every refusal its callback was handed.
    refused: Vec<RefusedCommand>,
}

/// The scenario's reactor: it answers its wallet's deposit at
/// [`TRIGGER`] with a hold on that wallet, and a refusal of it with
/// [`MISSED`].
#[derive(Clone)]
pub(crate) struct Desk {
    name: String,
    expecting: Option<u64>,
    calls: Arc<Mutex<Calls>>,
}

impl Desk {
    /// Whether it is the reactor `name`.
    pub(crate) fn is(&self, name: &str) -> bool {
        self.name == name
    }

    /// How often its refusal callback was called.
    pub(crate) fn refusals(&self) -> usize {
        locked(&self.calls).refused.len()
    }

    /// It, registered into `registry` by its descriptor.
    pub(crate) fn register(&self, registry: &mut Registry) {
        let descriptor = ComponentDescriptor {
            name: self.name.clone(),
            rules_version: "conformance".to_string(),
            kind: Some(component_descriptor::Kind::Reactor(ReactorDescriptor {
                input_aggregates: vec!["wallet".to_string()],
                sends: vec![
                    format!("{}{HOLD}", package("wallet")),
                    format!("{}{MISSED}", package("buy-in")),
                ],
                idempotent: true,
                per_call: 0,
                state: None,
            })),
        };
        let registered = registry.idempotent_reactor(descriptor, self.clone());
        registered.unwrap_or_else(|e| panic!("{} registers: {e}", self.name));
    }
}

impl ReactorService for Desk {
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactorTrigger,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        Box::pin(async move {
            let book = req.trigger.clone().unwrap_or_default();
            let deposit = (book.pages.iter()).find(|page| page.plain_sequence() == TRIGGER);
            let outputs: Vec<cpb::Output> = (deposit.into_iter())
                .map(|page| hold(self.expecting).output(&book, page))
                .map(|output| cpb::Output {
                    cover: book.cover.clone(),
                    ..output
                })
                .collect();
            locked(&self.calls).answered += outputs.len();
            Ok(cpb::ReactorResponse {
                state: None,
                outputs,
            })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        req: &'a cpb::ReactorRefusal,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move {
            let refused = req.refusal.clone().unwrap_or_default();
            let trigger = refused.trigger.clone().unwrap_or_default();
            locked(&self.calls).refused.push(refused);
            let output = |page| missed().output(&trigger, page);
            Ok(cpb::HandleRefusalResponse {
                state: None,
                outputs: trigger.pages.iter().map(output).collect(),
            })
        })
    }
}

/// The hold a deposit is answered with, for the wallet "p-1".
fn hold(expecting: Option<u64>) -> Reaction {
    Reaction {
        expecting,
        ..reaction(DEPOSITED, "wallet", HOLD, Root::Named("p-1".to_string()))
    }
}

/// The fact a refused hold is answered with.
fn missed() -> Reaction {
    Reaction {
        arm: crate::tests::policy::Arm::Fact,
        ..reaction(HOLD, "buy-in", MISSED, Root::Named(BUY_IN.to_string()))
    }
}

// ------------------------------------------------------------------- givens

/// The scenario's wallet.
fn the_wallet(w: &Coordinator) -> Cover {
    w.cover("wallet", "p-1")
}

/// HoldFunds declares conflict mode `mode`.
fn declares(w: &mut Coordinator, mode: &str) {
    let mode = match mode {
        "AGGREGATE_HANDLES" => ConflictMode::AggregateHandles,
        "COMMUTATIVE" => ConflictMode::Commutative,
        _ => ConflictMode::Unspecified,
    };
    w.business("wallet").conflict(HOLD, mode);
}

/// `wallet` holds its deposit at [`TRIGGER`], the feed's cursor taken
/// before it, and the `kind` `name` answers it with a hold expecting
/// `expected`.
async fn answers_deposit(
    w: &mut Coordinator,
    wallet: &str,
    kind: &str,
    name: String,
    expected: Option<u64>,
) {
    assert_eq!(wallet, "p-1", "the wallet the hold is for");
    let hold_records = |a: &mut crate::tests::business::Answer| a.events = Some(vec![HELD.into()]);
    w.business("wallet").every(hold_records);
    w.business("wallet").sent(HOLD);
    w.business("buy-in").declare_fact(MISSED);
    let cover = the_wallet(w);
    w.write(&cover, &["WalletOpened"; TRIGGER as usize]);
    let since = w.store.changes_cursor().await.expect("the feed's cursor");
    w.write(&cover, &[DEPOSITED]);
    w.deposited = Some(since);
    if kind == "reactor" {
        w.desk = Some(Desk {
            name,
            expecting: expected,
            calls: Arc::default(),
        });
        return;
    }
    crate::tests::pm_events::define(w, &name, "buy-ins", &[("wallet", DEPOSITED)]);
    crate::tests::pm_events::answers(w, &name, DEPOSITED, Vec::new(), vec![hold(expected)]);
    let mut script = locked(&w.managers.last().expect("defined").script);
    script.refusal_answers.push(Answering {
        on: HOLD.to_string(),
        events: Vec::new(),
        outputs: vec![missed()],
    });
}

/// `wallet`'s next event is at `at`: what it lacks, recorded.
fn is_at(w: &mut Coordinator, wallet: String, at: u64) {
    let cover = w.cover("wallet", &wallet);
    let held = w.pages(&cover).len() as u64;
    let more = usize::try_from(at - held).expect("not past it");
    w.write(&cover, &vec!["WalletNoted"; more]);
}

fn assert_head(w: &Coordinator, at: u64) {
    assert_eq!(w.pages(&the_wallet(w)).len() as u64, at, "the wallet's");
}

/// `wallet` recorded a deposit at `at`, or an event declared to commute
/// with the hold, or one declared to commute with nothing.
fn recorded_since(w: &mut Coordinator, wallet: String, at: u64, commuting: String) {
    let event = match commuting.as_str() {
        "" => DEPOSITED,
        _ => "LimitRaised",
    };
    if commuting.starts_with("commutes") {
        w.business("wallet").commutes(HELD, &[event]);
    }
    let cover = w.cover("wallet", &wallet);
    assert_eq!(w.pages(&cover).len() as u64, at, "at sequence {at}");
    w.write(&cover, &[event]);
}

/// The hold the reactor `name` sends because of the wallet's deposit, as
/// its coordinator stamps it.
fn the_hold(w: &mut Coordinator, name: &str, expected: Option<u64>) -> CommandBook {
    let wallet = the_wallet(w);
    let deposit = EventRef {
        stream: Some(wallet.clone()),
        sequence: Some(Sequence::at(TRIGGER)),
    };
    let mut book = w.command(&wallet, HOLD);
    let page = book.page.as_mut().expect("a page");
    page.command_id = reaction_id(&deposit, name, 0).ok();
    page.correlation_id = Some(root("p-1"));
    page.expected_sequence = expected.map(Sequence::at);
    page.provenance = Some(command_page::Provenance::Produced(Produced {
        causation: Some(deposit),
        component: name.to_string(),
        depth: 1,
    }));
    book
}

/// The hold, refused by the wallet as short of funds: what it was short of
/// it has from its next answer on.
async fn refused(w: &mut Coordinator, name: &str, expected: Option<u64>) {
    let short = rejection(&package("wallet"), "InsufficientFunds");
    w.business("wallet").nth(1, |a| a.refuse = Some(short));
    let book = the_hold(w, name, expected);
    w.handle(book).await;
    let answer = w.answer();
    assert!(matches!(answer, Answered::Refused(_)), "{answer:?}");
}

// -------------------------------------------------------------------- whens

/// The deposit handed to `name`: its position moved to it, then the bus
/// driven from the cursor taken before it was recorded.
async fn handed(w: &mut Coordinator, name: String) {
    w.begin();
    let cover = the_wallet(w);
    let marked = angzarr_embedded::testing::mark(&w.store, &name, sref(&cover), TRIGGER);
    marked.await.expect("the position is written");
    let since: Option<ChangeCursor> = w.deposited.clone();
    let (registry, store) = (Arc::new(w.registry()), w.store.clone());
    let kernel = w.kernel(&registry);
    let drive = kernel.drive(&store, since.as_ref(), None);
    w.logged.during(drive).await.expect("the drive ends");
}

// -------------------------------------------------------------------- thens

/// The bare types of what the wallet recorded since the when.
fn since_when(w: &Coordinator) -> Vec<String> {
    let persisted = w.persisted(&the_wallet(w));
    (persisted.iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect()
}

fn records_nothing(w: &Coordinator) {
    assert_eq!(since_when(w), Vec::<String>::new(), "the wallet's");
}

fn records_the_hold(w: &Coordinator) {
    assert_eq!(since_when(w), [HELD]);
}

/// The refusals `name`'s callback was handed.
fn refusals_of(w: &Coordinator, name: &str) -> Vec<RefusedCommand> {
    if let Some(desk) = w.desk.as_ref().filter(|desk| desk.is(name)) {
        return locked(&desk.calls).refused.clone();
    }
    let def = w.managers.iter().find(|def| def.name == name);
    let script = locked(&def.expect("a process manager").script);
    (script.refusals.iter())
        .filter_map(|handed| handed.refused.clone())
        .collect()
}

/// `name` was told once that the wallet moved: the hold as it was sent, no
/// refusal, and where the wallet was.
fn told_moved(w: &mut Coordinator, name: String, expected: u64, actual: u64) {
    let told = refusals_of(w, &name);
    let [told] = &told[..] else {
        panic!("told once: {told:?}");
    };
    let moved = TargetMoved {
        expected: Some(Sequence::at(expected)),
        actual: Some(Sequence::at(actual)),
    };
    assert_eq!(told.moved, Some(moved));
    assert_eq!(told.refusal, None, "no refusal");
    let sent = the_hold(w, &name, Some(expected));
    assert_eq!(told.command, Some(sent), "the command as it was sent");
}

/// The callback's fact reached the buy-in it is for, once, and the deposit
/// is handled.
fn callback_sent(w: &mut Coordinator) {
    let handed: Vec<(Option<Cover>, Option<String>)> = (w.business("buy-in").delivered().iter())
        .map(|d| (d.cover(), d.payload().map(|any| bare(&any))))
        .collect();
    let buy_in = w.cover("buy-in", BUY_IN);
    assert_eq!(handed, [(Some(buy_in.clone()), Some(MISSED.to_string()))]);
    let kept: Vec<String> = (w.pages(&buy_in).iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(|any| any.type_url.clone())
        .collect();
    assert_eq!(kept, [payload("buy-in", recorded(MISSED)).type_url]);
}

/// The wallet's business code was handed the hold once; `handed_deposit`,
/// whether with the deposit recorded past what the hold expected.
fn decides(w: &mut Coordinator, handed_deposit: bool) {
    let delivered = w.business("wallet").delivered();
    let [one] = &delivered[..] else {
        panic!("decided once: {delivered:?}");
    };
    assert_eq!(one.payload().map(|any| bare(&any)).as_deref(), Some(HOLD));
    if handed_deposit {
        let window = &Delivered::command(one).expect("a command").window;
        let unseen: Vec<(u64, Option<String>)> = (window.iter())
            .map(|page| {
                let event = angzarr_embedded::angzarr_router::page_event(page);
                (page.plain_sequence(), event.map(bare))
            })
            .collect();
        assert_eq!(unseen, [(TRIGGER + 1, Some(DEPOSITED.to_string()))]);
    }
}

/// The same hold, under its command id, is known: the wallet's business
/// code is not asked, it records nothing more, and the deposit is handled.
fn answers_duplicate(w: &mut Coordinator) {
    assert_eq!(w.business("wallet").delivered(), []);
    records_nothing(w);
    assert_eq!(w.log.letters(), []);
    let name = w.desk.as_ref().expect("a reactor").name.clone();
    let past = w.position(&name, &the_wallet(w));
    assert!(past > TRIGGER, "the deposit is handled, not at {past}");
}
