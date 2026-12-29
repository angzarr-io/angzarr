//! The policy's one refusal callback on the generated surface: its
//! interface method called on the implementation, and a refused hold
//! flowing back to the buy-in through the generated registration; and its
//! reaction's `Bug`, marked retryable, retried to the kernel's cap, on the
//! running handlers and served, a plain one dead-lettered at
//! once.

use angzarr_embedded::Settings;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use angzarr_embedded::angzarr_bus;
use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::testing::Attended;
use angzarr_embedded::v1::{
    CommandBook, CommandPage, Cover, EventMeta, EventRef, Produced, Sequence, Uuid, command_page,
};
use angzarr_embedded::{Answer, Any, Failure, Kernel, Letter, Registry};

use super::*;
use crate::adapters;
use crate::fixtures::*;

/// The buy-in stream whose BuyInStarted set the hold off.
fn trigger() -> EventRef {
    EventRef {
        stream: Some(Cover {
            aggregate: "buyin".to_string(),
            root: Some(Uuid::from_bytes([0x0c; 16])),
            edition: None,
        }),
        sequence: Some(Sequence::at(0)),
    }
}

/// The id the refused hold's book carries.
fn hold_id() -> Uuid {
    Uuid::from_bytes([0x09; 16])
}

/// The refusal of a hold for `cents` the policy sent, refused with
/// `refusal`, as its refusal callback is handed it.
fn hold_refused(cents: i64, refusal: Any) -> Refused {
    let command = CommandBook {
        cover: Some(Cover {
            aggregate: "wallet".to_string(),
            root: Some(root()),
            edition: None,
        }),
        page: Some(CommandPage {
            payload: Some(any(Hold {
                cents,
                wallet: root(),
            })),
            provenance: Some(command_page::Provenance::Produced(Produced {
                causation: Some(trigger()),
                component: "policy-buyin-wallet".to_string(),
                depth: 1,
            })),
            command_id: Some(hold_id()),
            correlation_id: Some(Uuid::from_bytes([0x0c; 16])),
            serialization: None,
        }),
    };
    Refused::new(command, refusal, trigger(), EventMeta::default())
}

/// The callback's answer to `refused`, its command and refusal read as
/// the generated choices the policy declares: its compensation.
fn answer(refused: &Refused) -> Result<Option<HoldLost>, Bug> {
    let (command, refusal) = BuyInWalletPolicyRefusal::read(refused)?;
    DefaultBuyInWalletPolicy.refused(command, refusal, refused)
}

/// The buy-in's `HoldLost` of `short`.
fn lost(short: i64) -> Option<HoldLost> {
    Some(HoldLost { short })
}

/// The refusal callback is handed the refused command and its typed
/// refusal, each as the generated choice the policy declares, read from
/// the answer, and answers its compensation (C-1078): the buy-in's fact
/// `HoldLost`, naming no target; run by the generated registration, a hold the wallet
/// refuses comes back to the buy-in as that fact, which it records.
#[test]
fn the_refused_callback_compensates_with_the_sources_own_fact() {
    let refused = hold_refused(30, any(InsufficientFunds { short: 20 }));
    assert_eq!(
        BuyInWalletPolicyRefusal::read(&refused),
        Ok((
            BuyInWalletPolicyCommand::Hold(Hold {
                cents: 30,
                wallet: root(),
            }),
            BuyInWalletPolicyRefusal::InsufficientFunds(InsufficientFunds { short: 20 }),
        ))
    );
    assert_eq!(answer(&refused), Ok(lost(20)));

    let mut registry = Registry::new();
    registry.with(crate::components()).unwrap();
    let registry = Arc::new(registry);
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 10 }), root()).unwrap();
    let buy_in = Uuid::from_bytes([0x0c; 16]);
    let start = StartBuyIn {
        wallet: root().value.to_vec(),
        cents: 30,
    };
    let mut book = send("buyin", 2, any(start), Some(buy_in.clone()));
    book.cover.as_mut().unwrap().root = Some(buy_in.clone());
    let started = handle::<adapters::BuyIn>(&store, &registry, 2, book);
    assert!(matches!(started, Ok(Answer::Accepted(_))), "{started:?}");
    let cover = Cover {
        aggregate: "buyin".to_string(),
        root: Some(buy_in),
        edition: None,
    };
    let last = pages(&store, &cover).unwrap().pop().unwrap();
    let recorded = angzarr_embedded::angzarr_router::page_event(&last).cloned();
    assert_eq!(recorded, Some(any(BuyInFailed { short: 20 })));
}

/// The callback answers a fact: a refusal it
/// has an answer for is compensated; one it has none for is its error, a
/// `Bug`, as there is no declining.
#[test]
fn a_callback_answers_or_fails() {
    let funds = hold_refused(30, any(InsufficientFunds { short: 20 }));
    assert_eq!(answer(&funds), Ok(lost(20)));
    // The event that it asks for is none of its: its fault, and so its letter.
    let closed = hold_refused(30, any(WalletClosed {})).because_of(HoldLost { short: 1 });
    let error = answer(&closed).expect_err("another event than it asks for");
    assert_eq!(error.code(), "event-unreadable");
    let cause = &error.args[0].1;
    assert!(cause.contains("payload-unknown-type"), "{cause}");
}

/// Why (rulings 678 and 680, C-2298): the refusal comes with the whole event, so
/// nothing is copied into a command for its sake; and an author must be able to
/// tell an event that was deleted meanwhile from one of another type.
#[test]
fn a_refusal_comes_with_the_whole_event_that_led_to_it() {
    let closed = || hold_refused(30, any(WalletClosed {}));
    let started = BuyInStarted {
        cents: 45,
        wallet: root().value.to_vec(),
    };
    assert_eq!(answer(&closed().because_of(started)), Ok(lost(45)));
    let deleted = closed().because_deleted();
    assert_eq!(answer(&deleted), Ok(None));
}

/// The callback's `Bug` is its answer: its code and args, the refused
/// command named from the book it was handed.
#[test]
fn the_callbacks_bug_carries_its_code_and_args() {
    let refused = hold_refused(
        30,
        any(InsufficientFunds {
            short: IMPOSSIBLE_SHORT,
        }),
    );
    let error = answer(&refused).expect_err("the callback failed");
    assert_eq!(error.code(), "surface-impossible-short");
    assert_eq!(
        error.args,
        [
            ("short", IMPOSSIBLE_SHORT.to_string()),
            ("command", hold_id().to_string()),
        ]
    );
}

/// A second implementation of the policy, beside the first: it holds half
/// the stake. It writes no `Sends` impl: its reaction's `Outputs` carry the
/// domain layer's `BuyInWalletPolicySends`, which sends exactly what the
/// proto's `sends` declares.
struct HalfHold;

impl BuyInWalletPolicy for HalfHold {
    fn buy_in_started(
        &self,
        event: &BuyInStarted,
        _ctx: &PolicyContext,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        let wallet = Uuid {
            value: event.wallet.clone().into(),
        };
        let cents = event.cents / 2;
        Ok(Outputs::new().send(Hold { cents, wallet }))
    }

    fn refused(
        &self,
        _command: BuyInWalletPolicyCommand,
        _refusal: BuyInWalletPolicyRefusal,
        _ctx: &Refused,
    ) -> Result<Option<HoldLost>, Bug> {
        Err(Bug::new("surface-half-hold-refused"))
    }
}

/// Every implementation of a policy sends what its proto declares (the
/// sends marker is generated per policy, not per implementation): a second
/// implementation, registered by the generated function in the first's
/// place, sends the declared Hold with no impl of its own, and the wallet
/// records the hold it decided.
#[test]
fn a_second_implementation_sends_what_the_proto_declares() {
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
        .with(crate::adapters::BuyInWalletPolicy(HalfHold))
        .unwrap();
    let registry = Arc::new(registry);
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 10 }), root()).unwrap();
    let buy_in = Uuid::from_bytes([0x0c; 16]);
    let start = StartBuyIn {
        wallet: root().value.to_vec(),
        cents: 8,
    };
    accept::<adapters::BuyIn>(&store, &registry, 2, any(start), buy_in).unwrap();
    let wallet = Cover {
        aggregate: "wallet".to_string(),
        root: Some(root()),
        edition: None,
    };
    let last = pages(&store, &wallet).unwrap().pop().unwrap();
    let recorded = angzarr_embedded::angzarr_router::page_event(&last).cloned();
    assert_eq!(recorded, Some(any(Held { cents: 4 })));
}

/// A policy that compensates a refused hold with nothing, as its refusal
/// callback may.
struct Shrugs;

impl BuyInWalletPolicy for Shrugs {
    fn buy_in_started(
        &self,
        event: &BuyInStarted,
        ctx: &PolicyContext,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        DefaultBuyInWalletPolicy.buy_in_started(event, ctx)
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

/// A refusal compensated with nothing is answered: the buy-in records only
/// its start, nothing is dead-lettered, and the call is accepted.
#[test]
fn a_refusal_answered_with_nothing_sends_nothing() {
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
        .with(crate::adapters::BuyInWalletPolicy(Shrugs))
        .unwrap();
    let registry = Arc::new(registry);
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 10 }), root()).unwrap();
    let buy_in = Uuid::from_bytes([0x0c; 16]);
    let start = StartBuyIn {
        wallet: root().value.to_vec(),
        cents: 30,
    };
    let mut book = send("buyin", 2, any(start), Some(buy_in.clone()));
    book.cover.as_mut().unwrap().root = Some(buy_in.clone());
    let started = handle::<adapters::BuyIn>(&store, &registry, 2, book);
    assert!(matches!(started, Ok(Answer::Accepted(_))), "{started:?}");
    assert_eq!(letters(&store), []);
    let cover = Cover {
        aggregate: "buyin".to_string(),
        root: Some(buy_in),
        edition: None,
    };
    assert_eq!(pages(&store, &cover).unwrap().len(), 1, "only its start");
}

// ------------------------------------------------------------ retryable

/// The policy, its downstream down for its next `down` reactions (a
/// retryable bug, UNAVAILABLE), or `broken` (a plain bug); else the first
/// implementation's hold. Every reaction counted in `tries`.
#[derive(Clone, Default)]
struct Flaky {
    down: Arc<AtomicU32>,
    broken: bool,
    tries: Arc<AtomicU32>,
}

impl Flaky {
    /// Down for its first `n` reactions.
    fn down_for(n: u32) -> Flaky {
        let flaky = Flaky::default();
        flaky.down.store(n, Ordering::SeqCst);
        flaky
    }

    /// A plain bug on every reaction.
    fn broken() -> Flaky {
        Flaky {
            broken: true,
            ..Flaky::default()
        }
    }

    fn tries(&self) -> u32 {
        self.tries.load(Ordering::SeqCst)
    }

    /// Whether this reaction finds its downstream down, counting it off.
    fn is_down(&self) -> bool {
        let less = |left: u32| left.checked_sub(1);
        self.down
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, less)
            .is_ok()
    }
}

impl BuyInWalletPolicy for Flaky {
    fn buy_in_started(
        &self,
        event: &BuyInStarted,
        ctx: &PolicyContext,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        self.tries.fetch_add(1, Ordering::SeqCst);
        if self.broken {
            return Err(Bug::new("surface-hold-broken").arg("cents", event.cents));
        }
        if self.is_down() {
            return Err(Bug::new("surface-wallet-unreachable")
                .arg("cents", event.cents)
                .retryable(RetryableStatus::Unavailable));
        }
        DefaultBuyInWalletPolicy.buy_in_started(event, ctx)
    }

    fn refused(
        &self,
        command: BuyInWalletPolicyCommand,
        refusal: BuyInWalletPolicyRefusal,
        ctx: &Refused,
    ) -> Result<Option<HoldLost>, Bug> {
        DefaultBuyInWalletPolicy.refused(command, refusal, ctx)
    }
}

/// The buy-in the tests start.
fn buy_in() -> Uuid {
    Uuid::from_bytes([0x0c; 16])
}

/// The start of a buy-in of 8 on the wallet at [`root`], as command 2.
fn start() -> CommandBook {
    let start = StartBuyIn {
        wallet: root().value.to_vec(),
        cents: 8,
    };
    let mut book = send("buyin", 2, any(start), Some(buy_in()));
    book.cover.as_mut().unwrap().root = Some(buy_in());
    book
}

/// The wallet and the buy-in, and `policy` inline when given.
fn wallet_and_buy_in(policy: Option<Flaky>) -> Registry {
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
    if let Some(policy) = policy {
        registry
            .with(crate::adapters::BuyInWalletPolicy(policy))
            .unwrap();
    }
    registry
}

/// Whether the wallet at [`root`] holds the stake of 8.
fn held(store: &Mem) -> bool {
    let wallet = Cover {
        aggregate: "wallet".to_string(),
        root: Some(root()),
        edition: None,
    };
    let pages = pages(store, &wallet).unwrap_or_default();
    let mut events = pages
        .iter()
        .filter_map(angzarr_embedded::angzarr_router::page_event);
    events.any(|event| *event == any(Held { cents: 8 }))
}

/// What [`started_retrying`] came to: what the start answered, the bus's
/// reports, its dead letters, the waits and the store.
struct Started {
    answered: Result<Answer, Failure<Infallible>>,
    failed: Vec<angzarr_bus::Failed>,
    letters: Vec<Letter>,
    waited: Vec<Duration>,
    store: Mem,
}

/// A wallet opened with 10, then a buy-in of 8 started on it through a
/// kernel retrying as [`two_retries`], `policy` registered, its handlers
/// running.
fn started_retrying(policy: &Flaky) -> Started {
    let registry = Arc::new(wallet_and_buy_in(Some(policy.clone())));
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 10 }), root()).unwrap();
    let (waits, reports) = (Arc::new(Waits::default()), Reports::new());
    let kernel = Attended::new(Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(two_retries())
            .time_with(waits.clone()),
    ))
    .told(reports.told());
    let answered = block_on(kernel.handle::<adapters::BuyIn, _>(&store, start(), now(2)));
    Started {
        answered,
        failed: reports.failed(),
        letters: letters(&store),
        waited: waits.waited(),
        store,
    }
}

/// Why: a policy whose downstream is down for now marks its bug retryable
/// (`Bug::retryable`, UNAVAILABLE), and the kernel reacts to the trigger
/// again after each backoff rather than dead-lettering a reaction a retry
/// would have sent: two failed reactions, then the hold lands, no letter.
#[test]
fn a_retryable_bug_is_retried_until_the_policy_recovers() {
    let policy = Flaky::down_for(2);
    let Started {
        answered,
        letters,
        waited,
        store,
        ..
    } = started_retrying(&policy);
    assert!(matches!(answered, Ok(Answer::Accepted(_))), "{answered:?}");
    assert_eq!(policy.tries(), 3, "a reaction and two retries");
    assert_eq!(
        waited,
        [Duration::from_millis(10), Duration::from_millis(20)]
    );
    assert!(held(&store), "the hold landed");
    assert!(letters.is_empty(), "{letters:?}");
}

/// Why: a retryable bug is retried to the cap, never forever: then the
/// step fails, reported to the host and dead-lettered (never the caller's,
/// decision 14.171),
/// and nothing is sent.
#[test]
fn a_retryable_bug_fails_the_step_at_the_cap() {
    let policy = Flaky::down_for(u32::MAX);
    let Started {
        answered,
        failed,
        letters,
        waited,
        store,
        ..
    } = started_retrying(&policy);
    assert!(matches!(answered, Ok(Answer::Accepted(_))), "{answered:?}");
    let outcomes: Vec<_> = failed.iter().map(|failed| failed.outcome).collect();
    let given_up = angzarr_bus::Outcome::DeadLettered { behind: false };
    let tried = angzarr_bus::Outcome::Tried;
    assert_eq!(outcomes, [tried, tried, tried, given_up], "given up once");
    assert_eq!(letters[0].failures, 3, "{letters:?}");
    assert_eq!(policy.tries(), 3, "a reaction and two retries");
    assert!(
        waited.starts_with(&[10, 20].map(Duration::from_millis)),
        "{waited:?}"
    );
    assert!(!held(&store), "nothing sent");
}

/// Why: a plain `Bug` keeps its meaning, a defect:
/// with retrying on it is still reacted once, never waited on, and its
/// trigger dead-lettered.
#[test]
fn a_plain_bug_is_dead_lettered_at_once_with_retrying_on() {
    let policy = Flaky::broken();
    let Started {
        answered,
        letters,
        store,
        ..
    } = started_retrying(&policy);
    assert!(matches!(answered, Ok(Answer::Accepted(_))), "{answered:?}");
    assert_eq!(policy.tries(), 1, "reacted once");
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].failures, 1);
    assert!(!held(&store));
}
