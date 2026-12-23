//! The policy's one refusal callback on the generated surface: its
//! interface method called on the implementation, and a refused hold
//! flowing back to the buy-in through the generated registration; and its
//! reaction's `Bug`, marked retryable, retried to the kernel's cap, driven
//! with a served bus's semantics and served, a plain one dead-lettered at
//! once.

use angzarr_embedded::Settings;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use angzarr_embedded::Driven;
use angzarr_embedded::angzarr_bus::{self, Bus as _};
use angzarr_embedded::angzarr_router::cpb::Output;
use angzarr_embedded::angzarr_router::policy::fact;
use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::testing::block_on_ready;
use angzarr_embedded::v1::AngzarrDeadLetter;
use angzarr_embedded::v1::{
    CommandBook, CommandPage, Cover, EventMeta, EventRef, Produced, Sequence, Uuid, command_page,
};
use angzarr_embedded::{
    Answer, Any, Bus, DeadLetterStore as _, Failure, Host, Kernel, MemoryDeadLetters, Registry,
    StreamRef,
};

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
            expected_sequence: None,
        }),
    };
    Refused::new(command, refusal, trigger(), EventMeta::default())
}

/// The callback's answer to `refused`, its command and refusal read as
/// the generated choices the policy declares, as the outputs it sends.
fn answer(refused: &Refused) -> Result<Vec<Output>, Bug> {
    let (command, refusal) = BuyInWalletPolicyRefusal::read(refused)?;
    let outputs = DefaultBuyInWalletPolicy.refused(command, refusal, refused)?;
    Ok(outputs.into_outputs().expect("every root derived"))
}

/// The buy-in's `HoldLost` of `short`, sent back to the trigger's buy-in.
fn lost(short: i64) -> Vec<Output> {
    let buy_in = Uuid::from_bytes([0x0c; 16]);
    let mut lost = fact(Some(buy_in), any(HoldLost { short }));
    // Its generated type names the aggregate that takes it.
    lost.cover.as_mut().unwrap().aggregate = "buyin".to_string();
    vec![lost]
}

/// The refusal callback is handed the refused command and its typed
/// refusal, each as the generated choice the policy declares, read from
/// the answer, and answers outputs (decision 14.140): here the source's
/// own fact, the buy-in's `HoldLost`, sent to the trigger's buy-in, which
/// its sends lists; run by the generated registration, a hold the wallet
/// refuses comes back to the buy-in as that fact, which it records.
#[test]
fn the_refused_callback_answers_the_sources_own_fact() {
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
    crate::register(&mut registry).unwrap();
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
    let log = Arc::new(MemoryDeadLetters::new());
    let started = handle::<adapters::BuyIn>(&store, &registry, &log, 2, book);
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

/// The callback answers outputs over what its sends lists: a refusal it
/// has an answer for is answered; one it has none for is its error, a
/// `Bug`, as there is no declining.
#[test]
fn a_callback_answers_or_fails() {
    let funds = hold_refused(30, any(InsufficientFunds { short: 20 }));
    assert_eq!(answer(&funds), Ok(lost(20)));
    let closed = hold_refused(30, any(WalletClosed {}));
    let error = answer(&closed).expect_err("a refusal it has no fact for");
    assert_eq!(error.code(), "surface-untranslated");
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
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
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
    crate::register_wallet(&mut registry, crate::default_wallet::DefaultWallet::default).unwrap();
    crate::register_buy_in(&mut registry, crate::default_buy_in::DefaultBuyIn::default).unwrap();
    crate::register_buy_in_wallet_policy(&mut registry, HalfHold).unwrap();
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

/// A policy that answers a refused hold with nothing: its refusal callback
/// may answer no output (decision 14.140), and nothing is sent to the
/// source unless it answers it.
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
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        Ok(Outputs::new())
    }
}

/// A refusal answered with no output is answered: the buy-in records only
/// its start, nothing is dead-lettered, and the call is accepted.
#[test]
fn a_refusal_answered_with_nothing_sends_nothing() {
    let mut registry = Registry::new();
    crate::register_wallet(&mut registry, crate::default_wallet::DefaultWallet::default).unwrap();
    crate::register_buy_in(&mut registry, crate::default_buy_in::DefaultBuyIn::default).unwrap();
    crate::register_buy_in_wallet_policy(&mut registry, Shrugs).unwrap();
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
    let log = Arc::new(MemoryDeadLetters::new());
    let started = handle::<adapters::BuyIn>(&store, &registry, &log, 2, book);
    assert!(matches!(started, Ok(Answer::Accepted(_))), "{started:?}");
    assert!(log.letters().is_empty(), "{:?}", log.letters());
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
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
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
    crate::register_wallet(&mut registry, crate::default_wallet::DefaultWallet::default).unwrap();
    crate::register_buy_in(&mut registry, crate::default_buy_in::DefaultBuyIn::default).unwrap();
    if let Some(policy) = policy {
        crate::register_buy_in_wallet_policy(&mut registry, policy).unwrap();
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
    letters: Vec<AngzarrDeadLetter>,
    waited: Vec<Duration>,
    store: Mem,
}

/// A wallet opened with 10, then a buy-in of 8 started on it through a
/// kernel retrying as [`two_retries`], `policy` registered, its bus driven
/// with a served bus's semantics.
fn started_retrying(policy: &Flaky) -> Started {
    let registry = Arc::new(wallet_and_buy_in(Some(policy.clone())));
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 10 }), root()).unwrap();
    let (log, waits, reports) = (
        Arc::new(MemoryDeadLetters::new()),
        Arc::new(Waits::default()),
        Reports::new(),
    );
    let kernel = Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(two_retries())
            // SKIP, so a dead-lettered trigger is passed, never held for
            // its letter's operator (PARK, the default).
            .on_handler_failure(angzarr_embedded::OnHandlerFailure::Skip)
            .time_with(waits.clone()),
    ))
    .told(reports.told());
    let answered = block_on(kernel.handle::<adapters::BuyIn, _>(&store, start(), &sampled(2)));
    Started {
        answered,
        failed: reports.failed(),
        letters: log.letters(),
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
/// step fails, reported by the bus (never the caller's, decision 14.171),
/// and nothing is sent.
#[test]
fn a_retryable_bug_fails_the_step_at_the_cap() {
    let policy = Flaky::down_for(u32::MAX);
    let Started {
        answered,
        failed,
        waited,
        store,
        ..
    } = started_retrying(&policy);
    assert!(matches!(answered, Ok(Answer::Accepted(_))), "{answered:?}");
    assert_eq!(failed.len(), 1, "given up once: {failed:?}");
    assert_eq!(failed[0].outcome, angzarr_bus::Outcome::Passed, "passed");
    assert_eq!(policy.tries(), 3, "a reaction and two retries");
    assert_eq!(waited.len(), 2, "{waited:?}");
    assert!(!held(&store), "nothing sent");
}

/// Why: a plain `Bug` keeps its meaning, a defect, under `OnHandlerFailure`:
/// with retrying on it is still reacted once, never waited on, and its
/// trigger dead-lettered.
#[test]
fn a_plain_bug_is_dead_lettered_at_once_with_retrying_on() {
    let policy = Flaky::broken();
    let Started {
        answered,
        failed,
        letters,
        waited,
        store,
    } = started_retrying(&policy);
    assert!(matches!(answered, Ok(Answer::Accepted(_))), "{answered:?}");
    assert_eq!(failed.len(), 1, "reported once: {failed:?}");
    assert_eq!(policy.tries(), 1, "reacted once");
    assert!(waited.is_empty(), "{waited:?}");
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].retry_count, 0);
    assert!(!held(&store));
}

/// A wallet opened with 10 and a buy-in of 8 started on it with no
/// policy, then `policy` served on a bus over `store`, retrying as
/// [`two_retries`], until it is at the buy-in's head: what the bus reported
/// and its backoffs.
fn served_retrying(
    policy: &Flaky,
    store: &Mem,
) -> (angzarr_embedded::testing::Tally, Vec<Duration>) {
    let registry = Arc::new(wallet_and_buy_in(None));
    accept::<adapters::Wallet>(store, &registry, 1, any(Open { bonus: 10 }), root()).unwrap();
    accept::<adapters::BuyIn>(
        store,
        &registry,
        2,
        start().page.unwrap().payload.unwrap(),
        buy_in(),
    )
    .unwrap();
    let waits = Arc::new(Waits::default());
    // SKIP, so a dead-lettered trigger is passed and the drain reaches the
    // head; under PARK (the default) the parked stream waits for its
    // letter's operator.
    let served = Arc::new(wallet_and_buy_in(Some(policy.clone())));
    let kernel = Kernel::new(
        Settings::new(served.clone())
            .on_retryable(two_retries())
            .on_handler_failure(angzarr_embedded::OnHandlerFailure::Skip)
            .time_with(waits.clone()),
    );
    let every = Duration::from_secs(3600);
    let host = Host::new(
        store,
        &kernel,
        &waits,
        every,
        angzarr_bus::Following::FullScan,
    );
    let mut bus = Bus::new(host);
    bus.registered().unwrap();
    let scope = angzarr_bus::Scope::aggregate("buyin");
    let served = block_on(async {
        let subscriptions = [("policy-buyin-wallet", &scope)];
        let standing = bus.standing();
        let (stop, watching) =
            angzarr_embedded::testing::drain_to_heads(store, &standing, &subscriptions)
                .await
                .unwrap();
        let served = angzarr_embedded::testing::Tally::new();
        bus.serve(stop, served.and(watching)).await.unwrap();
        served
    });
    // The backoffs alone: the transport's polls wait `every`.
    let waited = waits.waited().into_iter().filter(|w| *w < every);
    (served, waited.collect())
}

/// The buy-in's dead letters, as the store keeps them.
fn kept_letters(store: &Mem) -> Vec<AngzarrDeadLetter> {
    let cover = Cover {
        aggregate: "buyin".to_string(),
        root: Some(buy_in()),
        edition: None,
    };
    let stream = StreamRef::try_from(&cover).unwrap();
    block_on_ready(store.dead_letters(stream))
        .unwrap()
        .into_iter()
        .map(|kept| kept.letter)
        .collect()
}

/// Why: a served policy's retryable bug holds its trigger and the bus
/// reacts again on the kernel's backoff; at the cap it is dead-lettered,
/// its letter kept at the trigger, and nothing is sent.
#[test]
fn a_retryable_bug_is_held_on_the_bus_then_dead_lettered_at_the_cap() {
    let policy = Flaky::down_for(u32::MAX);
    let store = Mem::new();
    let (served, waited) = served_retrying(&policy, &store);
    assert_eq!(policy.tries(), 3, "a reaction and two retries");
    assert!(!served.failures().is_empty(), "{:?}", served.failures());
    assert!(!waited.is_empty(), "held on a backoff");
    let letters = kept_letters(&store);
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert!(!held(&store), "nothing sent");
}

/// Why: a served policy that recovers before the cap sends what it
/// answers the held trigger with, nothing dead-lettered.
#[test]
fn a_retryable_bug_is_held_on_the_bus_until_the_policy_recovers() {
    let policy = Flaky::down_for(1);
    let store = Mem::new();
    served_retrying(&policy, &store);
    assert_eq!(policy.tries(), 2, "a reaction and a retry");
    assert!(held(&store), "the hold landed");
    assert!(kept_letters(&store).is_empty());
}

/// Why: on the bus too, a plain `Bug` is dead-lettered at once, reacted
/// once, never held for a retry.
#[test]
fn a_plain_bug_is_dead_lettered_at_once_on_the_bus() {
    let policy = Flaky::broken();
    let store = Mem::new();
    let (_, waited) = served_retrying(&policy, &store);
    assert_eq!(policy.tries(), 1, "reacted once");
    assert!(waited.is_empty(), "{waited:?}");
    assert_eq!(kept_letters(&store).len(), 1);
    assert!(!held(&store));
}
