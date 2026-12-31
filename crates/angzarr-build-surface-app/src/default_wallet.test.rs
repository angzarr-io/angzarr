//! The wallet on the generated surface: the generated payload enums are
//! the aggregate's, read exactly the proto's lists; its emits enums record
//! and apply in order; a `then` step decides on the state after the events
//! before it and refuses the whole decision; replay and resume build from
//! the registry's factory; its events carry the app's version; it
//! declares its anchor its state and snapshots as its wire type; and a COMMUTATIVE command is
//! accepted stale.

use angzarr_embedded::WireError;
use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::markup::DomainMessage;
use angzarr_embedded::testing::Ready as _;
use angzarr_embedded::{
    Aggregate, Answer, CommandBookExt as _, Envelope, Payload, State, Stream, type_name,
};
use angzarr_proto::time::{SignedDuration, Timestamp, WireTime};

use super::*;
use crate::adapters;
use crate::fixtures::*;
use crate::wire::surface::v1 as wire;

/// The wallet as its fields would be: open, not closed, not rewarded,
/// holding `cents`, last moved at `moved` seconds, configured by default.
fn holding(cents: i64, moved: i64) -> DefaultWallet {
    DefaultWallet {
        open: true,
        ledger: Ledger {
            cents,
            last_moved_at: Some(at(moved)),
        },
        ..DefaultWallet::default()
    }
}

/// `type_urls`, sorted.
fn sorted(mut type_urls: Vec<String>) -> Vec<String> {
    type_urls.sort();
    type_urls
}

mod payloads {
    use super::*;

    /// The aggregate's command, fact and event sets read exactly the type
    /// URLs the proto declares for the wallet: what routing and an upcast
    /// chain end at. A type the proto does not list is no input of it.
    #[test]
    fn the_payload_sets_are_the_protos_lists() {
        let commands = <<adapters::Wallet as Aggregate>::Command as Payload>::type_urls();
        let facts = <<adapters::Wallet as Aggregate>::Fact as Payload>::type_urls();
        let events = <<adapters::Wallet as Aggregate>::Event as Payload>::type_urls();

        assert_eq!(
            sorted(commands),
            [
                "/surface.v1.Close",
                "/surface.v1.Deposit",
                "/surface.v1.Hold",
                "/surface.v1.Note",
                "/surface.v1.Open",
                "/surface.v1.Sweep",
                "/surface.v1.Withdraw",
            ]
        );
        assert_eq!(sorted(facts), ["/surface.v1.Gift", "/surface.v1.Payout"]);
        assert_eq!(
            sorted(events),
            [
                "/surface.v1.Closed",
                "/surface.v1.Deposited",
                "/surface.v1.Held",
                "/surface.v1.Noted",
                "/surface.v1.Opened",
                "/surface.v1.PaidOut",
                "/surface.v1.PayoutRefused",
                "/surface.v1.Rewarded",
                "/surface.v1.Withdrew",
            ]
        );
    }

    /// The adapter's `Aggregate::Command` and `Aggregate::Event` are the
    /// generated enums the domain layer names (`WalletCommand`,
    /// `WalletEvent`), not types of their own: what a test or a
    /// caller builds from the domain layer is what the kernel runs.
    #[test]
    fn the_adapters_payloads_are_the_generated_enums() {
        let command: <adapters::Wallet as Aggregate>::Command =
            WalletCommand::Open(Open { bonus: 1 });
        let event: <adapters::Wallet as Aggregate>::Event = WalletEvent::Closed(Closed {});
        assert_eq!(
            <adapters::Wallet as Aggregate>::Command::type_urls(),
            WalletCommand::type_urls()
        );
        assert_eq!(command.into_any().type_url, "/surface.v1.Open");
        assert_eq!(event.into_any().type_url, "/surface.v1.Closed");
    }
}

mod emits {
    use super::*;
    use std::sync::Arc;

    /// Two events joined by `and` are recorded and applied in their
    /// order.
    #[test]
    fn events_joined_by_and_are_recorded_and_applied_in_order() {
        let registry = Arc::new(registry());
        let mut wallet = stream::<adapters::Wallet>();

        let events = run(&mut wallet, &registry, 1, any(Open { bonus: 5 }));

        assert_eq!(
            events,
            Ok(vec![
                any(Opened {}),
                any(Deposited {
                    cents: 5,
                    at: at(1)
                })
            ])
        );
        assert_eq!(wallet.state().0, holding(5, 1));
    }

    /// Any number of one event, folded with `and` from `none()`, are
    /// recorded and applied in order, each decided from the state before
    /// the command.
    #[test]
    fn any_number_of_events_are_recorded_and_applied_in_order() {
        let registry = Arc::new(registry());
        let mut wallet = opened(&registry, 25);

        let events = run(&mut wallet, &registry, 2, any(Sweep { chunk: 10 }));

        assert_eq!(
            events,
            Ok(vec![
                any(Withdrew { cents: 10 }),
                any(Withdrew { cents: 10 }),
                any(Withdrew { cents: 5 }),
            ])
        );
        assert_eq!(wallet.state().0, holding(0, 1));
    }

    /// One event, or `none()`: no event, and nothing committed.
    #[test]
    fn none_records_and_commits_nothing() {
        let registry = Arc::new(registry());
        let mut wallet = opened(&registry, 0);

        let first = run(&mut wallet, &registry, 2, any(Close {}));
        let again = run(&mut wallet, &registry, 3, any(Close {}));

        assert_eq!(first, Ok(vec![any(Closed {})]));
        assert_eq!(again, Ok(vec![]));
        assert_eq!(wallet.len(), 3, "the second close committed nothing");
        assert!(wallet.state().closed);
    }
}

mod continuation {
    use super::*;
    use std::sync::Arc;

    /// The `then` step runs on the wallet with the deposit applied: 120
    /// deposited is at the reward's threshold only once it is in the
    /// balance, and both events are one command's.
    #[test]
    fn a_step_sees_the_state_after_the_events_before_it() {
        let registry = Arc::new(registry());
        let mut wallet = opened(&registry, 0);

        let events = run(&mut wallet, &registry, 2, any(Deposit { cents: 120 }));
        let again = run(&mut wallet, &registry, 3, any(Deposit { cents: 10 }));

        assert_eq!(
            events,
            Ok(vec![
                any(Deposited {
                    cents: 120,
                    at: at(2)
                }),
                any(Rewarded { cents: 12 }),
            ])
        );
        assert_eq!(
            again,
            Ok(vec![any(Deposited {
                cents: 10,
                at: at(3)
            })]),
            "rewarded once"
        );
        assert_eq!(wallet.len(), 5);
        assert_eq!(wallet.state().ledger.balance(), 142);
        assert!(wallet.state().rewarded);
    }

    /// A step's refusal refuses the whole decision: the deposit the
    /// handler returned is not committed either.
    #[test]
    fn a_refusal_in_a_step_refuses_the_whole_decision() {
        let registry = Arc::new(registry());
        let mut wallet = opened(&registry, 5);
        let before = wallet.state().0.clone();

        let refused = run(&mut wallet, &registry, 2, any(Deposit { cents: 1500 }));

        let over = super::refused(WalletRefusedReason::OverLimit).cents(1505);
        assert_eq!(refused.map_err(refusal), Err(over.limit(1000)));
        assert_eq!(wallet.len(), 2, "nothing was committed");
        assert_eq!(wallet.state().0, before, "nothing was applied");
    }
}

mod construction {
    use super::*;
    use std::sync::Arc;

    /// Replay starts from the registered factory, not `Default`: the
    /// rebuilt wallet's implementation carries the factory's
    /// configuration, and its handlers and steps decide under it.
    #[test]
    fn replay_starts_from_the_registered_factory() {
        let mut original = opened(&Arc::new(registry()), 0);
        run(
            &mut original,
            &Arc::new(registry()),
            2,
            any(Deposit { cents: 50 }),
        )
        .unwrap();
        let pages: Vec<_> = original.events().iter().map(Envelope::page).collect();
        let registry = Arc::new(configured(WalletConfig { limit: 60 }));

        let mut rebuilt =
            Stream::<adapters::Wallet>::replay(original.cover().clone(), &pages, &registry)
                .ready()
                .unwrap();
        let refused = run(&mut rebuilt, &registry, 3, any(Deposit { cents: 20 }));

        assert_eq!(rebuilt.state().config, WalletConfig { limit: 60 });
        let over = super::refused(WalletRefusedReason::OverLimit).cents(70);
        assert_eq!(refused.map_err(refusal), Err(over.limit(60)));
    }

    /// Resuming from a snapshot builds from the factory, then restores
    /// through the interface's `restore`: the configuration, which no
    /// snapshot holds, survives.
    #[test]
    fn a_resumed_aggregate_keeps_its_factorys_configuration() {
        let registry = Arc::new(configured(WalletConfig { limit: 60 }));
        let mut wallet = Stream::<adapters::Wallet>::replay(
            stream::<adapters::Wallet>().cover().clone(),
            &[],
            &registry,
        )
        .ready()
        .unwrap();
        run(&mut wallet, &registry, 1, any(Open { bonus: 0 })).unwrap();
        run(&mut wallet, &registry, 2, any(Deposit { cents: 50 })).unwrap();
        let snapshot = wallet.snapshot(&registry).expect("the wallet snapshots");

        let mut resumed = Stream::<adapters::Wallet>::resume(
            wallet.cover().clone(),
            &snapshot,
            wallet.last_recorded_at(),
            &[],
            &registry,
        )
        .ready()
        .unwrap();
        let refused = run(&mut resumed, &registry, 3, any(Deposit { cents: 20 }));

        assert_eq!(resumed.state().0, wallet.state().0);
        assert_eq!(resumed.state().config, WalletConfig { limit: 60 });
        let over = super::refused(WalletRefusedReason::OverLimit).cents(70);
        assert_eq!(refused.map_err(refusal), Err(over.limit(60)));
    }
}

mod registration {
    use super::*;
    use std::sync::Arc;

    /// A generated aggregate's program version is its crate's build version
    /// (`CARGO_PKG_VERSION`, the version angzarr-build writes into its
    /// descriptor), and its events are recorded under it.
    #[test]
    fn its_events_carry_its_crates_build_version() {
        let registry = Arc::new(registry());
        assert_eq!(
            registry.catalog().program_version("wallet").as_deref(),
            Some(env!("CARGO_PKG_VERSION"))
        );
        let wallet = opened(&registry, 5);
        assert_eq!(wallet.events().len(), 2);
        for envelope in wallet.events() {
            assert_eq!(envelope.program_version(), env!("CARGO_PKG_VERSION"));
        }
    }
}

mod snapshot {
    use super::*;
    use std::sync::Arc;

    /// An implementation of its interface's `snapshot` and `restore`
    /// offers its state as its declared state's wire type, the state
    /// type it registers, and a stream resumed from it holds the same
    /// state.
    #[test]
    fn an_overriding_implementation_offers_its_anchor_and_resumes_from_it() {
        let registry = Arc::new(registry());
        let mut wallet = opened(&registry, 0);
        run(&mut wallet, &registry, 2, any(Deposit { cents: 120 })).unwrap();

        let snapshot = wallet.snapshot(&registry).expect("the wallet snapshots");
        let resumed = Stream::<adapters::Wallet>::resume(
            wallet.cover().clone(),
            &snapshot,
            wallet.last_recorded_at(),
            &[],
            &registry,
        )
        .ready()
        .unwrap();

        let state = snapshot.state.clone().unwrap_or_default();
        assert_eq!(type_name(&state.type_url), "surface.v1.WalletState");
        assert_eq!(
            registry.catalog().state("wallet").map(|s| s.type_name),
            Some("surface.v1.WalletState".to_string())
        );
        let offered = Wallet::snapshot(&wallet.state().0).expect("it offers one");
        assert_eq!(State::snapshot(wallet.state()), Some(offered.to_wire()));
        assert_eq!(
            offered.balance.cents, 132,
            "the deposit, and its reward of a tenth"
        );
        assert_eq!(resumed.state().0, wallet.state().0);
    }

    /// The snapshot is the anchor's wire type, and its restore goes
    /// through the anchor's domain type: a wire value that type cannot
    /// hold (a wallet without its required balance) is refused, naming the
    /// field, before the implementation's `restore` sees it, the state
    /// left as it was; one it can hold is restored.
    #[test]
    fn a_snapshot_travels_as_its_anchors_wire_type() {
        let mut wallet = adapters::Wallet(holding(4, 1));
        let wire = State::snapshot(&wallet).expect("it offers one");
        assert_eq!(
            wire,
            wire::WalletState {
                open: true,
                closed: false,
                rewarded: false,
                balance: Some(wire::Balance {
                    cents: 4,
                    last_moved_at: Some(WireTime::of(at(1))),
                    ..wire::Balance::default()
                }),
            }
        );

        let balanceless = wire::WalletState {
            balance: None,
            ..wire
        };
        let refusal = State::restore(&mut wallet, balanceless).expect_err("no balance");
        assert_eq!(refusal.code(), "angzarr-embedded-wire-missing");
        assert!(format!("{refusal:?}").contains("balance"), "{refusal:?}");
        assert_eq!(wallet.0, holding(4, 1), "left as it was");

        let mut seven = wire;
        seven.balance.as_mut().unwrap().cents = 7;
        State::restore(&mut wallet, seven).unwrap();
        assert_eq!(wallet.0, holding(7, 1));
    }

    /// Why (ruling 543): a field that holds an instant or a duration is jiff's,
    /// however it holds it: `optional`, a list or a map. One that does not exist is
    /// refused naming its field in each, never skipped or moved to another; one
    /// before 1970 is the same instant on the way back, though the two types write
    /// its fraction differently.
    #[test]
    fn a_time_is_jiffs_in_every_shape_of_a_field() {
        let before = Timestamp::new(-1, -500_000_000).expect("an instant");
        let half = SignedDuration::from_millis(-500);
        let balance = Balance {
            cents: 4,
            last_moved_at: Some(before),
            statements: vec![at(1), before],
            cooling_off: [("card".to_string(), half)].into(),
        };
        let sent = wire::Balance::from(balance.clone());
        let written = prost_types::Timestamp {
            seconds: -2,
            nanos: 500_000_000,
        };
        assert_eq!(sent.last_moved_at, Some(written));
        assert_eq!(Balance::try_from(sent.clone()), Ok(balance));

        let none = prost_types::Timestamp {
            seconds: 1,
            nanos: 2_000_000_000,
        };
        let mixed = prost_types::Duration {
            seconds: 1,
            nanos: -1,
        };
        let faults = [
            wire::Balance {
                last_moved_at: Some(none),
                ..sent.clone()
            },
            wire::Balance {
                statements: vec![written, none],
                ..sent.clone()
            },
            wire::Balance {
                cooling_off: [("card".to_string(), mixed)].into(),
                ..sent
            },
        ];
        let fields = ["last_moved_at", "statements", "cooling_off"];
        for (fault, field) in faults.into_iter().zip(fields) {
            let refused = WireError::NotATime {
                message: "surface.v1.Balance",
                field,
            };
            assert_eq!(Balance::try_from(fault), Err(refused));
        }
    }
}

mod refusals {
    use super::*;
    use std::sync::Arc;

    /// `?` on the wallet's own refusal inside an interface method refuses
    /// the command with it (the generated `Failed` takes it by `From`),
    /// as returning it does; nothing is committed or applied.
    #[test]
    fn the_aggregates_own_refusal_refuses_by_question_mark() {
        let registry = Arc::new(registry());
        let mut wallet = opened(&registry, 5);
        let before = wallet.state().0.clone();

        let overdrawn = run(&mut wallet, &registry, 2, any(Withdraw { cents: 8 }));
        let nothing = run(&mut wallet, &registry, 3, any(Withdraw { cents: -1 }));
        let again = run(&mut wallet, &registry, 4, any(Open { bonus: 5 }));

        assert_eq!(
            overdrawn.map_err(refusal),
            Err(super::refused(WalletRefusedReason::Overdrawn).short(3))
        );
        assert_eq!(
            nothing.map_err(refusal),
            Err(super::refused(WalletRefusedReason::NotPositive).cents(-1))
        );
        assert_eq!(
            again.map_err(refusal),
            Err(super::refused(WalletRefusedReason::AlreadyOpen))
        );
        assert_eq!(wallet.len(), 2, "nothing was committed");
        assert_eq!(wallet.state().0, before, "nothing was applied");
    }
}

mod conflict {
    use super::*;
    use std::sync::Arc;

    /// The proto's conflict declarations reach the kernel (decision
    /// 14.122): Note is COMMUTATIVE and Noted commutes with Noted, so a
    /// stale Note is accepted at the head, where a STRICT command would be
    /// ABORTED.
    #[test]
    fn a_commutative_command_is_accepted_at_the_head_when_stale() {
        let registry = Arc::new(registry());
        let store = Mem::new();
        let open = send("wallet", 1, any(Open { bonus: 0 }), None);
        handle::<adapters::Wallet>(&store, &registry, 1, open).unwrap();
        let cover = send("wallet", 1, any(Note {}), None).cover.unwrap();
        let opened = pages(&store, &cover).unwrap_or_default().len() as u64;
        let note = send("wallet", 2, any(Note {}), None);
        handle::<adapters::Wallet>(&store, &registry, 2, note).unwrap();
        // Read before the second note: its window holds that note alone.
        let stale = send("wallet", 3, any(Note {}), None).at(opened);
        let answer = handle::<adapters::Wallet>(&store, &registry, 3, stale);
        assert!(matches!(answer, Ok(Answer::Accepted(_))), "{answer:?}");
        use angzarr_embedded::GeneratedDescriptors as _;
        let descriptor = crate::descriptors::DESCRIPTORS
            .descriptor("wallet")
            .unwrap();
        let Some(angzarr_embedded::v1::component_descriptor::Kind::Aggregate(wallet)) =
            descriptor.kind
        else {
            panic!("the wallet is an aggregate");
        };
        let noted = wallet
            .events
            .iter()
            .find(|event| event.type_name == "surface.v1.Noted")
            .expect("Noted is described");
        assert_eq!(noted.commutes_with, std::slice::from_ref(&noted.type_name));
    }
}
