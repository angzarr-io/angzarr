//! Upcasting by type URL, for events and (discouraged) commands, along
//! each type's chain, routed by the upcaster's description, with strict
//! decoding.
use crate::angzarr_router::cpb::{
    self, upcast_request, upcast_response, UpcastCall, UpcastRequest, UpcastResponse,
};
use crate::angzarr_router::error::CodedError;
use crate::toys::prelude::*;
use crate::v1::{event_page, EventMeta, EventPage};
use crate::Settings;
use crate::{
    pack, EventStore, Failure, KernelError, Misconfigured, Registry, Stream, Upcaster, WireTime,
};
use std::sync::Arc;

use angzarr_ports::Write;

use crate::toys::{
    accepted, account, account_upcaster, at, command, command_id, cover, handle, instant, opened,
    payloads, ready, registry, registry_with_upcasters, sref, Account, AccountEvent, Edit,
};

fn page(sequence: u64, payload: crate::Any) -> EventPage {
    EventPage {
        body: Some(event_page::Body::Event(payload)),
        meta: Some(EventMeta {
            causation: Some(crate::v1::event_meta::Causation::Command(
                crate::v1::CommandCause {
                    command_id: Some(command_id(sequence as u128)),
                    provenance: Some(crate::v1::command_cause::Provenance::Client(
                        crate::v1::ClientCause {},
                    )),
                },
            )),
            correlation_id: Some(command_id(sequence as u128)),
            recorded_at: Some(WireTime::of(instant(sequence as i64))),
            program_version: "v2".to_string(),
        }),
        sequence: Some(crate::v1::Sequence::at(sequence)),
        serialization: None,
    }
}

/// Why (docs/design/upcasting.md §5, C-1003): an upcaster's rule that fails is
/// a bug that nobody but a person mends, and every message for its aggregate
/// fails until then, as it does while a stored old event does not decode. An old
/// message that does not decode is its sender's mistake, and the sender is told.
#[test]
fn a_rule_that_fails_raises_an_alert_and_a_message_it_cannot_read_does_not() {
    let old = pack(&account::cmd::v0::Credit { euros: 2 });
    let current = pack(&account::cmd::Deposit { cents: 1 });
    let garbled = |any: &crate::Any| crate::Any {
        type_url: any.type_url.clone(),
        value: vec![0x08].into(),
    };
    let damaged = page(0, garbled(&pack(&account::v0::Credited { euros: 1 })));
    assert_eq!(alerts_of(&[], old.clone()), 1, "the rule fails");
    assert_eq!(alerts_of(&[], garbled(&old)), 0, "the sender's mistake");
    assert_eq!(alerts_of(&[damaged], current), 1, "damage");
}

/// How many alerts the account, holding `stored`, raises at `sent`, which fails
/// in its upcaster: one whose rule for a command always fails.
fn alerts_of(stored: &[EventPage], sent: crate::Any) -> usize {
    let upcaster = Upcaster::new("u", "account")
        .rule::<account::cmd::v0::Credit, account::cmd::Deposit>(|_| {
            Err(coded_diagnostic::Report::new("x-no-rate"))
        })
        .rule::<account::v0::Credited, account::Deposited>(|credited| {
            let cents = credited.euros * 100;
            Ok(account::Deposited { cents })
        });
    let mut registry = Registry::new();
    crate::toys::register::<Account>(&mut registry, upcaster).unwrap();
    let kernel = crate::Kernel::new(Settings::new(Arc::new(registry)));
    let account = cover("account", 1);
    let store = MemoryStore::new();
    if !stored.is_empty() {
        let write = Write::append("account", sref(&account), 0, stored);
        ready(store.write(write)).unwrap();
    }
    let logged = crate::testing::Logged::new();
    let failed = ready(logged.during(kernel.handle_any(&store, command(account, sent), at(1))));
    let failed = failed.expect_err("it fails");
    let upcast = matches!(failed, Failure::Kernel(KernelError::Upcast { .. }));
    assert!(upcast, "{failed}");
    logged.of(crate::log::HANDLER).len()
}

/// The account's rules, as the kernel routes by them.
fn routes() -> angzarr_coordinator_base::Routes {
    angzarr_coordinator_base::Routes::of(account_upcaster().rules())
}

/// `pages`, lent to [`angzarr_coordinator_base::upcast_pages`] through `port`, routed
/// by the account's rules, answered owned.
fn upcast_through(
    port: &dyn cpb::UpcasterService,
    pages: &[EventPage],
) -> Result<Vec<EventPage>, crate::UpcastError> {
    ready(angzarr_coordinator_base::upcast_pages(
        port,
        &routes(),
        std::borrow::Cow::Borrowed(pages),
    ))
    .map(std::borrow::Cow::into_owned)
    .map_err(crate::UpcastError::from)
}

/// An old payload is brought through the rule its type is taken by;
/// a current or unknown one passes through, and the page keeps its
/// sequence and meta.
#[test]
fn upcasting_by_type_url_runs_each_types_chain() {
    let upcaster = account_upcaster();
    assert_eq!(
        upcaster.source_types(),
        ["toy.account.cmd.v0.Credit", "toy.account.v0.Credited"]
    );
    let current = pack(&account::Deposited { cents: 200 });
    assert_eq!(
        upcaster.upcast_event(&pack(&account::v0::Credited { euros: 2 })),
        Ok(current.clone())
    );
    assert_eq!(upcaster.upcast_event(&current), Ok(current.clone()));
    let unknown = pack(&account::v9::Bonus { cents: 1 });
    assert_eq!(
        upcaster.upcast_event(&unknown),
        Ok(unknown.clone()),
        "other types pass through; strictness is at decode"
    );

    let old = page(
        u64::from(u32::MAX) + 1,
        pack(&account::v0::Credited { euros: 2 }),
    );
    let upcast = upcast_through(&account_upcaster(), std::slice::from_ref(&old))
        .unwrap()
        .remove(0);
    assert_eq!(upcast.sequence, old.sequence, "sequence kept");
    assert_eq!(upcast.meta, old.meta, "meta kept");
    assert_eq!(upcast.body, Some(event_page::Body::Event(current)));
}

/// One call for `inputs`, each a message of its own.
fn call_of(inputs: impl IntoIterator<Item = upcast_request::Input>) -> UpcastCall {
    let sent = inputs.into_iter().map(|input| UpcastRequest {
        input: Some(input),
        serialization: None,
    });
    UpcastCall {
        payloads: sent.collect(),
    }
}

/// One answer keyed by `sequence`.
fn keyed(sequence: u64, payload: crate::Any) -> UpcastResponse {
    UpcastResponse {
        key: Some(upcast_response::Key::Sequence(crate::v1::Sequence::at(
            sequence,
        ))),
        payload: Some(payload),
        serialization: None,
    }
}

/// `payload`, as protobuf writes it.
fn written(payload: &crate::Any) -> angzarr_coordinator_base::Written {
    angzarr_coordinator_base::Written {
        payload: payload.clone(),
        serialization: None,
    }
}

/// A port answering `answer` whatever it is asked.
struct Answering(Vec<UpcastResponse>);

impl crate::angzarr_router::cpb::UpcasterService for Answering {
    fn upcast<'a>(
        &'a self,
        _: &'a UpcastCall,
        _deadline: crate::angzarr_router::Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<
        'a,
        Result<Vec<UpcastResponse>, crate::angzarr_router::error::CodedError>,
    > {
        Box::pin(std::future::ready(Ok(self.0.clone())))
    }
}

#[test]
fn pages_are_upcast_by_their_answers_keys_never_their_position() {
    let pages = [
        page(3, pack(&account::v0::Credited { euros: 1 })),
        page(4, pack(&account::v0::Credited { euros: 2 })),
    ];
    // Answered out of order: each page takes the payload its sequence is
    // answered with.
    let port = Answering(vec![
        keyed(4, pack(&account::Deposited { cents: 200 })),
        keyed(3, pack(&account::Deposited { cents: 100 })),
    ]);
    let upcast = upcast_through(&port, &pages).unwrap();
    assert_eq!(
        upcast,
        [
            page(3, pack(&account::Deposited { cents: 100 })),
            page(4, pack(&account::Deposited { cents: 200 })),
        ]
    );
}

/// Why (C-2254): the event that got no answer, or two, is named, so that a person
/// finds it; of an answer that nobody asked for there is no event to name.
#[test]
fn an_answer_whose_keys_are_not_the_pages_sequences_is_the_rules_bug() {
    let pages = [
        page(3, pack(&account::v0::Credited { euros: 1 })),
        page(4, pack(&account::v0::Credited { euros: 2 })),
    ];
    let deposited = || pack(&account::Deposited { cents: 1 });
    for (answer, named) in [
        (vec![keyed(3, deposited())], Some(4)),
        (vec![keyed(3, deposited()), keyed(3, deposited())], Some(3)),
        (vec![keyed(3, deposited()), keyed(5, deposited())], None),
        (
            vec![
                keyed(3, deposited()),
                UpcastResponse {
                    key: Some(upcast_response::Key::NoSequence(cpb::NoSequence {})),
                    payload: Some(deposited()),
                    serialization: None,
                },
            ],
            None,
        ),
        (
            vec![
                keyed(3, deposited()),
                keyed(4, deposited()),
                keyed(5, deposited()),
            ],
            None,
        ),
    ] {
        let bug = crate::UpcastError::AnswerKeys;
        let bug = match named {
            None => bug,
            Some(sequence) => crate::UpcastError::OfEvent {
                sequence,
                error: Box::new(bug),
            },
        };
        assert_eq!(
            upcast_through(&Answering(answer.clone()), &pages),
            Err(bug),
            "{answer:?}"
        );
    }
}

#[test]
fn a_lone_payload_is_answered_by_one_payload_keyed_no_sequence() {
    let old = pack(&account::cmd::v0::Credit { euros: 2 });
    let lone = UpcastResponse {
        key: Some(upcast_response::Key::NoSequence(cpb::NoSequence {})),
        payload: Some(pack(&account::cmd::Deposit { cents: 200 })),
        serialization: None,
    };
    assert_eq!(
        account_upcaster()
            .dispatch(&call_of([upcast_request::Input::LonePayload(old.clone())]))
            .unwrap(),
        std::slice::from_ref(&lone)
    );
    assert_eq!(
        ready(angzarr_coordinator_base::upcast_input(
            &Answering(vec![lone.clone()]),
            &routes(),
            written(&old)
        )),
        Ok(written(&pack(&account::cmd::Deposit { cents: 200 })))
    );
    for answer in [
        vec![],
        vec![keyed(0, old.clone())],
        vec![lone.clone(), lone],
    ] {
        assert_eq!(
            ready(angzarr_coordinator_base::upcast_input(
                &Answering(answer.clone()),
                &routes(),
                written(&old)
            ))
            .map_err(crate::UpcastError::from),
            Err(crate::UpcastError::AnswerKeys),
            "{answer:?}"
        );
    }
}

#[test]
fn a_meta_event_page_is_not_sent_and_kept() {
    let meta = crate::toys::meta_event_page(0);
    let pages = [
        meta.clone(),
        page(1, pack(&account::v0::Credited { euros: 1 })),
    ];
    let port = Answering(vec![keyed(1, pack(&account::Deposited { cents: 100 }))]);
    assert_eq!(
        upcast_through(&port, &pages).unwrap(),
        [
            meta.clone(),
            page(1, pack(&account::Deposited { cents: 100 }))
        ]
    );
    // Nothing to send: no request, the pages as read.
    assert_eq!(
        upcast_through(&Answering(vec![]), std::slice::from_ref(&meta)).unwrap(),
        [meta]
    );
}

#[test]
fn old_events_replay_through_the_upcaster() {
    let registry = registry_with_upcasters();
    let log = [
        page(0, pack(&account::Opened {})),
        page(1, pack(&account::v0::Credited { euros: 3 })),
    ];
    let stream = Stream::<Account>::replay(cover("account", 1), &log, &registry)
        .ready()
        .unwrap();
    assert_eq!(stream.state().cents, 300);
    assert_eq!(stream.events()[1].event(), &AccountEvent::Deposited(300));

    let store = MemoryStore::new();
    store
        .write(Write::append(
            sref(&cover("account", 1)).aggregate,
            sref(&cover("account", 1)),
            0,
            &log,
        ))
        .ready()
        .unwrap();
    assert_eq!(
        pages(&store, &cover("account", 1)),
        log,
        "the store keeps what was written"
    );
}

#[test]
fn an_unknown_event_type_fails_replay_naming_it() {
    let log = [page(0, pack(&account::v9::Bonus { cents: 1 }))];
    let error = Stream::<Account>::replay(cover("account", 1), &log, &registry())
        .ready()
        .err()
        .unwrap();
    let KernelError::Unreadable {
        stream,
        sequence,
        reason,
    } = error
    else {
        panic!("never skipped: {error:?}");
    };
    assert_eq!((*stream, sequence), (cover("account", 1), 0));
    assert!(format!("{reason:?}").contains("toy.account.v9.Bonus"));
}

#[test]
fn an_old_command_is_upcast_then_decided() {
    let registry = Arc::new(registry_with_upcasters());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 0);

    let old = command(
        cover("account", 1),
        pack(&account::cmd::v0::Credit { euros: 2 }),
    )
    .id(5);
    let handled = accepted(handle::<Account>(&store, &registry, old, at(20)).unwrap());
    assert_eq!(
        payloads::<AccountEvent>(&handled.books()),
        [AccountEvent::Deposited(200)]
    );

    let without = Arc::new(crate::toys::registry());
    let old = command(
        cover("account", 1),
        pack(&account::cmd::v0::Credit { euros: 2 }),
    )
    .id(6);
    let refused = handle::<Account>(&store, &without, old, at(21))
        .err()
        .unwrap();
    assert!(
        matches!(
            &refused,
            Failure::Kernel(KernelError::Router(e))
                if e.key == "ANGZARR_REASON_UNKNOWN_COMMAND_TYPE"
                    && e.args.get("type_url").map(String::as_str)
                        == Some("/toy.account.cmd.v0.Credit")
        ),
        "no upcaster path: ANGZARR_REASON_UNKNOWN_COMMAND_TYPE, naming the type URL: {refused:?}"
    );
}

/// What registering `upcaster` for the account refuses it for (the first
/// problem in its chain); `None`, registered, after which
/// [`Registry::check`] passes too.
fn refused(upcaster: Upcaster) -> Option<Misconfigured> {
    let mut registry = Registry::new();
    let refusal = registry
        .register::<Account>(
            crate::toys::generated::<Account>(),
            upcaster,
            crate::toys::handlers::<crate::toys::Account>(),
        )
        .err();
    assert_eq!(registry.check(), Ok(crate::UpcastersChecked::default()));
    refusal
}

/// Decision 14.155: an in-process upcaster's chain is checked from the
/// rules registered with it, as a sidecar's is from its description, under
/// the same keys: a chain ending in a type the account does not have, and
/// two rules taking one type, are refused when it is registered, before
/// anything is read.
#[test]
fn an_upcaster_is_checked_whole() {
    assert_eq!(refused(account_upcaster()), None);
    let dead_end =
        Upcaster::new("u", "account").rule::<account::v0::Credited, account::v9::Bonus>(|c| {
            Ok(account::v9::Bonus { cents: c.euros })
        });
    assert_eq!(
        refused(dead_end),
        Some(Misconfigured::UpcastChainNotCurrent {
            component: "account".to_string(),
            from_type: "toy.account.v0.Credited".to_string(),
            to_type: "toy.account.v9.Bonus".to_string(),
        }),
        "v9 is not a type the account has"
    );
    let twice = account_upcaster().rule::<account::v0::Credited, account::Deposited>(|c| {
        Ok(account::Deposited {
            cents: c.euros * 100,
        })
    });
    assert_eq!(
        refused(twice),
        Some(Misconfigured::UpcastRuleDuplicate {
            component: "account".to_string(),
            from_type: "toy.account.v0.Credited".to_string(),
        })
    );
}

/// A chain is followed by type, as the router's upcaster and a sidecar's
/// description follow it, never by registration order: v9 to current
/// registered before v0 to v9 still brings a v0 payload to current. A rule
/// given by hand states its targets, so it is followed too.
#[test]
fn a_chain_is_followed_by_type_whatever_the_order_rules_are_registered_in() {
    let later_first = Upcaster::new("u", "account")
        .rule::<account::v9::Bonus, account::Deposited>(|b| {
            Ok(account::Deposited { cents: b.cents })
        })
        .rule::<account::v0::Credited, account::v9::Bonus>(|c| {
            Ok(account::v9::Bonus { cents: c.euros })
        });
    assert_eq!(
        later_first.upcast_event(&pack(&account::v0::Credited { euros: 4 })),
        Ok(pack(&account::Deposited { cents: 4 }))
    );
    assert_eq!(refused(later_first), None, "v0 -> v9 -> current finishes");
    let by_hand = Upcaster::new("u", "account")
        .rule::<account::v0::Credited, account::v9::Bonus>(|c| {
            Ok(account::v9::Bonus { cents: c.euros })
        })
        .on_event("toy.account.v9.Bonus", "toy.account.v9.Bonus", |any| {
            Ok(any.clone())
        });
    assert_eq!(
        refused(by_hand),
        Some(Misconfigured::UpcastChainNotCurrent {
            component: "account".to_string(),
            from_type: "toy.account.v0.Credited".to_string(),
            to_type: "toy.account.v9.Bonus".to_string(),
        }),
        "a rule given by hand is followed: v0 to v9, then v9 onto itself, comes back to v9"
    );
}

#[test]
fn an_upcast_rule_reports_its_own_failure_and_bytes_it_cannot_read() {
    let refusing =
        Upcaster::new("u", "account").rule::<account::v0::Credited, account::Deposited>(|_| {
            Err(coded_diagnostic::Report::new("toy-refused"))
        });
    let old = pack(&account::v0::Credited { euros: 2 });
    assert_eq!(
        refusing.upcast_event(&old),
        Err(crate::UpcastError::Rule {
            source: "toy.account.v0.Credited".to_string(),
            error: coded_diagnostic::Report::new("toy-refused")
        })
    );
    let garbled = crate::Any {
        type_url: old.type_url.clone(),
        value: vec![0x08].into(),
    };
    assert!(matches!(
        account_upcaster().upcast_event(&garbled),
        Err(crate::UpcastError::Payload(
            crate::PayloadError::Decode { .. }
        ))
    ));

    let registry = {
        let mut registry = Registry::new();
        registry
            .register::<Account>(
                crate::toys::generated::<Account>(),
                refusing,
                crate::toys::handlers::<crate::toys::Account>(),
            )
            .unwrap();
        Arc::new(registry)
    };
    let store = MemoryStore::new();
    let failure = handle::<Account>(
        &store,
        &registry,
        command(cover("account", 1), old.clone()),
        at(1),
    )
    .err()
    .unwrap();
    assert!(matches!(
        failure,
        Failure::Kernel(KernelError::Upcast { ref stream, .. }) if **stream == cover("account", 1)
    ));
    assert_eq!(failure.recovery(), crate::Recovery::Bug);

    let sent = [page(0, old.clone()), EventPage::default()].map(upcast_request::Input::Event);
    assert_eq!(
        account_upcaster().dispatch(&call_of(sent)).unwrap(),
        [keyed(0, pack(&account::Deposited { cents: 200 }))],
        "a page with no event not answered"
    );
    let stored = vec![page(0, old.clone()), page(1, old)];
    let refused = ready(registry.catalog().upcast_pages("account", stored));
    assert!(
        refused.is_err(),
        "a stored page's rule failure: {refused:?}"
    );
}

/// A registration is refused for the first problem, in rule order, under
/// its own key: a rule taking one of the account's own types is refused
/// for that, the current type it produces ending its chain; two rules to a
/// dead end are refused for the dead end, the first rule's.
#[test]
fn an_upcaster_names_itself_and_is_refused_for_its_first_problem() {
    assert_eq!(account_upcaster().name(), "account-upcaster");
    let same = Upcaster::new("u", "account").rule::<account::Deposited, account::Deposited>(Ok);
    assert_eq!(
        refused(same),
        Some(Misconfigured::UpcastFromCurrentType {
            component: "account".to_string(),
            from_type: "toy.account.v1.Deposited".to_string(),
        })
    );
    let rule = |c: account::v0::Credited| Ok(account::v9::Bonus { cents: c.euros });
    let twice = Upcaster::new("u", "account")
        .rule::<account::v0::Credited, account::v9::Bonus>(rule)
        .rule::<account::v0::Credited, account::v9::Bonus>(rule);
    assert_eq!(
        refused(twice),
        Some(Misconfigured::UpcastChainNotCurrent {
            component: "account".to_string(),
            from_type: "toy.account.v0.Credited".to_string(),
            to_type: "toy.account.v9.Bonus".to_string(),
        })
    );
}

/// Decision 14.155: an upcaster with a rule taking a current type (the
/// account's `Deposited` onto itself) is refused when it is registered, by
/// [`Registry::upcast_with`] as by [`Registry::register`], and never
/// installed. Installed, the kernel would send every `Deposited` page to it
/// and refuse each answer (`UpcastError::AnswerType`): every read of the
/// account would fail long after start-up, instead of the application
/// failing at it.
#[test]
fn an_upcaster_taking_a_current_type_is_refused_when_registered() {
    let same = || Upcaster::new("u", "account").rule::<account::Deposited, account::Deposited>(Ok);
    let refusal = Misconfigured::UpcastFromCurrentType {
        component: "account".to_string(),
        from_type: "toy.account.v1.Deposited".to_string(),
    };

    let mut registry = registry();
    assert_eq!(
        registry.upcast_with("account", same()).err(),
        Some(refusal.clone())
    );
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 300);
    let deposit = command(
        cover("account", 1),
        pack(&account::cmd::Deposit { cents: 200 }),
    )
    .id(5);
    let handled = accepted(handle::<Account>(&store, &registry, deposit, at(20)).unwrap());
    assert_eq!(
        payloads::<AccountEvent>(&handled.books()),
        [AccountEvent::Deposited(200)],
        "the account's Deposited history is read as stored: the refused upcaster is not installed"
    );

    let mut fresh = Registry::new();
    assert_eq!(
        crate::toys::register::<Account>(&mut fresh, same()).err(),
        Some(refusal)
    );
    assert_eq!(
        fresh.catalog().aggregates().count(),
        0,
        "nothing of the refused registration is kept"
    );
}

/// An upcaster whose every chain ends in the account's current types is
/// registered by [`Registry::upcast_with`] and upcasts: the refusal at
/// registration refuses only what 14.155 refuses.
#[test]
fn an_upcaster_whose_chains_end_in_current_types_is_registered_and_upcasts() {
    let mut registry = registry();
    registry.upcast_with("account", account_upcaster()).unwrap();
    let registry = Arc::new(registry);
    assert_eq!(registry.check(), Ok(crate::UpcastersChecked::default()));
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 0);
    let old = command(
        cover("account", 1),
        pack(&account::cmd::v0::Credit { euros: 2 }),
    )
    .id(5);
    let handled = accepted(handle::<Account>(&store, &registry, old, at(20)).unwrap());
    assert_eq!(
        payloads::<AccountEvent>(&handled.books()),
        [AccountEvent::Deposited(200)]
    );
}

/// A stored event's page at `sequence`, recorded at `seconds`.
fn stored_at(sequence: u64, seconds: i64, payload: crate::Any) -> EventPage {
    let mut page = page(sequence, payload);
    if let Some(meta) = page.meta.as_mut() {
        meta.recorded_at = Some(WireTime::of(instant(seconds)));
    }
    page
}

/// The account's sidecar's answer to `Describe`, with `upcaster`'s rules
/// (decision 14.155).
fn described(upcaster: &Upcaster) -> crate::v1::ComponentDescriptor {
    crate::v1::ComponentDescriptor {
        name: "account".to_string(),
        program_version: "v2".to_string(),
        kind: Some(crate::v1::component_descriptor::Kind::Upcaster(
            crate::v1::UpcasterDescriptor {
                component: "account".to_string(),
                rules: upcaster.rules(),
            },
        )),
    }
}

/// A load reads through the aggregate's sidecar as the command path does:
/// the stream folds each stored event once, in its current shape and at its
/// own sequence, as a replay through the same rules in process does.
#[test]
fn a_load_through_a_sidecar_folds_what_a_replay_in_process_folds() {
    let mut registry = Registry::new();
    crate::toys::register::<Account>(&mut registry, Upcaster::new("u", "account")).unwrap();
    let description =
        (registry.upcast_sidecar("account", "account-sidecar", account_upcaster())).unwrap();
    description.replace(described(&account_upcaster())).unwrap();
    let registry = Arc::new(registry);
    let log = [
        stored_at(0, 1, pack(&account::Opened {})),
        stored_at(1, 2, pack(&account::v0::Credited { euros: 3 })),
        stored_at(2, 3, pack(&account::Deposited { cents: 5 })),
    ];
    let account = cover("account", 1);
    let store = MemoryStore::new();
    (store.write(Write::append("account", sref(&account), 0, &log)))
        .ready()
        .unwrap();
    let (stream, head) = (crate::Kernel::new(Settings::new(registry.clone()))
        .load::<Account, _>(&store, &account))
    .ready()
    .unwrap();
    assert_eq!((stream.state().cents, stream.len(), head), (305, 3, 3));
    let at: Vec<u64> = stream.events().iter().map(|e| e.sequence()).collect();
    assert_eq!(at, [0, 1, 2]);
    let replayed = Stream::<Account>::replay(account, &log, &registry_with_upcasters())
        .ready()
        .unwrap();
    assert_eq!(stream.events(), replayed.events());
}

/// The payload buffer of `page`'s event: the same address after an upcast
/// is the same bytes, never copied.
fn payload_at(page: &EventPage) -> *const u8 {
    crate::angzarr_router::page_event(page)
        .expect("an event page")
        .value
        .as_ptr()
}

/// A replay reads every stored page through the upcaster, and most pages
/// are of a type no rule names: copying each one to hand it back unchanged
/// was most of a read's cost. Pages no rule names are lent back as they
/// are; if this fails, the replay is copying them again.
#[test]
fn a_replay_lends_back_pages_no_rule_names_without_copying_them() {
    let registry = registry_with_upcasters();
    let pages = [
        page(0, pack(&account::Deposited { cents: 100 })),
        page(1, pack(&account::v9::Bonus { cents: 1 })),
    ];
    let upcast =
        ready((registry.catalog()).upcast_lent("account", std::borrow::Cow::Borrowed(&pages[..])))
            .unwrap();
    assert!(
        matches!(upcast, std::borrow::Cow::Borrowed(lent) if std::ptr::eq(lent, &pages[..])),
        "pages no rule names are lent back, not copied"
    );
}

/// The kernel's reads (history, handlers' deliveries, projections) hand
/// the pages they read to the aggregate's in-process upcaster: a page no
/// rule names must come back as it was read, moved, not copied into a
/// request and out again, while a page a rule names is still upcast in its
/// place. If this fails, the pass-through pages are being copied again.
#[test]
fn an_in_process_upcaster_moves_pages_no_rule_names_through_uncopied() {
    let registry = registry_with_upcasters();
    let upcasting = registry.catalog();
    let unnamed = vec![
        page(0, pack(&account::Deposited { cents: 100 })),
        page(1, pack(&account::v9::Bonus { cents: 1 })),
    ];
    let buffer = unnamed.as_ptr();
    let payloads: Vec<_> = unnamed.iter().map(payload_at).collect();
    let back = ready(upcasting.upcast_pages("account", unnamed)).unwrap();
    assert_eq!(
        back.as_ptr(),
        buffer,
        "no page named: the pages handed back whole"
    );
    assert_eq!(back.iter().map(payload_at).collect::<Vec<_>>(), payloads);

    let mixed = vec![
        page(0, pack(&account::Deposited { cents: 100 })),
        page(1, pack(&account::v0::Credited { euros: 2 })),
        page(2, pack(&account::v9::Bonus { cents: 1 })),
    ];
    let kept = [payload_at(&mixed[0]), payload_at(&mixed[2])];
    let back = ready(upcasting.upcast_pages("account", mixed)).unwrap();
    assert_eq!(
        back[1],
        page(1, pack(&account::Deposited { cents: 200 })),
        "the named page is upcast in its place"
    );
    assert_eq!(
        [payload_at(&back[0]), payload_at(&back[2])],
        kept,
        "the pages no rule names are moved through, their payloads uncopied"
    );
}

/// Why (PLATFORM-FAIL-001: the same in this process and another): a rule that
/// panics has crashed, which may pass, as an upcaster's process that ends has.
/// Unwound, it would take the handler's own task with it.
#[test]
fn a_rule_that_panics_is_the_upcasters_crash() {
    let upcaster = Upcaster::new("u", "account").on_event(
        "toy.account.v0.Credited",
        "toy.account.v1.Deposited",
        |_| panic!("the rule panics"),
    );
    let mut registry = Registry::new();
    crate::toys::register::<Account>(&mut registry, upcaster).unwrap();
    let old = page(0, pack(&account::v0::Credited { euros: 1 }));
    let met = ready(registry.catalog().upcast_pages("account", vec![old]));
    let Err(crate::UpcastError::Unavailable { cause, .. }) = met else {
        panic!("{met:?}");
    };
    let panicked = CodedError::panicked();
    let told = coded_diagnostic::Report::new(panicked.key);
    let why = "ANGZARR_REASON_HANDLER_PANICKED";
    assert_eq!(cause, told.arg("cause", why));
}

/// What the registry lists for a typed aggregate is its in-process
/// upcaster with its rules, so every kernel read through the catalog skips
/// copying the pages no rule names. If this fails, registration lost the
/// rules and the catalog sends every page through the port's request.
#[test]
fn the_catalog_hands_back_a_stream_no_rule_names_uncopied() {
    let registry = registry_with_upcasters();
    let pages = vec![page(0, pack(&account::Deposited { cents: 100 }))];
    let buffer = pages.as_ptr();
    let payload = payload_at(&pages[0]);
    let back = ready(registry.catalog().upcast_pages("account", pages)).unwrap();
    assert_eq!(back.as_ptr(), buffer);
    assert_eq!(payload_at(&back[0]), payload);
}

/// Decision 14.39: an aggregate has ONE upcaster, and every reader reads
/// through it. A sidecar (a port the kernel awaits, never an in-process
/// `Upcaster`) once reached the command path but not typed replay, which
/// read a second, in-process-only copy and failed on an old shape
/// (hungry-employee). Replay, resume and the replay fixtures now read
/// through the sidecar. Until it is described (decision 14.155) it counts
/// as unreachable and `Registry::check` names it unchecked rather than
/// pass it; described, its chain is checked from its description.
#[test]
fn replay_resume_and_fixtures_read_through_a_sidecar_upcaster() {
    let mut registry = Registry::new();
    crate::toys::register::<Account>(&mut registry, Upcaster::new("u", "account")).unwrap();
    let description =
        (registry.upcast_sidecar("account", "account-sidecar", account_upcaster())).unwrap();
    let log = vec![
        stored_at(0, 1, pack(&account::Opened {})),
        stored_at(1, 2, pack(&account::v0::Credited { euros: 3 })),
    ];
    let account = cover("account", 1);
    let undescribed = Stream::<Account>::replay(account.clone(), &log, &registry).ready();
    assert!(
        matches!(
            undescribed,
            Err(KernelError::Upcast {
                error: crate::UpcastError::Unavailable { .. },
                ..
            })
        ),
        "not described: unreachable, to retry"
    );
    assert_eq!(
        registry.check(),
        Ok(crate::UpcastersChecked {
            unchecked: vec!["account".to_string()]
        })
    );

    description.replace(described(&account_upcaster())).unwrap();
    let replayed = Stream::<Account>::replay(account.clone(), &log, &registry)
        .ready()
        .unwrap();
    assert_eq!(replayed.state().cents, 300, "the old credit read upcast");

    let snapshot = crate::v1::Snapshot {
        sequence: Some(crate::v1::Sequence::at(0)),
        state: Some(pack(&account::AccountState {
            open: true,
            ..Default::default()
        })),
        program_version: "v2".to_string(),
        serialization: None,
    };
    let resumed = Stream::<Account>::resume(account.clone(), &snapshot, None, &log[1..], &registry)
        .ready()
        .unwrap();
    assert_eq!(resumed.state().cents, 300, "resumed through it too");

    let fixture = crate::ReplayFixture {
        name: "v0 credit through a sidecar",
        stream: account,
        log,
        states: vec![(
            1,
            account::AccountState {
                open: true,
                cents: 300,
                ..Default::default()
            },
        )],
    };
    assert_eq!(
        crate::check_replay_fixtures::<Account>(&registry, &[fixture]).ready(),
        Ok(())
    );
    assert_eq!(registry.check(), Ok(crate::UpcastersChecked::default()));
}
