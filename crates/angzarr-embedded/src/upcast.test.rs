//! Upcasting by type URL, for events and (discouraged) commands, along
//! each type's chain, routed by the upcaster's description, with strict
//! decoding.
use crate::angzarr_router::cpb::{
    self, upcast_request, upcasted, UpcastRequest, UpcastResponse, Upcasted,
};
use crate::toys::prelude::*;
use crate::toys::Declares as _;
use crate::v1::{event_page, EventMeta, EventPage};
use crate::Settings;
use crate::{pack, EventStore, Failure, KernelError, Misconfigured, Registry, Stream, Upcaster};
use std::sync::Arc;

use crate::toys::{
    accepted, account, account_upcaster, at, command, command_id, cover, handle, instant, opened,
    payloads, ready, registry, registry_with_upcasters, Account, AccountEvent, Edit,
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
            recorded_at: Some(instant(sequence as i64)),
            rules_version: "v2".to_string(),
        }),
        sequence: Some(crate::v1::Sequence::at(sequence)),
    }
}

/// The account's rules, as the kernel routes by them.
fn routes() -> angzarr_coordinator_base::Routes {
    angzarr_coordinator_base::Routes::of(account_upcaster().descriptor().rules)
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
        "account",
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

    let elsewhere = UpcastRequest {
        aggregate: "ledger".to_string(),
        input: Some(pages_of(vec![old.clone()])),
    };
    assert_eq!(
        upcaster.dispatch(&elsewhere).unwrap().pages,
        [keyed(
            old.plain_sequence(),
            pack(&account::v0::Credited { euros: 2 })
        )],
        "another aggregate's pages answered unchanged, keyed by sequence"
    );
}

/// A request's pages.
fn pages_of(events: Vec<EventPage>) -> upcast_request::Input {
    upcast_request::Input::Pages(cpb::UpcastPages { events })
}

/// One answer keyed by `sequence`.
fn keyed(sequence: u64, payload: crate::Any) -> Upcasted {
    Upcasted {
        key: Some(upcasted::Key::Sequence(crate::v1::Sequence::at(sequence))),
        payload: Some(payload),
    }
}

/// A port answering `answer` whatever it is asked.
struct Answering(Vec<Upcasted>);

impl crate::angzarr_router::cpb::UpcasterService for Answering {
    fn upcast<'a>(
        &'a self,
        _: &'a UpcastRequest,
        _deadline: crate::angzarr_router::Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<
        'a,
        Result<UpcastResponse, crate::angzarr_router::error::CodedError>,
    > {
        Box::pin(std::future::ready(Ok(UpcastResponse {
            pages: self.0.clone(),
        })))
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

#[test]
fn an_answer_whose_keys_are_not_the_pages_sequences_is_the_rules_bug() {
    let pages = [
        page(3, pack(&account::v0::Credited { euros: 1 })),
        page(4, pack(&account::v0::Credited { euros: 2 })),
    ];
    let deposited = || pack(&account::Deposited { cents: 1 });
    for answer in [
        vec![keyed(3, deposited())],
        vec![keyed(3, deposited()), keyed(3, deposited())],
        vec![keyed(3, deposited()), keyed(5, deposited())],
        vec![
            keyed(3, deposited()),
            Upcasted {
                key: Some(upcasted::Key::NoSequence(cpb::NoSequence {})),
                payload: Some(deposited()),
            },
        ],
        vec![
            keyed(3, deposited()),
            keyed(4, deposited()),
            keyed(5, deposited()),
        ],
    ] {
        assert_eq!(
            upcast_through(&Answering(answer.clone()), &pages),
            Err(crate::UpcastError::AnswerKeys),
            "{answer:?}"
        );
    }
}

#[test]
fn a_lone_payload_is_answered_by_one_payload_keyed_no_sequence() {
    let old = pack(&account::cmd::v0::Credit { euros: 2 });
    let lone = Upcasted {
        key: Some(upcasted::Key::NoSequence(cpb::NoSequence {})),
        payload: Some(pack(&account::cmd::Deposit { cents: 200 })),
    };
    assert_eq!(
        account_upcaster()
            .dispatch(&UpcastRequest {
                aggregate: "account".to_string(),
                input: Some(upcast_request::Input::LonePayload(old.clone())),
            })
            .unwrap()
            .pages,
        std::slice::from_ref(&lone)
    );
    assert_eq!(
        ready(angzarr_coordinator_base::upcast_input(
            &Answering(vec![lone.clone()]),
            &routes(),
            "account",
            &old
        )),
        Ok(pack(&account::cmd::Deposit { cents: 200 }))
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
                "account",
                &old
            ))
            .map_err(crate::UpcastError::from),
            Err(crate::UpcastError::AnswerKeys),
            "{answer:?}"
        );
    }
}

#[test]
fn a_meta_event_page_is_not_sent_and_kept() {
    let fork = EventPage {
        sequence: Some(crate::v1::Sequence::at(0)),
        body: Some(event_page::Body::MetaEvent(crate::v1::MetaEvent {
            kind: Some(crate::v1::meta_event::Kind::Created(
                crate::v1::EditionCreated { parent: None },
            )),
        })),
        meta: None,
    };
    let pages = [
        fork.clone(),
        page(1, pack(&account::v0::Credited { euros: 1 })),
    ];
    let port = Answering(vec![keyed(1, pack(&account::Deposited { cents: 100 }))]);
    assert_eq!(
        upcast_through(&port, &pages).unwrap(),
        [
            fork.clone(),
            page(1, pack(&account::Deposited { cents: 100 }))
        ]
    );
    // Nothing to send: no request, the pages as read.
    assert_eq!(
        upcast_through(&Answering(vec![]), std::slice::from_ref(&fork)).unwrap(),
        [fork]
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
    let handled = accepted(handle::<Account>(&store, &registry, old, &at(20)).unwrap());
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
    let refused = handle::<Account>(&store, &without, old, &at(21))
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
        .on_event("toy.account.v9.Bonus", &["toy.account.v9.Bonus"], |any| {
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
        &at(1),
    )
    .err()
    .unwrap();
    assert!(matches!(
        failure,
        Failure::Kernel(KernelError::Upcast { ref stream, .. }) if **stream == cover("account", 1)
    ));
    assert_eq!(failure.recovery(), crate::Recovery::Bug);

    let mut request = UpcastRequest {
        aggregate: "account".to_string(),
        input: Some(pages_of(vec![page(0, old.clone()), EventPage::default()])),
    };
    assert_eq!(
        account_upcaster().dispatch(&request).unwrap().pages,
        [keyed(0, pack(&account::Deposited { cents: 200 }))],
        "its own aggregate's pages upcast; a page with no event not answered"
    );
    request.input = Some(pages_of(vec![page(0, old.clone()), page(1, old)]));
    let refused = ready(registry.catalog().upcast_pages(
        "account",
        match request.input {
            Some(upcast_request::Input::Pages(pages)) => pages.events,
            _ => Vec::new(),
        },
    ));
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
    let handled = accepted(handle::<Account>(&store, &registry, deposit, &at(20)).unwrap());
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
    let handled = accepted(handle::<Account>(&store, &registry, old, &at(20)).unwrap());
    assert_eq!(
        payloads::<AccountEvent>(&handled.books()),
        [AccountEvent::Deposited(200)]
    );
}

/// Part `sub` of the stored event at `sequence`, `count` on part 0 alone.
fn part(sequence: u64, sub: u32, count: Option<u32>, payload: crate::Any) -> Upcasted {
    Upcasted {
        key: Some(upcasted::Key::Sequence(crate::v1::Sequence {
            sequence,
            sub,
            sub_count: count,
        })),
        payload: Some(payload),
    }
}

/// `page` as part `sub` of its stored event, `count` on part 0 alone,
/// holding `payload`: the stored page's meta kept.
fn part_page(page: &EventPage, sub: u32, count: Option<u32>, payload: crate::Any) -> EventPage {
    EventPage {
        sequence: Some(crate::v1::Sequence {
            sequence: page.plain_sequence(),
            sub,
            sub_count: count,
        }),
        body: Some(event_page::Body::Event(payload)),
        ..page.clone()
    }
}

/// A split (decision 14.123, upcasting.md §7) answers several payloads for
/// one stored event, (n, 0) carrying the part count: each part takes the
/// stored event's place, consecutive and in part order, each keeping its
/// EventMeta (C-1003). The unsplit event beside it keeps its plain key.
#[test]
fn a_split_answer_puts_its_parts_in_the_stored_events_place() {
    let pages = [
        page(3, pack(&account::v0::Credited { euros: 1 })),
        page(4, pack(&account::v0::Credited { euros: 2 })),
    ];
    let deposited = |cents| pack(&account::Deposited { cents });
    let answer = vec![
        keyed(4, deposited(200)),
        part(3, 1, None, deposited(2)),
        part(3, 0, Some(2), deposited(1)),
    ];
    let upcast = upcast_through(&Answering(answer), &pages).unwrap();
    assert_eq!(
        upcast,
        [
            part_page(&pages[0], 0, Some(2), deposited(1)),
            part_page(&pages[0], 1, None, deposited(2)),
            page(4, deposited(200)),
        ]
    );
}

/// A split is answered whole or it is the upcaster's rule bug (upcasting.md
/// §6): a part missing, a count on the wrong part or not the number of
/// parts.
#[test]
fn a_split_not_answered_whole_is_the_rules_bug() {
    let pages = [page(3, pack(&account::v0::Credited { euros: 1 }))];
    let deposited = || pack(&account::Deposited { cents: 1 });
    for answer in [
        vec![part(3, 0, Some(2), deposited())],
        vec![
            part(3, 0, Some(2), deposited()),
            part(3, 2, None, deposited()),
        ],
        vec![part(3, 0, None, deposited()), part(3, 1, None, deposited())],
        vec![
            part(3, 0, Some(3), deposited()),
            part(3, 1, None, deposited()),
        ],
        vec![
            part(3, 0, Some(2), deposited()),
            part(3, 1, Some(2), deposited()),
        ],
    ] {
        assert_eq!(
            upcast_through(&Answering(answer.clone()), &pages),
            Err(crate::UpcastError::AnswerKeys),
            "{answer:?}"
        );
    }
}

/// An in-process upcaster splits too: a split rule answers the stored
/// event's parts, and each part goes on through the rules registered after
/// it, so a part split off may be split again (decision 14.123). A lone
/// command or fact payload has no sequence to split under: its split is
/// the rule's bug.
#[test]
fn an_upcasters_split_rule_answers_parts_a_later_rule_may_split_again() {
    let upcaster = Upcaster::new("u", "account")
        .split::<account::v0::Credited>(
            &["toy.account.v1.Deposited", "toy.account.v9.Bonus"],
            |c| {
                Ok(vec![
                    pack(&account::Deposited {
                        cents: c.euros * 100,
                    }),
                    pack(&account::v9::Bonus { cents: c.euros }),
                ])
            },
        )
        .split::<account::v9::Bonus>(&["toy.account.v1.Deposited"], |b| {
            Ok(vec![
                pack(&account::Deposited { cents: b.cents }),
                pack(&account::Deposited { cents: b.cents }),
            ])
        });
    let pages = vec![
        page(0, pack(&account::v0::Credited { euros: 2 })),
        page(1, pack(&account::Deposited { cents: 7 })),
    ];
    let answer = upcaster
        .dispatch(&UpcastRequest {
            aggregate: "account".to_string(),
            input: Some(pages_of(pages.clone())),
        })
        .unwrap();
    let deposited = |cents| pack(&account::Deposited { cents });
    assert_eq!(
        upcaster.upcast_parts(&pack(&account::v0::Credited { euros: 2 })),
        Ok(vec![deposited(200), deposited(2), deposited(2)]),
        "a stored event's parts, in order"
    );
    assert_eq!(
        answer.pages,
        [
            part(0, 0, Some(3), deposited(200)),
            part(0, 1, None, deposited(2)),
            part(0, 2, None, deposited(2)),
            keyed(1, deposited(7)),
        ]
    );
    let split_routes = angzarr_coordinator_base::Routes::of(upcaster.descriptor().rules);
    let upcast = ready(angzarr_coordinator_base::upcast_pages(
        &upcaster,
        &split_routes,
        "account",
        std::borrow::Cow::Borrowed(&pages[..]),
    ))
    .unwrap();
    assert_eq!(upcast.len(), 4, "three parts, then the unsplit event");
    assert!(upcaster
        .dispatch(&UpcastRequest {
            aggregate: "account".to_string(),
            input: Some(upcast_request::Input::LonePayload(pack(
                &account::v0::Credited { euros: 2 }
            ))),
        })
        .is_err());
}

/// A split into no parts would drop a stored event (a merge, which is
/// deferred: upcasting.md section 7), leaving its page's sequence
/// unanswered, which is a rule bug (section 6): the request is refused at
/// the rule, naming its source type, never answered short.
#[test]
fn a_split_into_no_parts_is_the_rules_bug() {
    let empty = Upcaster::new("u", "account")
        .split::<account::v0::Credited>(&["toy.account.v1.Deposited"], |_| Ok(vec![]));
    let request = UpcastRequest {
        aggregate: "account".to_string(),
        input: Some(pages_of(vec![page(
            0,
            pack(&account::v0::Credited { euros: 1 }),
        )])),
    };
    assert_eq!(
        empty.dispatch(&request),
        Err(crate::UpcastError::LoneSplit {
            source: "toy.account.v0.Credited".to_string(),
            parts: 0,
        })
    );
}

/// The account's upcaster splitting an old Credited into the deposit in
/// cents and a one-cent bonus deposit.
fn splitting_account_upcaster() -> Upcaster {
    Upcaster::new("account-upcaster", "account").split::<account::v0::Credited>(
        &["toy.account.v1.Deposited"],
        |c| {
            Ok(vec![
                pack(&account::Deposited {
                    cents: c.euros * 100,
                }),
                pack(&account::Deposited { cents: 1 }),
            ])
        },
    )
}

/// A stored event's page at `sequence`, recorded at `seconds`.
fn stored_at(sequence: u64, seconds: i64, payload: crate::Any) -> EventPage {
    let mut page = page(sequence, payload);
    if let Some(meta) = page.meta.as_mut() {
        meta.recorded_at = Some(instant(seconds));
    }
    page
}

/// A typed stream folds a split event's parts in part order, each with
/// its part's identity, and counts the stored event once in its length
/// (decision 14.123).
#[test]
fn a_typed_stream_folds_each_part_of_a_split_event() {
    let mut registry = Registry::new();
    crate::toys::register::<Account>(&mut registry, splitting_account_upcaster()).unwrap();
    let log = [
        stored_at(0, 1, pack(&account::Opened {})),
        stored_at(1, 2, pack(&account::v0::Credited { euros: 3 })),
        stored_at(2, 3, pack(&account::Deposited { cents: 5 })),
    ];
    let stream = Stream::<Account>::replay(cover("account", 1), &log, &registry)
        .ready()
        .unwrap();
    assert_eq!(stream.state().cents, 306);
    assert_eq!(stream.len(), 3, "three stored events, one of them split");
    let at: Vec<_> = stream.events().iter().map(|e| e.at()).collect();
    let part = |sub, sub_count| crate::v1::Sequence {
        sequence: 1,
        sub,
        sub_count,
    };
    assert_eq!(
        at,
        [
            crate::v1::Sequence::at(0),
            part(0, Some(2)),
            part(1, None),
            crate::v1::Sequence::at(2)
        ]
    );
}

/// The account's sidecar's answer to `Describe`, with `upcaster`'s rules
/// (decision 14.155).
fn described(upcaster: &Upcaster) -> crate::v1::ComponentDescriptor {
    crate::v1::ComponentDescriptor {
        name: "account".to_string(),
        rules_version: "v2".to_string(),
        kind: Some(crate::v1::component_descriptor::Kind::Upcaster(
            upcaster.descriptor(),
        )),
    }
}

/// `upcaster`, served as the account's sidecar, registered with `registry`
/// and described, as its coordinator describes it at start-up.
fn sidecar(registry: &mut Registry, upcaster: Upcaster) -> crate::UpcasterDescription {
    let descriptor = described(&upcaster);
    let description = (registry.upcast_sidecar("account", "account-sidecar", upcaster)).unwrap();
    description.replace(descriptor).unwrap();
    description
}

/// A load reads through the aggregate's sidecar as the command path
/// does, a split's parts with it: the stream folds each part in part
/// order and counts the stored event once, as a replay through the same
/// rules in process does.
#[test]
fn a_load_through_a_sidecar_folds_each_part_of_a_split_event() {
    let mut registry = Registry::new();
    crate::toys::register::<Account>(&mut registry, Upcaster::new("u", "account")).unwrap();
    sidecar(&mut registry, splitting_account_upcaster());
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
    assert_eq!((stream.state().cents, stream.len(), head), (306, 3, 3));
    let mut in_process = Registry::new();
    crate::toys::register::<Account>(&mut in_process, splitting_account_upcaster()).unwrap();
    let replayed = Stream::<Account>::replay(account, &log, &in_process)
        .ready()
        .unwrap();
    assert_eq!(
        stream.events(),
        replayed.events(),
        "each part, as replay folds it"
    );
}

/// A policy is handed every part of a split event, and each part's output
/// names its own part as its cause, so the two outputs' derived ids differ
/// and neither is deduplicated away as the other's (C-1005); its position
/// passes the stored event once, after every part (C-1006).
#[test]
fn a_policy_reacts_to_each_part_of_a_split_event_and_passes_it_once() {
    use crate::toys::{caught_up, ledger, Bookkeeping, Ledger};
    let plain = Arc::new(registry_with_upcasters());
    let mut registry = Registry::new();
    crate::toys::register::<Account>(&mut registry, splitting_account_upcaster()).unwrap();
    crate::toys::register::<Ledger>(&mut registry, Upcaster::new("l", "ledger")).unwrap();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let account = cover("account", 1);
    opened(&store, &plain, 1, 0);
    caught_up(&store, &registry, &account);
    let credited = [stored_at(2, 20, pack(&account::v0::Credited { euros: 3 }))];
    store
        .write(Write::append("account", sref(&account), 2, &credited))
        .ready()
        .unwrap();

    let log = Arc::new(crate::MemoryDeadLetters::new());
    let kernel = crate::Kernel::new(Settings::new(registry.clone()).log_with(log.clone()));
    crate::toys::triggered(&kernel, &store, "bookkeeping", &at(30));

    let ledger_cover = crate::v1::Cover {
        aggregate: "ledger".to_string(),
        root: Some(crate::toys::ledger_root()),
        edition: None,
    };
    let recorded = pages(&store, &ledger_cover);
    assert_eq!(
        payloads::<ledger::Recorded>(&[crate::v1::EventBook {
            pages: recorded.clone(),
            ..Default::default()
        }]),
        [
            ledger::Recorded {
                source_sequence: 2,
                cents: 300
            },
            ledger::Recorded {
                source_sequence: 2,
                cents: 1
            }
        ],
        "one command per part, in part order"
    );
    let causes: Vec<_> = recorded
        .iter()
        .map(
            |page| match page.meta.as_ref().and_then(|m| m.causation.clone()) {
                Some(crate::v1::event_meta::Causation::Command(cause)) => cause,
                other => panic!("a command's events: {other:?}"),
            },
        )
        .collect();
    assert_ne!(
        causes[0].command_id, causes[1].command_id,
        "never deduplicated"
    );
    let triggers: Vec<_> = causes
        .iter()
        .map(|cause| match &cause.provenance {
            Some(crate::v1::command_cause::Provenance::Produced(produced)) => produced
                .causation
                .as_ref()
                .and_then(|trigger| trigger.sequence)
                .map(|at| (at.sequence, at.sub)),
            other => panic!("produced: {other:?}"),
        })
        .collect();
    assert_eq!(triggers, [Some((2, 0)), Some((2, 1))]);
    assert_eq!(position(&store, "bookkeeping", &account), 3, "past it once");
    assert!(log.lines().is_empty(), "{:?}", log.lines());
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
        rules_version: "v2".to_string(),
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
