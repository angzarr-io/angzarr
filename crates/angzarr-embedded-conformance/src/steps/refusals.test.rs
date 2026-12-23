//! A refused policy command answered by the policy's one HandleRefusal
//! callback (policy_refusal.feature; decisions 46 #5, 14.89, 14.140): the
//! target's typed refusal, and the callback's outputs, to any aggregate the
//! policy's sends lists, which the coordinator checks, addresses and stamps
//! as React's, their ids derived from the refused command's (decision
//! 14.145). A failure of any other class never reaches HandleRefusal.

use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::v1::angzarr_dead_letter::Payload;
use angzarr_embedded::v1::{event_page, AngzarrDeadLetter, ComponentKind, Cover, RefusedCommand};
use angzarr_embedded::{Any, Input};

use crate::tests::answer::{status, Answered};
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{Delivered, Refusal, Rule};
use crate::tests::policies::{reaction, reacts, Header};
use crate::tests::policy::{bare, internal, locked, payload, Root, Translation};
use crate::tests::world::{root, Coordinator};

/// The refusal object a wallet refuses with, as the wire carries it:
/// `available` and `requested`, varint fields 1 and 2.
fn insufficient_funds(available: u64, requested: u64) -> Any {
    fn varint(mut n: u64, out: &mut Vec<u8>) {
        while n >= 0x80 {
            out.push((n as u8) | 0x80);
            n >>= 7;
        }
        out.push(n as u8);
    }
    let mut value = Vec::new();
    for (tag, n) in [(0x08, available), (0x10, requested)] {
        if n > 0 {
            value.push(tag);
            varint(n, &mut value);
        }
    }
    Any {
        type_url: payload("wallet", "InsufficientFunds").type_url,
        value: value.into(),
    }
}

/// The payload of a delivery's fact, if it is one.
fn fact_payload(delivered: &Delivered) -> Option<Any> {
    delivered.is_fact().then(|| delivered.payload()).flatten()
}

/// The facts delivered to `aggregate` (of type `name`, any when empty).
fn facts(w: &mut Coordinator, aggregate: &str, name: &str) -> Vec<Delivered> {
    w.business(aggregate)
        .delivered()
        .into_iter()
        .filter(|d| fact_payload(d).is_some_and(|p| name.is_empty() || bare(&p) == name))
        .collect()
}

/// The policy that builds HoldFunds, and its script.
fn holds_funds(w: &Coordinator) -> &crate::tests::world::PolicyDef {
    w.policies
        .iter()
        .find(|p| p.name == "BuyInToWallet")
        .expect("BuyInToWallet")
}

/// The policy named `name`.
fn named_policy<'w>(w: &'w Coordinator, name: &str) -> &'w crate::tests::world::PolicyDef {
    w.policies
        .iter()
        .find(|p| p.name == name)
        .unwrap_or_else(|| panic!("the policy {name}"))
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a "wallet" aggregate whose HoldFunds lists the refusal InsufficientFunds, and refuses with it when funds are short$"#,
        |w, _| {
            wallet(w);
            done()
        },
    ),
    given(
        r#"^"(\w+)"'s one refusal callback answers an? (\w+) refusal of (\w+) with the (\w+) fact for the trigger's root$"#,
        |w, c| {
            one_callback(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^wallet "([\w-]+)" has too little available to hold (\d+)$"#,
        |w, c| {
            too_little(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^wallet "([\w-]+)" has (\d+) available and is asked to hold (\d+)$"#,
        |w, c| {
            available_and_asked(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(r#"^wallet "([\w-]+)" answers HoldFunds (.+)$"#, |w, c| {
        answers_with_status(w, c.arg(0), c.arg(1));
        done()
    }),
    given(
        r#"^"(\w+)" is written by hand and its router has no refusal callback$"#,
        |w, c| {
            no_callback(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^"(\w+)" answers (\w+) with a fact for wallet "([\w-]+)" that states an expected sequence$"#,
        |w, c| {
            answers_expecting_fact(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r#"^nothing is sent to wallet "([\w-]+)"$"#, |w, c| {
        let wallet = w.cover("wallet", &c.arg::<String>(0));
        assert_eq!(holds(w), 0, "nothing handed to its business code");
        assert_eq!(w.pages(&wallet), [], "nothing recorded");
        done()
    }),
    then(
        r#"^the (\w+) trigger is dead-lettered as rejected_events, an alert is raised, and "(\w+)"'s failure setting applies$"#,
        |w, c| {
            held_by_setting(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^"(\w+)"'s outputs go through a message outbox$"#,
        |w, c| {
            through_an_outbox(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^"(\w+)"'s refusal callback fails with INTERNAL$"#,
        |w, c| {
            callback_fails(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^"(\w+)"'s HandleRefusal answers a fact output with no payload for "([\w-]+)"$"#,
        |w, c| {
            empty_translation(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" that builds (\w+) from (\w+)$"#,
        |w, c| {
            builds_another(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^the "wallet" aggregate's (\w+) lists no refusal$"#,
        |w, c| {
            lists_no_refusal(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^wallet "([\w-]+)"'s (\w+) handler fails with its own key (\w+) and arg wallet "([\w-]+)"$"#,
        |w, c| {
            handler_fails_own_key(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^"buy-in" root "([^"]+)" is forked in edition "([\w-]+)" and wallet "([\w-]+)" is not$"#,
        |w, c| {
            buy_in_forked(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    when(
        r#"^"([\w-]+)" records (BuyInStarted|BuyInCancelled) (?:for \d+ from|for|from) wallet "([\w-]+)"(?: in edition "([\w-]+)")?(?: under correlation "([^"]+)")?$"#,
        |w, c| {
            Box::pin(async move {
                records_buy_in(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4)).await
            })
        },
    ),
    then(
        r#"^wallet "([\w-]+)" answers HoldFunds refused, carrying (\w+), and records nothing$"#,
        |w, c| {
            wallet_refuses(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^"(\w+)"'s HandleRefusal is called once, with a book holding the (\w+) event, the (\w+) CommandBook as it was sent, and that (\w+)$"#,
        |w, c| {
            translate_called_once(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^"(\w+)"'s refusal callback is handed the refusal once, with the (\w+) event, the (\w+) command as it was sent, and that (\w+), over the state of instance "([^"]+)"$"#,
        |w, c| {
            let name: String = c.arg(0);
            over_instance(w, &name, c.arg(4));
            translate_called_once(w, name, c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r"^HandleRefusal answers one output: the (\w+) fact for the trigger's root, its cause the \w+ event$",
        |w, c| {
            answers_one_output(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^a (\w+) fact is recorded on "([\w-]+)" (?:root|item) "([^"]+)"$"#,
        |w, c| {
            fact_delivered(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^exactly one fact is recorded on "([\w-]+)" for the refusal, and it is the output HandleRefusal answered$"#,
        |w, c| {
            exactly_one_fact(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^the coordinator builds no fact of its own from the refusal$",
        |w, _| {
            no_own_fact(w);
            done()
        },
    ),
    then(
        r#"^no handler of "([\w-]+)" is chosen by the refused command's type (\w+)$"#,
        |w, c| {
            no_handler_by_command(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^the (\w+) fact's fact_id is derived from the refused (\w+) command's id, the component "(\w+)" and its index$"#,
        |w, c| {
            id_from_refused(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^"(\w+)" answers (\w+) with two outputs to wallet "([\w-]+)": (\w+) for the stake, then (\w+) for the fee$"#,
        |w, c| {
            stake_then_fee(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    given(
        r#"^its sends lists the "([\w-]+)" fact (\w+), and its refusal callback answers a refusal of the fee's \w+ with \w+ of the stake's hold, for wallet "([\w-]+)"$"#,
        |w, c| {
            releases_the_stake(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^wallet "([\w-]+)" has enough available to hold the stake and too little left to hold the fee$"#,
        |w, c| {
            stake_but_not_fee(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^wallet "([\w-]+)" records the stake's hold and refuses the fee's HoldFunds with InsufficientFunds$"#,
        |w, c| {
            stake_held_fee_refused(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^HandleRefusal answers one output, (\w+) for wallet "([\w-]+)", its cause the \w+ event$"#,
        |w, c| {
            answers_release(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^wallet "([\w-]+)" records (\w+), answered APPLIED, not DUPLICATE$"#,
        |w, c| {
            release_applied(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^the stake's hold is released$", |w, _| {
        stake_released(w);
        done()
    }),
    then(
        r#"^its provenance is produced, naming the (\w+) event and the component "(\w+)"$"#,
        |w, c| {
            provenance_names_trigger(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^its edition is the (\w+) event's$", |w, c| {
        its_edition(w, c.arg(0));
        done()
    }),
    then(r#"^its correlation_id is "([^"]+)"$"#, |w, c| {
        its_correlation(w, c.arg(0));
        done()
    }),
    then(
        r#"^"(\w+)"'s HandleRefusal (is not called|is called with the refusal|is called with the (\w+) refusal)$"#,
        |w, c| {
            translate_called(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^HoldFunds is neither sent again nor dead-lettered$",
        |w, _| {
            neither_retried_nor_dead_lettered(w);
            done()
        },
    ),
    then(
        r#"^nothing is recorded in "([\w-]+)"(?: or "([\w-]+)")?$"#,
        |w, c| {
            nothing_recorded(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^"(\w+)"'s HandleRefusal fails INTERNAL with reason (\w+), naming command_type (\w+)$"#,
        |w, c| {
            translate_refused(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^the policy step is dead-lettered and (?:alerted at the policy|an alert is raised)$",
        |w, _| {
            step_dead_lettered(w);
            done()
        },
    ),
    then(
        r#"^the policy step is dead-lettered as rejected_refusal, its source_component "(\w+)", a policy$"#,
        |w, c| {
            dead_lettered_as_refusal(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^the letter holds the book of the (\w+) event, the (\w+) command as it was sent and the (\w+) refusal$",
        |w, c| {
            letter_holds_request(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^no dead letter holds the (\w+) command as rejected_command or the (\w+) book as rejected_events$",
        |w, c| {
            no_command_or_events_letter(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^wallet "([\w-]+)" answers HoldFunds refused, carrying (\w+) with available (\d+) and requested (\d+)$"#,
        |w, c| {
            refused_with_object(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^"(\w+)"'s HandleRefusal receives a refusal that unpacks to (\w+) with available (\d+) and requested (\d+)$"#,
        |w, c| {
            receives_refusal(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(r"^the refusal carries no text$", |w, _| {
        no_text(w);
        done()
    }),
    then(
        r#"^CloseHold is answered INTERNAL with reason (\w+), cause (\w+) and cause\.wallet "([\w-]+)"$"#,
        |w, c| {
            close_hold_answered(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^HoldFunds fails FAILED_PRECONDITION with reason (\w+), stream wallet "([\w-]+)" in edition "([\w-]+)" and edition "[\w-]+"$"#,
        |w, c| {
            hold_funds_not_forked(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^recording that fact on "([\w-]+)" fails (\w+) with reason (\w+)$"#,
        |w, c| {
            refusal_fact_fails(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^the fact is not sent again, and no dead letter holds it$",
        |w, _| {
            fact_not_sent_again(w);
            done()
        },
    ),
    then(
        r#"^"(\w+)"'s position follows its failure setting$"#,
        |w, c| {
            position_follows(w, c.arg(0));
            done()
        },
    ),
];

fn wallet(w: &mut Coordinator) {
    w.aggregate("wallet");
}

fn one_callback(
    w: &mut Coordinator,
    name: String,
    _refusal: String,
    _command: String,
    fact: String,
) {
    locked(&named_policy(w, &name).script).translation = Some(Translation::Fact(fact));
}

fn too_little(w: &mut Coordinator, wallet: String, amount: u64) {
    short(w, &wallet, 0, amount);
}

fn available_and_asked(w: &mut Coordinator, wallet: String, available: u64, amount: u64) {
    short(w, &wallet, available, amount);
}

/// Wallet `name` short, holding `available`: HoldFunds refused with
/// InsufficientFunds for `requested`.
fn short(w: &mut Coordinator, name: &str, available: u64, requested: u64) {
    let cover = w.cover("wallet", name);
    w.write(&cover, &["FundsShort"]);
    w.business("wallet").rule(Rule {
        input: "HoldFunds".to_string(),
        once: Some("FundsShort".to_string()),
        refusal: Refusal::Typed(insufficient_funds(available, requested)),
    });
}

fn answers_with_status(w: &mut Coordinator, _wallet: String, answer: String) {
    let refusal = match answer.as_str() {
        "refused, carrying InsufficientFunds" => Refusal::Typed(insufficient_funds(0, 500)),
        grpc => {
            let mut error = internal(&format!("WALLET_{grpc}"));
            error.code = status(grpc);
            Refusal::Error(error)
        }
    };
    w.business("wallet").rule(Rule {
        input: "HoldFunds".to_string(),
        once: None,
        refusal,
    });
}

fn no_callback(w: &mut Coordinator, name: String) {
    locked(&named_policy(w, &name).script).translation = None;
}

pub(crate) fn callback_fails(w: &mut Coordinator, name: String) {
    let code = internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    if let Some(def) = w.managers.iter().find(|def| def.name == name) {
        locked(&def.script).refusal_fails = Some(code);
        return;
    }
    locked(&named_policy(w, &name).script).translation = Some(Translation::Fails(code));
}

fn empty_translation(w: &mut Coordinator, name: String, aggregate: String) {
    locked(&named_policy(w, &name).script).translation = Some(Translation::Empty(aggregate));
}

fn builds_another(w: &mut Coordinator, name: String, command: String, on: String) {
    let def = named_policy(w, &name);
    let header = Header {
        name,
        input: def.inputs[0].clone(),
        output: def.output.clone(),
    };
    let output = header.output.clone();
    reacts(
        w,
        &header,
        reaction(&on, &output, &command, Root::Named("p-1".to_string())),
    );
}

fn lists_no_refusal(w: &mut Coordinator, _command: String) {
    w.aggregate("wallet");
}

fn handler_fails_own_key(
    w: &mut Coordinator,
    _wallet: String,
    command: String,
    key: String,
    arg: String,
) {
    w.business("wallet").rule(Rule {
        input: command,
        once: None,
        refusal: CodedError::bug(&key, [("wallet".to_string(), arg)]).into(),
    });
}

fn buy_in_forked(w: &mut Coordinator, correlation: String, edition: String, _wallet: String) {
    let cover = Cover {
        edition: Some(edition),
        ..w.cover("buy-in", &correlation)
    };
    w.fork(&cover);
}

async fn records_buy_in(
    w: &mut Coordinator,
    name: String,
    event: String,
    wallet: String,
    edition: String,
    correlation: String,
) {
    let correlation = if correlation.is_empty() {
        "the-buy-in".to_string()
    } else {
        correlation
    };
    let def = holds_funds(w);
    for reaction in locked(&def.script).reactions.iter_mut() {
        reaction.root = Root::Named(wallet.clone());
    }
    w.begin();
    let aggregate = w.aggregate_of(&name);
    let cover = Cover {
        edition: (!edition.is_empty()).then_some(edition),
        ..w.cover(&aggregate, &correlation)
    };
    w.record(&cover, &event, Some(&correlation)).await;
}

/// The one HandleRefusal request the policy (or process manager) was
/// handed: the refused command.
fn the_translation(w: &Coordinator, name: &str) -> RefusedCommand {
    if let Some(def) = w.managers.iter().find(|def| def.name == name) {
        let script = locked(&def.script);
        assert_eq!(script.refusals.len(), 1, "{:?}", script.refusals);
        return (script.refusals[0].refused.clone()).expect("the refused command");
    }
    let script = locked(&named_policy(w, name).script);
    assert_eq!(script.refusals.len(), 1, "{:?}", script.refusals);
    script.refusals[0].clone()
}

/// The process manager `name`'s one refusal was recorded over the history
/// of its instance `correlation` (decision 14.168: through the pipeline its
/// events take).
fn over_instance(w: &Coordinator, name: &str, correlation: String) {
    let def = (w.managers.iter().find(|def| def.name == name)).expect("the process manager");
    let script = locked(&def.script);
    let history = (script.refusals.first()).and_then(|handed| handed.history.clone());
    let cover = history
        .and_then(|book| book.cover)
        .expect("its instance's history");
    assert_eq!(cover, w.cover(&def.aggregate, &correlation));
}

fn wallet_refuses(w: &mut Coordinator, wallet: String, refusal: String) {
    assert_eq!(w.business("wallet").delivered().len(), 1);
    let translation = the_translation(w, "BuyInToWallet");
    let refused = translation.refusal.expect("a refusal");
    assert_eq!(bare(&refused), refusal);
    let cover = w.cover("wallet", &wallet);
    assert!(w.persisted(&cover).is_empty());
}

fn translate_called_once(
    w: &mut Coordinator,
    name: String,
    event: String,
    command: String,
    refusal: String,
) {
    let translation = the_translation(w, &name);
    let trigger = translation.trigger.expect("a trigger");
    let events: Vec<String> = trigger
        .pages
        .iter()
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect();
    assert_eq!(events, [event]);
    let sent = translation.command.expect("the refused command");
    let payload = (sent.page.as_ref()).and_then(|p| p.payload.as_ref());
    assert_eq!(payload.map(bare), Some(command));
    let aggregate = sent
        .cover
        .as_ref()
        .map(|c| c.aggregate.clone())
        .expect("a cover");
    let delivered = w.business(&aggregate).delivered().pop().expect("delivered");
    assert_eq!(
        delivered.input(),
        Some(Input::Command(sent)),
        "as it was sent"
    );
    let refused = translation.refusal.expect("a refusal");
    assert_eq!(bare(&refused), refusal);
}

fn answers_one_output(w: &mut Coordinator, fact: String) {
    let input = holds_funds(w).inputs[0].clone();
    let delivered = facts(w, &input, &fact);
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert!(delivered[0].causation().is_some(), "caused by the trigger");
}

fn fact_delivered(w: &mut Coordinator, fact: String, aggregate: String, name: String) {
    let delivered = facts(w, &aggregate, &fact);
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(delivered[0].cover(), Some(w.cover(&aggregate, &name)));
    assert!(delivered[0].causation().is_some(), "a reaction's");
}

fn exactly_one_fact(w: &mut Coordinator, aggregate: String) {
    let delivered = facts(w, &aggregate, "");
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(
        fact_payload(&delivered[0]).map(|p| bare(&p)),
        Some("RecordHoldDecline".to_string())
    );
}

fn no_own_fact(w: &mut Coordinator) {
    let input = holds_funds(w).inputs[0].clone();
    let delivered = facts(w, &input, "");
    assert!(
        delivered
            .iter()
            .all(|d| fact_payload(d).is_some_and(|p| bare(&p) == "RecordHoldDecline")),
        "{delivered:?}"
    );
}

fn no_handler_by_command(w: &mut Coordinator, name: String, command: String) {
    let aggregate = w.aggregate_of(&name);
    for delivered in w.business(&aggregate).delivered() {
        let any = delivered.payload();
        assert_ne!(any.map(|a| bare(&a)), Some(command.clone()));
    }
}

/// The refusal fact delivered to the policy's source.
fn the_refusal_fact(w: &mut Coordinator) -> Delivered {
    let input = holds_funds(w).inputs[0].clone();
    let delivered = facts(w, &input, "RecordHoldDecline");
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    delivered[0].clone()
}

/// The HoldFunds the wallet was delivered.
fn the_hold(w: &mut Coordinator) -> Delivered {
    w.business("wallet")
        .delivered()
        .pop()
        .expect("HoldFunds delivered")
}

fn id_from_refused(w: &mut Coordinator, _fact: String, _command: String, component: String) {
    let fact = the_refusal_fact(w).id().expect("its id");
    let hold = the_hold(w).id().expect("the refused command's id");
    let derived = angzarr_embedded::ids::refusal_output_id(&hold, &component, 0);
    assert_eq!(Some(fact), derived.ok(), "decision 14.145");
}

fn stake_then_fee(
    w: &mut Coordinator,
    name: String,
    on: String,
    wallet: String,
    stake: String,
    fee: String,
) {
    let mut script = locked(&named_policy(w, &name).script);
    script.reactions.clear();
    for command in [stake, fee] {
        script.reactions.push(reaction(
            &on,
            "wallet",
            &command,
            Root::Named(wallet.clone()),
        ));
    }
}

fn releases_the_stake(w: &mut Coordinator, aggregate: String, fact: String, wallet: String) {
    let name = holds_funds(w).name.clone();
    crate::tests::policies::also_sends(w, &name, &aggregate, &fact);
    let release = crate::tests::policy::Reaction {
        on: String::new(),
        aggregate,
        command: fact,
        arm: crate::tests::policy::Arm::Fact,
        root: Root::Named(wallet),
        covering: None,
        expecting: None,
    };
    locked(&named_policy(w, &name).script).translation = Some(Translation::Outputs(vec![release]));
}

fn stake_but_not_fee(w: &mut Coordinator, _wallet: String) {
    // The wallet's second delivery, the fee's hold, is refused.
    let wallet = w.business("wallet");
    wallet.declare_refusal("HoldFunds", "InsufficientFunds");
    wallet.nth(2, |answer| {
        answer.refuse = Some(Refusal::Typed(insufficient_funds(0, 10)));
    });
}

fn stake_held_fee_refused(w: &mut Coordinator, wallet: String) {
    let script = locked(&holds_funds(w).script);
    let [refused] = script.refusals.as_slice() else {
        panic!("one refusal: {:?}", script.refusals);
    };
    assert_eq!(
        refused.refusal.as_ref().map(bare),
        Some("InsufficientFunds".to_string())
    );
    drop(script);
    let cover = w.cover("wallet", &wallet);
    let held: Vec<String> = (w.persisted(&cover).iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect();
    assert_eq!(
        held.first().map(String::as_str),
        Some("HoldFunds"),
        "{held:?}"
    );
}

fn answers_release(w: &mut Coordinator, fact: String, wallet: String) {
    let delivered = facts(w, "wallet", &fact);
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(delivered[0].cover(), Some(w.cover("wallet", &wallet)));
    let trigger = delivered[0].causation().expect("caused by the trigger");
    let source = trigger.stream.expect("the trigger's stream");
    assert_eq!(source.aggregate, holds_funds(w).inputs[0]);
}

fn release_applied(w: &mut Coordinator, wallet: String, fact: String) {
    let cover = w.cover("wallet", &wallet);
    let recorded: Vec<String> = (w.persisted(&cover).iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect();
    assert_eq!(
        recorded,
        ["HoldFunds".to_string(), fact],
        "recorded, never DUPLICATE"
    );
}

fn stake_released(w: &mut Coordinator) {
    let delivered = facts(w, "wallet", "ReleaseHold");
    let release = delivered[0].id().expect("its id");
    let stake = (w.business("wallet").delivered().into_iter())
        .find_map(|d| d.command().and(d.id()))
        .expect("the stake's hold");
    assert_ne!(release, stake, "never the stake's id (decision 14.145)");
}

fn provenance_names_trigger(w: &mut Coordinator, event: String, component: String) {
    let produced = the_refusal_fact(w).produced().expect("produced");
    let causation = produced.causation.expect("a causation");
    let stream = causation.stream.clone().expect("its stream");
    let at = causation.sequence.as_ref().map_or(0, |s| s.sequence);
    let page = w
        .pages(&stream)
        .into_iter()
        .find(|p| p.plain_sequence() == at)
        .expect("the trigger");
    let named = angzarr_embedded::angzarr_router::page_event(&page).map(bare);
    assert_eq!(named, Some(event));
    assert_eq!(produced.component, component);
}

fn its_edition(w: &mut Coordinator, _event: String) {
    let fact = the_refusal_fact(w);
    let trigger = fact
        .causation()
        .and_then(|c| c.stream)
        .expect("its trigger");
    let cover = fact.cover().expect("its stream");
    assert_eq!(cover.edition, trigger.edition);
}

fn its_correlation(w: &mut Coordinator, correlation: String) {
    let Some(Input::Fact(fact)) = the_refusal_fact(w).input() else {
        panic!("a fact");
    };
    let page = fact.page.expect("a page");
    assert_eq!(page.correlation_id, Some(root(&correlation)));
}

/// `name`'s React answers `on` with a fact that states the sequence it
/// expects, which only a command may.
fn answers_expecting_fact(w: &mut Coordinator, name: String, on: String) {
    const FACT: &str = "RecordHold";
    w.business("wallet").declare_fact(FACT);
    let mut script = locked(&named_policy(w, &name).script);
    let reaction = (script.reactions.iter_mut())
        .find(|reaction| reaction.on == on)
        .expect("its reaction");
    reaction.arm = crate::tests::policy::Arm::Fact;
    reaction.command = FACT.to_string();
    reaction.expecting = Some(0);
    if let Some(sends) = script.sends.as_mut() {
        sends.push(FACT.to_string());
    }
}

/// `event`, the trigger, is dead-lettered and alerted, and `name`'s
/// position holds at it: PARK, the setting it is given none of its own for.
fn held_by_setting(w: &mut Coordinator, event: String, name: String) {
    let letters = w.log.letters();
    let [letter] = &letters[..] else {
        panic!("one letter: {letters:?}");
    };
    let Some(Payload::RejectedEvents(book)) = &letter.payload else {
        panic!("rejected_events: {letter:?}");
    };
    let types: Vec<String> = (book.pages.iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect();
    assert_eq!(types, [event]);
    assert_eq!(letter.source_component, name);
    assert!(!w.alerts().is_empty(), "an alert is raised");
    let trigger = book.cover.clone().expect("its stream");
    let at = book.pages[0].plain_sequence();
    assert_eq!(w.position(&name, &trigger), at, "held at the trigger");
}

/// The kernel's relay is a message outbox every handler has: its answer
/// is written with its position, then sent from what was written.
fn through_an_outbox(w: &mut Coordinator, name: String) {
    named_policy(w, &name);
}

fn translate_called(w: &mut Coordinator, name: String, called: String, refusal: String) {
    if let Some(desk) = w.desk.as_ref().filter(|desk| desk.is(&name)) {
        assert_eq!((called.as_str(), desk.refusals()), ("is not called", 0));
        return;
    }
    let script = locked(&named_policy(w, &name).script);
    assert_eq!(
        script.refusals.len(),
        usize::from(called != "is not called")
    );
    if !refusal.is_empty() {
        let typed = script.refusals[0].refusal.as_ref().map(bare);
        assert_eq!(typed, Some(refusal));
    }
}

/// How often HoldFunds was delivered.
fn holds(w: &mut Coordinator) -> usize {
    w.business("wallet").delivered().len()
}

/// The dead letters of HoldFunds itself: its rejected command.
fn hold_funds_letters(w: &Coordinator) -> Vec<AngzarrDeadLetter> {
    w.log
        .letters()
        .into_iter()
        .filter(|l| match &l.payload {
            Some(Payload::RejectedCommand(book)) => {
                book.cover.as_ref().is_some_and(|c| c.aggregate == "wallet")
            }
            _ => false,
        })
        .collect()
}

fn neither_retried_nor_dead_lettered(w: &mut Coordinator) {
    assert_eq!(holds(w), 1);
    assert!(
        hold_funds_letters(w).is_empty(),
        "{:?}",
        hold_funds_letters(w)
    );
}

/// The events recorded in `aggregate` since the first when, but for the
/// trigger the scenario recorded itself.
fn recorded_in(w: &Coordinator, aggregate: &str) -> Vec<String> {
    if !w.aggregates.contains_key(aggregate) {
        return Vec::new();
    }
    w.store_covers(aggregate)
        .iter()
        .flat_map(|c| w.persisted(c))
        .filter_map(|p| angzarr_embedded::angzarr_router::page_event(&p).map(bare))
        .filter(|name| name != "BuyInStarted" && name != "BuyInCancelled")
        .collect()
}

fn nothing_recorded(w: &mut Coordinator, first: String, second: String) {
    for aggregate in [first, second].iter().filter(|d| !d.is_empty()) {
        assert!(
            recorded_in(w, aggregate).is_empty(),
            "{aggregate}: {:?}",
            recorded_in(w, aggregate)
        );
    }
}

/// The chain's failure, as its failed step answered it: reported by the
/// bus, no caller's answer (decision 14.171).
fn step_failure(w: &Coordinator) -> Answered {
    Answered::of_failed(&w.last_failed())
}

fn translate_refused(w: &mut Coordinator, name: String, reason: String, command_type: String) {
    assert_eq!(locked(&named_policy(w, &name).script).refusals.len(), 1);
    let answer = step_failure(w);
    assert_eq!(answer.status(), Some(status("INTERNAL")), "{answer:?}");
    assert_eq!(answer.reason(), Some(reason.as_str()), "{answer:?}");
    assert!(
        answer
            .arg("command_type")
            .is_some_and(|t| t.ends_with(&command_type)),
        "{answer:?}"
    );
}

fn step_dead_lettered(w: &mut Coordinator) {
    let letters = w.log.letters();
    assert!(
        letters
            .iter()
            .any(|l| l.source_component_kind() == ComponentKind::Policy),
        "{letters:?}"
    );
    assert!(!w.alerts().is_empty(), "alerted");
}

/// The one letter of a failing refusal callback (rejected_refusal; decision
/// 14.151), the request it was handed.
pub(crate) fn refusal_letter(w: &Coordinator) -> (AngzarrDeadLetter, RefusedCommand) {
    let letters = w.log.letters();
    let mut held = letters.iter().filter_map(|letter| match &letter.payload {
        Some(Payload::RejectedRefusal(request)) => Some((letter.clone(), (**request).clone())),
        _ => None,
    });
    let found = held
        .next()
        .unwrap_or_else(|| panic!("a rejected_refusal: {letters:?}"));
    assert!(held.next().is_none(), "one rejected_refusal: {letters:?}");
    found
}

fn dead_lettered_as_refusal(w: &mut Coordinator, name: String) {
    let (letter, _) = refusal_letter(w);
    assert_eq!(letter.source_component, name, "{letter:?}");
    assert_eq!(letter.source_component_kind(), ComponentKind::Policy);
    assert!(!w.alerts().is_empty(), "alerted");
}

fn letter_holds_request(w: &mut Coordinator, event: String, command: String, refusal: String) {
    let (letter, request) = refusal_letter(w);
    let trigger = request.trigger.as_ref().expect("the trigger's book");
    assert!(
        trigger.pages.iter().any(|page| matches!(
            &page.body,
            Some(event_page::Body::Event(any)) if bare(any) == event
        )),
        "the {event} event: {letter:?}"
    );
    let sent = (request.command.as_ref())
        .and_then(|book| book.page.as_ref())
        .and_then(|page| page.payload.as_ref())
        .expect("the refused command");
    assert_eq!(bare(sent), command, "{letter:?}");
    assert_eq!(
        bare(request.refusal.as_ref().expect("the refusal")),
        refusal
    );
    assert_eq!(request.instance, None, "a policy's: no instance");
    // Whole: the letter is what the callback was handed.
    let handed = locked(&named_policy(w, &letter.source_component).script)
        .refusals
        .clone();
    assert_eq!(handed, [request], "the request as handed");
}

fn no_command_or_events_letter(w: &mut Coordinator, _command: String, _event: String) {
    let letters = w.log.letters();
    assert!(
        !letters.iter().any(|letter| matches!(
            letter.payload,
            Some(Payload::RejectedCommand(_) | Payload::RejectedEvents(_))
        )),
        "{letters:?}"
    );
}

/// Decoded varint fields 1 and 2 of an InsufficientFunds.
fn funds(object: &Any) -> (u64, u64) {
    let (mut available, mut requested) = (0, 0);
    let mut bytes = object.value.iter().copied();
    while let Some(tag) = bytes.next() {
        let mut n = 0u64;
        let mut shift = 0;
        for byte in bytes.by_ref() {
            n |= u64::from(byte & 0x7f) << shift;
            shift += 7;
            if byte < 0x80 {
                break;
            }
        }
        match tag {
            0x08 => available = n,
            0x10 => requested = n,
            _ => {}
        }
    }
    (available, requested)
}

fn refused_with_object(
    w: &mut Coordinator,
    _wallet: String,
    refusal: String,
    available: u64,
    requested: u64,
) {
    let translation = the_translation(w, "BuyInToWallet");
    let refused = translation.refusal.expect("a refusal");
    assert_eq!(bare(&refused), refusal);
    assert_eq!(funds(&refused), (available, requested));
}

fn receives_refusal(
    w: &mut Coordinator,
    name: String,
    refusal: String,
    available: u64,
    requested: u64,
) {
    let translation = the_translation(w, &name);
    let refused = translation.refusal.expect("a refusal");
    assert_eq!(bare(&refused), refusal);
    assert_eq!(funds(&refused), (available, requested));
}

fn no_text(w: &mut Coordinator) {
    let translation = the_translation(w, "BuyInToWallet");
    let refused = translation.refusal.expect("a refusal");
    // The typed object alone: there is no field for text.
    assert!(!refused.type_url.is_empty(), "{refused:?}");
}

fn close_hold_answered(w: &mut Coordinator, reason: String, cause: String, wallet: String) {
    let answer = step_failure(w);
    assert_eq!(answer.status(), Some(status("INTERNAL")), "{answer:?}");
    assert_eq!(answer.reason(), Some(reason.as_str()), "{answer:?}");
    assert_eq!(answer.arg("cause"), Some(cause.as_str()));
    assert_eq!(answer.arg("cause.wallet"), Some(wallet.as_str()));
}

fn hold_funds_not_forked(w: &mut Coordinator, reason: String, wallet: String, edition: String) {
    // The reaction's refusal has no caller: its dead letter records it.
    let answer = crate::tests::editions::reaction_letter(w).expect("the reaction's dead letter");
    assert_eq!(
        answer.status(),
        Some(status("FAILED_PRECONDITION")),
        "{answer:?}"
    );
    assert_eq!(answer.reason(), Some(reason.as_str()));
    let cover = w.cover("wallet", &wallet);
    // The stream, its edition apart.
    let stream = format!("wallet/{}", cover.root.expect("a root"));
    assert_eq!(answer.arg("stream"), Some(stream.as_str()));
    assert_eq!(answer.arg("edition"), Some(edition.as_str()));
}

fn refusal_fact_fails(w: &mut Coordinator, aggregate: String, status_name: String, reason: String) {
    let answer = step_failure(w);
    assert_eq!(answer.status(), Some(status(&status_name)), "{answer:?}");
    assert_eq!(answer.reason(), Some(reason.as_str()), "{answer:?}");
    assert_eq!(facts(w, &aggregate, "").len(), 1, "recorded once");
}

fn fact_not_sent_again(w: &mut Coordinator) {
    let input = holds_funds(w).inputs[0].clone();
    assert_eq!(facts(w, &input, "").len(), 1, "sent once");
    let letters = w.log.letters();
    assert!(
        letters
            .iter()
            .all(|l| matches!(l.payload, Some(Payload::RejectedEvents(_)))),
        "only the trigger: {letters:?}"
    );
}

fn position_follows(w: &mut Coordinator, name: String) {
    crate::tests::policy_facts::follows_the_setting(w, &name);
}
