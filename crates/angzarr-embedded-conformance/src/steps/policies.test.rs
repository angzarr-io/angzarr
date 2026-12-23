//! Givens and whens about policies: what each one's business code answers
//! a source event with, and the source events recorded for them to react
//! to.

use angzarr_embedded::v1::Cover;

use crate::tests::bind::{done, given, when, Binding, Captures as _};
use crate::tests::policy::{locked, Arm, Reaction, Root};
use crate::tests::world::{Coordinator, Remote};

/// A policy as a scenario introduces it: `"OrderToInventory" translating
/// from "order" to "inventory"`.
#[derive(Debug, Default)]
pub(crate) struct Header {
    pub(crate) name: String,
    pub(crate) input: String,
    pub(crate) output: String,
}

/// The quoted words of `text`, in order.
pub(crate) fn quoted(text: &str) -> Vec<String> {
    text.split('"')
        .skip(1)
        .step_by(2)
        .map(str::to_string)
        .collect()
}

impl std::str::FromStr for Header {
    type Err = String;

    fn from_str(text: &str) -> Result<Header, String> {
        match &quoted(text)[..] {
            [name, input, output] => Ok(Header {
                name: name.clone(),
                input: input.clone(),
                output: output.clone(),
            }),
            _ => Err(format!("no policy header: {text}")),
        }
    }
}

/// A stream as a scenario names it: `"inventory" "inv-7"`.
#[derive(Debug, Default)]
pub(crate) struct Address {
    pub(crate) aggregate: String,
    pub(crate) root: String,
}

impl std::str::FromStr for Address {
    type Err = String;

    fn from_str(text: &str) -> Result<Address, String> {
        match &quoted(text)[..] {
            [aggregate, root] => Ok(Address {
                aggregate: aggregate.clone(),
                root: root.clone(),
            }),
            _ => Err(format!("no stream: {text}")),
        }
    }
}

/// A reaction on `on`: a `command` of `aggregate`'s package, at `root`.
pub(crate) fn reaction(on: &str, aggregate: &str, command: &str, root: Root) -> Reaction {
    Reaction {
        on: on.to_string(),
        aggregate: aggregate.to_string(),
        command: command.to_string(),
        arm: Arm::Command,
        root,
        covering: None,
        expecting: None,
    }
}

/// `reaction` added to the policy `name`'s script, the policy registered.
pub(crate) fn reacts(w: &mut Coordinator, header: &Header, reaction: Reaction) {
    let script = w.policy(&header.name, &header.input, &header.output);
    locked(&script).reactions.push(reaction);
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a policy ("\w+" translating from "[\w-]+" to "[\w-]+")(?:, whose sends lists the "[\w-]+" command \w+)?$"#,
        |w, c| {
            policy(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^a policy ("\w+" translating from "[\w-]+" to "[\w-]+") that sends (\w+) to ("[\w-]+" "[^"]+") on (\w+)$"#,
        |w, c| {
            sends_to_root(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^a policy ("\w+" translating from "[\w-]+" to "[\w-]+") that sends (\w+) with no root on (\w+)$"#,
        |w, c| {
            sends_with_no_root(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^a policy ("\w+" translating from "[\w-]+" to "[\w-]+") that builds (?:a )?(\w+)(?: command)? from (\w+)(?:, setting its root to the trigger's correlation)?(?:, whose sends lists \w+ and the "([\w-]+)" fact (\w+))?$"#,
        |w, c| {
            builds(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    given(
        r#"^a policy ("\w+" translating from "[\w-]+" to "[\w-]+") whose sends lists (\w+) only$"#,
        |w, c| {
            sends_only(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^its business code answers an (\w+) event with an? (\w+) command for ("[\w-]+" "[^"]+")(?: and an? (\w+) command for "([\w-]+)")?$"#,
        |w, c| {
            its_business_code_answers(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    given(
        r#"^a policy ("\w+" translating from "[\w-]+" to "[\w-]+") whose business code answers every (\w+) event with an? (\w+) command for another order, a new one each time$"#,
        |w, c| {
            answers_another_stream(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r"^the policy handles (\w+) by emitting an? (\w+) (command|fact)$",
        |w, c| {
            handles_by_emitting(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^a policy ("\w+" translating from "[\w-]+" to "[\w-]+") that sends (?:the fact (\w+)|(\w+) as an? (command|fact)) to ("[\w-]+" "[^"]+") on (\w+)$"#,
        |w, c| {
            sends_arm_to_root(
                w,
                c.arg(0),
                c.arg(1),
                c.arg(2),
                c.arg(3),
                c.arg(4),
                c.arg(5),
            );
            done()
        },
    ),
    given(
        r#"^a policy ("\w+" translating from "[\w-]+" to "[\w-]+") whose business code answers an (\w+) event with (an? \w+ (?:command|fact) and then an? \w+ (?:command|fact)) for ("[\w-]+" "[^"]+")$"#,
        |w, c| {
            answers_in_order(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^no component of "([\w-]+)" is registered with the policy's coordinator, and it knows no coordinator for "[\w-]+"$"#,
        |w, c| {
            unregistered(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^an? (\w+) event (?:with correlation "([^"]+)" )?is recorded for order "([\w-]+)"(?: on the main timeline| in edition "([\w-]+)"| at sequence (\d+))?$"#,
        |w, c| {
            Box::pin(async move {
                recorded_for_order(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4)).await
            })
        },
    ),
    when(
        r#"^an AddItem command for "order" "([\w-]+)" is handled$"#,
        |w, c| Box::pin(async move { add_item_handled(w, c.arg(0)).await }),
    ),
    given(
        r#"^a policy ("\w+" translating from "[\w-]+" to "[\w-]+") whose business code answers an (\w+) event with one (command|fact) Output (\w+) for root "([^"]+)"$"#,
        |w, c| {
            answers_one_output(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    given(
        r#"^its business code answers an (\w+) event with an? (\w+) command whose Cover names aggregate "([\w-]+)" and (?:no edition|edition "([\w-]+)"), root "([^"]+)"$"#,
        |w, c| {
            let edition: String = c.arg(3);
            let covering = (c.arg(2), (!edition.is_empty()).then_some(edition));
            answers_covering(w, c.arg(0), c.arg(1), covering, c.arg(4));
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" whose sends lists (\w+), a command of an aggregate another process holds, with no declaration of it in the policy's process$"#,
        |w, c| {
            sends_anothers(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^its business code answers an (\w+) event with an? (\w+) command whose Cover names aggregate (?:"([\w-]+)", which (declares \w+|does not)|unset), root "([^"]+)"$"#,
        |w, c| {
            let (aggregate, declares): (String, String) = (c.arg(2), c.arg(3));
            if !aggregate.is_empty() {
                let takes = declares != "does not";
                w.remotes.insert(aggregate.clone(), Remote::taking(takes));
            }
            answers_covering(w, c.arg(0), c.arg(1), (aggregate, None), c.arg(4));
            done()
        },
    ),
    given(
        r#"^its business code answers an (\w+) event with two command Outputs, (\w+) for root "([^"]+)" and (\w+) for root "([^"]+)"$"#,
        |w, c| {
            answers_two_outputs(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    given(
        r#"^a policy ("\w+" translating from "[\w-]+" to "[\w-]+") whose reaction to an? (\w+) event is an? (\w+) command for this "order" stream$"#,
        |w, c| {
            reaction_for_this_stream(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^a policy ("\w+" translating \w+ from "[\w-]+" and \w+ from "[\w-]+" into \w+ for "[\w-]+")$"#,
        |w, c| {
            from_two_sources(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^an? (\w+) event is recorded for (\w+) "([\w-]+)" and an? (\w+) event for (\w+) "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                recorded_on_two_sources(
                    w,
                    c.arg(0),
                    c.arg(1),
                    c.arg(2),
                    c.arg(3),
                    c.arg(4),
                    c.arg(5),
                )
                .await
            })
        },
    ),
];

fn policy(w: &mut Coordinator, header: Header) {
    w.policy(&header.name, &header.input, &header.output);
}

fn sends_to_root(w: &mut Coordinator, header: Header, command: String, to: Address, on: String) {
    let reaction = reaction(&on, &to.aggregate, &command, Root::Named(to.root));
    reacts(w, &header, reaction);
}

fn sends_with_no_root(w: &mut Coordinator, header: Header, command: String, on: String) {
    let reaction = reaction(&on, &header.output, &command, Root::Unnamed);
    reacts(w, &header, reaction);
}

fn builds(
    w: &mut Coordinator,
    header: Header,
    command: String,
    on: String,
    fact_of: String,
    fact: String,
) {
    let reaction = reaction(&on, &header.output, &command, Root::TriggerCorrelation);
    reacts(w, &header, reaction);
    if !fact.is_empty() {
        also_sends(w, &header.name, &fact_of, &fact);
    }
}

/// The policy `name` lists `aggregate`'s fact `fact` in its sends beside
/// the commands it sends its destination, a compensation its refusal
/// callback answers (decision 14.140), and `aggregate` takes the fact.
pub(crate) fn also_sends(w: &mut Coordinator, name: &str, aggregate: &str, fact: &str) {
    w.business(aggregate).declare_fact(fact);
    let def = (w.policies.iter())
        .find(|p| p.name == name)
        .expect("the policy");
    locked(&def.script)
        .also_sends
        .push((aggregate.to_string(), fact.to_string()));
}

fn sends_only(w: &mut Coordinator, header: Header, sent: String) {
    let script = w.policy(&header.name, &header.input, &header.output);
    locked(&script).sends = Some(vec![sent]);
}

/// The policy registered last.
pub(crate) fn last_policy(w: &Coordinator) -> Header {
    let def = w.policies.last().expect("a policy");
    Header {
        name: def.name.clone(),
        input: def.inputs[0].clone(),
        output: def.output.clone(),
    }
}

fn its_business_code_answers(
    w: &mut Coordinator,
    on: String,
    first: String,
    to: Address,
    second: String,
    other: String,
) {
    let header = last_policy(w);
    reacts(
        w,
        &header,
        reaction(&on, &to.aggregate, &first, Root::Named(to.root)),
    );
    if !second.is_empty() {
        let elsewhere = reaction(&on, &other, &second, Root::Named("elsewhere-1".to_string()));
        reacts(w, &header, elsewhere);
    }
}

fn answers_another_stream(w: &mut Coordinator, header: Header, on: String, command: String) {
    let reaction = reaction(&on, &header.output, &command, Root::Another);
    reacts(w, &header, reaction);
    let script = w.policy(&header.name, &header.input, &header.output);
    locked(&script).horizon = Some(CHAIN_HORIZON);
}

/// How deep an unending chain's business code goes before it answers
/// nothing: deeper than any depth a scenario checks (C-1059 checks 9), so
/// the chain is seen to run on past it.
const CHAIN_HORIZON: u32 = 12;

fn handles_by_emitting(w: &mut Coordinator, on: String, command: String, arm: String) {
    let header = last_policy(w);
    let mut reaction = reaction(
        &on,
        &header.output,
        &command,
        Root::Named("t-1".to_string()),
    );
    reaction.arm = arm_of(&arm);
    reacts(w, &header, reaction);
}

/// An arm as a scenario names it.
pub(crate) fn arm_of(text: &str) -> Arm {
    match text {
        "fact" => Arm::Fact,
        _ => Arm::Command,
    }
}

fn sends_arm_to_root(
    w: &mut Coordinator,
    header: Header,
    fact: String,
    named: String,
    arm: String,
    to: Address,
    on: String,
) {
    let (command, arm) = match fact.is_empty() {
        false => (fact, Arm::Fact),
        true => (named, arm_of(&arm)),
    };
    let mut reaction = reaction(&on, &to.aggregate, &command, Root::Named(to.root));
    reaction.arm = arm;
    reacts(w, &header, reaction);
}

/// Two outputs as a scenario lists them, in order: `a ReserveStock command
/// and then a RecordStockHoldRequest fact`, each a type and whether it is a
/// fact.
#[derive(Debug, Default)]
struct Outputs(Vec<(String, Arm)>);

impl std::str::FromStr for Outputs {
    type Err = String;

    fn from_str(text: &str) -> Result<Outputs, String> {
        text.split(" and then ")
            .map(|output| match output.split(' ').collect::<Vec<_>>()[..] {
                ["a" | "an", name, arm @ ("command" | "fact")] => {
                    Ok((name.to_string(), arm_of(arm)))
                }
                _ => Err(format!("no output: {output}")),
            })
            .collect::<Result<_, _>>()
            .map(Outputs)
    }
}

fn answers_in_order(
    w: &mut Coordinator,
    header: Header,
    on: String,
    outputs: Outputs,
    to: Address,
) {
    for (name, arm) in outputs.0 {
        let mut reaction = reaction(&on, &to.aggregate, &name, Root::Named(to.root.clone()));
        reaction.arm = arm;
        reacts(w, &header, reaction);
    }
}

fn unregistered(w: &mut Coordinator, aggregate: String) {
    w.absent.insert(aggregate);
}

async fn recorded_for_order(
    w: &mut Coordinator,
    event: String,
    correlation: String,
    order: String,
    edition: String,
    at: String,
) {
    let cover = Cover {
        edition: (!edition.is_empty()).then_some(edition),
        ..w.cover("order", &order)
    };
    if let Ok(at) = at.parse::<usize>() {
        // The events before it, written as a given's are.
        let before = at - w.pages(&cover).len();
        w.write(&cover, &vec!["OrderNoteAdded"; before]);
    }
    w.begin();
    let correlation = match correlation.is_empty() {
        true => w.order_correlation.clone(),
        false => Some(correlation),
    };
    w.record(&cover, &event, correlation.as_deref()).await;
}

async fn add_item_handled(w: &mut Coordinator, order: String) {
    w.begin();
    let cover = w.cover("order", &order);
    let book = w.command(&cover, "AddItem");
    w.handle(book).await;
}

/// The policy a scenario's "policy-emitted" command comes from: `Reactor`,
/// from `payment` to `aggregate`, sending `command` to the stream `root` on
/// each PaymentReceived.
pub(crate) fn reactor(w: &mut Coordinator, aggregate: &str, command: &str, root: Root) {
    let header = Header {
        name: "Reactor".to_string(),
        input: "payment".to_string(),
        output: aggregate.to_string(),
    };
    let reaction = reaction("PaymentReceived", aggregate, command, root);
    reacts(w, &header, reaction);
}

/// A PaymentReceived recorded on the payment stream: what sets
/// [`reactor`] off. Pending, for the scenario's when to handle.
pub(crate) fn payment_received(w: &mut Coordinator) -> angzarr_embedded::v1::CommandBook {
    let cover = w.cover("payment", "p-1");
    w.command(&cover, "RecordPaymentReceived")
}

fn answers_one_output(
    w: &mut Coordinator,
    header: Header,
    on: String,
    arm: String,
    name: String,
    root: String,
) {
    let mut reaction = reaction(&on, &header.output, &name, Root::Named(root));
    reaction.arm = arm_of(&arm);
    reacts(w, &header, reaction);
    owned_elsewhere(w, &header.output);
}

/// The policy's reaction to `on`: `command` at `root`, its Cover naming
/// `covering`, an aggregate and an edition.
fn answers_covering(
    w: &mut Coordinator,
    on: String,
    command: String,
    covering: (String, Option<String>),
    root: String,
) {
    let def = w.policies.last().expect("a policy");
    let mut reaction = reaction(&on, &def.output, &command, Root::Named(root));
    reaction.covering = Some(covering);
    locked(&def.script).reactions.push(reaction);
}

/// `name`, of "order", its sends listing `command` of "billing", which a
/// coordinator elsewhere holds and nothing here declares.
fn sends_anothers(w: &mut Coordinator, name: String, command: String) {
    let script = w.policy(&name, "order", "billing");
    locked(&script).sends = Some(vec![command]);
    w.remotes
        .insert("billing".to_string(), Remote::taking(true));
}

/// `aggregate` owned by a coordinator elsewhere, so each CommandBook and
/// reference book the policy's coordinator stamps for it is seen whole as
/// it leaves.
fn owned_elsewhere(w: &mut Coordinator, aggregate: &str) {
    w.remotes.entry(aggregate.to_string()).or_default();
}

fn answers_two_outputs(
    w: &mut Coordinator,
    on: String,
    first: String,
    first_root: String,
    second: String,
    second_root: String,
) {
    let header = last_policy(w);
    for (name, root) in [(first, first_root), (second, second_root)] {
        let reaction = reaction(&on, &header.output, &name, Root::Named(root));
        reacts(w, &header, reaction);
    }
    owned_elsewhere(w, &header.output);
}

fn reaction_for_this_stream(w: &mut Coordinator, header: Header, on: String, command: String) {
    let order = w.order().root.expect("a root").to_string();
    let reaction = reaction(&on, &header.output, &command, Root::Named(order));
    reacts(w, &header, reaction);
}

// ------------------------------------------------- several sources (C-0994)

/// A policy reading two aggregates, as a scenario introduces it:
/// `"ToInventory" translating OrderPlaced from "order" and ReturnReceived
/// from "returns" into ReserveStock for "inventory"`.
#[derive(Debug, Default)]
pub(crate) struct TwoSources {
    name: String,
    /// Each source's event the policy reacts to, and its aggregate.
    sources: [(String, String); 2],
    command: String,
    output: String,
}

impl std::str::FromStr for TwoSources {
    type Err = String;

    fn from_str(text: &str) -> Result<TwoSources, String> {
        let words: Vec<&str> = text.split_whitespace().collect();
        let unquoted = |word: &str| word.trim_matches('"').to_string();
        match words[..] {
            [name, "translating", first, "from", first_aggregate, "and", second, "from", second_aggregate, "into", command, "for", output] => {
                Ok(TwoSources {
                    name: unquoted(name),
                    sources: [
                        (first.to_string(), unquoted(first_aggregate)),
                        (second.to_string(), unquoted(second_aggregate)),
                    ],
                    command: command.to_string(),
                    output: unquoted(output),
                })
            }
            _ => Err(format!("no two-source policy: {text}")),
        }
    }
}

fn from_two_sources(w: &mut Coordinator, policy: TwoSources) {
    let inputs = policy
        .sources
        .each_ref()
        .map(|(_, aggregate)| aggregate.as_str());
    let script = w.policy_from(&policy.name, &inputs, &policy.output);
    let mut script = locked(&script);
    for (on, _) in &policy.sources {
        // Each output at a root of its own, per trigger.
        let reaction = reaction(on, &policy.output, &policy.command, Root::Another);
        script.reactions.push(reaction);
    }
}

async fn recorded_on_two_sources(
    w: &mut Coordinator,
    first: String,
    first_aggregate: String,
    first_root: String,
    second: String,
    second_aggregate: String,
    second_root: String,
) {
    let first_cover = w.cover(&first_aggregate, &first_root);
    let second_cover = w.cover(&second_aggregate, &second_root);
    w.begin();
    w.record(&first_cover, &first, None).await;
    w.record(&second_cover, &second, None).await;
}
