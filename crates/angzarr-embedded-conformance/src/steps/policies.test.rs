//! Givens and whens about policies: what each one's business code answers
//! a source event with, and the source events recorded for them to react
//! to.

use angzarr_embedded::v1::{RootKind, Sequence};

use crate::tests::bind::{done, given, when, Binding, Captures as _};
use crate::tests::handler_deletes::delete_on;
use crate::tests::messages::field;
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

/// A reaction on `on`: a `command` of `aggregate`'s package, at `root`.
pub(crate) fn reaction(on: &str, aggregate: &str, command: &str, root: Root) -> Reaction {
    Reaction {
        on: on.to_string(),
        aggregate: aggregate.to_string(),
        command: command.to_string(),
        arm: Arm::Command,
        root,
        covering: None,
        holding: Vec::new(),
        deleting: None,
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
        r#"^a policy ("\w+" translating from "[\w-]+" to "[\w-]+") that builds (?:a )?(\w+)(?: command)? from (\w+)(?:, setting its root to the trigger's correlation)?(?:, whose sends lists \w+ and the "([\w-]+)" fact (\w+))?$"#,
        |w, c| {
            builds(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" whose business code answers each of the first nine (\w+) events with an? (\w+) command for another order, a new one each time$"#,
        |w, c| {
            let header = order_policy(c.arg(0), "order");
            answers_another_stream(w, header, c.arg(1), c.arg(2));
            done()
        },
    ),
    when(
        r#"^a client's AddItem command for "order" "([\w-]+)" is handled$"#,
        |w, c| Box::pin(async move { add_item_handled(w, c.arg(0)).await }),
    ),
    given(
        r#"^a policy "(\w+)" whose sends lists (\w+), of which its process has no declaration$"#,
        |w, c| {
            sends_anothers(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^its business code answers (\w+) with an? (\w+) command whose cover names aggregate (?:"([\w-]+)"(?:, which (declares \w+|does not))?|unset), root "([^"]+)"$"#,
        |w, c| {
            let (aggregate, declares): (String, String) = (c.arg(2), c.arg(3));
            if !declares.is_empty() {
                let takes = declares != "does not";
                w.remotes.insert(aggregate.clone(), Remote::taking(takes));
            }
            answers_covering(w, c.arg(0), c.arg(1), aggregate, c.arg(4));
            done()
        },
    ),
    given(r#"^an "order" aggregate "([\w-]+)"$"#, |w, c| {
        w.speak_of(c.text(0));
        done()
    }),
    given(
        r#"^an "inventory" aggregate "[\w-]+", which declares (\w+) a command and (\w+) a fact$"#,
        |w, c| {
            let inventory = w.business("inventory");
            inventory.sent(c.text(0));
            inventory.declare_fact(c.text(1));
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" whose sends lists (\w+), declared a command of "([\w-]+)", an aggregate no coordinator known to this one holds$"#,
        |w, c| {
            let script = w.policy(c.text(0), "order", c.text(2));
            locked(&script).sends = Some(vec![c.arg(1)]);
            w.absent.insert(c.arg(2));
            done()
        },
    ),
    given(
        r#"^the (policy|reactor) "(\w+)"(, which finds the effect already done and says so,)? answers the (\w+) event with an? (\w+) (command|fact) for "([\w-]+)" "([\w-]+)"$"#,
        |w, c| {
            let header = order_policy(c.arg(1), c.text(6));
            let mut reaction = reaction(c.text(3), c.text(6), c.text(4), Root::Named(c.arg(7)));
            reaction.arm = arm_of(c.text(5));
            if reaction.arm == Arm::Fact {
                w.business(c.text(6)).declare_fact(c.text(4));
            }
            reacts(w, &header, reaction);
            let def = w.policies.last_mut().expect("just added");
            def.reactor = c.text(0) == "reactor";
            locked(&def.script).done = !c.text(2).is_empty();
            done()
        },
    ),
    given(
        r#"^the policy "(\w+)" answers the (\w+) event with a (\w+) command whose \(root\) field sku holds "([^"]+)" for "([\w-]+)" root compute_root\("[\w-]+", "[^"]+"\)$"#,
        |w, c| {
            let header = order_policy(c.arg(0), c.text(4));
            // It names no root: the field does.
            let command = Reaction {
                holding: field(c.text(3).as_bytes()),
                ..reaction(c.text(1), c.text(4), c.text(2), Root::Unnamed)
            };
            let kind = RootKind::NaturalKey;
            w.business(c.text(4)).declare_root(c.text(2), 1, kind);
            reacts(w, &header, command);
            done()
        },
    ),
    given(
        r#"^the sends of the (?:policy|(reactor)) "(\w+)"(?:, which finds the effect already done,|, which (declares that it sends deletes))? lists the "inventory" command (\w+) and fact (\w+), and the "order" command and fact (\w+) and (\w+)$"#,
        |w, c| {
            let script = w.policy(c.text(1), "order", "inventory");
            let def = w.policies.last_mut().expect("just added");
            def.reactor = !c.text(0).is_empty();
            let of = |aggregate: &str, name: &str| (aggregate.to_string(), name.to_string());
            let mut script = locked(&script);
            script.done = !c.text(0).is_empty();
            script.sends_deletes = !c.text(2).is_empty();
            script.sends = Some(vec![c.arg(3), c.arg(4)]);
            script.also_sends = vec![of("order", c.text(5)), of("order", c.text(6))];
            drop(script);
            w.business("order").declare_fact(c.text(6));
            done()
        },
    ),
    given(
        r#"^its business code answers (\w+) with a (\w+) command for "inventory" "([\w-]+)", and with an? (.+)$"#,
        |w, c| {
            let header = last_policy(w);
            let sound = reaction(c.text(0), "inventory", c.text(1), Root::Named(c.arg(2)));
            let faulty = match c.text(3) {
                "fact with no payload" => Reaction {
                    command: String::new(),
                    arm: Arm::Fact,
                    ..sound.clone()
                },
                "second ReserveStock command, which names no root" => Reaction {
                    root: Root::Unnamed,
                    ..sound.clone()
                },
                "ReleaseStock command, which its sends does not list" => Reaction {
                    command: "ReleaseStock".to_string(),
                    ..sound.clone()
                },
                "InvoiceIssued fact, which its sends does not list" => Reaction {
                    command: "InvoiceIssued".to_string(),
                    arm: Arm::Fact,
                    ..sound.clone()
                },
                other => faulty_delete(w, c.text(0), other),
            };
            reacts(w, &header, sound);
            reacts(w, &header, faulty);
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" records (\w+)(?: at sequence (\d+) with correlation "([^"]+)")?$"#,
        |w, c| {
            Box::pin(async move {
                let correlation = c.arg(3);
                recorded_for_order(w, c.arg(1), correlation, c.arg(0), c.arg(2)).await
            })
        },
    ),
];

/// The delete that `fault` words, answered to `event`.
fn faulty_delete(w: &Coordinator, event: &str, fault: &str) -> Reaction {
    let mut delete = delete_on(event, &w.cover("order", "order-2"));
    let request = delete.deleting.as_mut().expect("a delete");
    match fault {
        "delete of order \"order-2\", without declaring that it sends deletes" => {}
        "delete whose request names order \"order-2\", addressed to order \"order-3\"" => {
            delete.root = Root::Named("order-3".to_string());
        }
        "delete of order \"order-2\" that states an expected sequence" => {
            request.expected_sequence = Some(Sequence::at(0));
        }
        "delete of order \"order-2\" that names \"OrderSummary\" to be waited for" => {
            request.handlers = vec!["OrderSummary".to_string()];
        }
        other => panic!("no such fault: {other}"),
    }
    delete
}

fn policy(w: &mut Coordinator, header: Header) {
    w.policy(&header.name, &header.input, &header.output);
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

/// The policy registered last.
pub(crate) fn last_policy(w: &Coordinator) -> Header {
    let def = w.policies.last().expect("a policy");
    Header {
        name: def.name.clone(),
        input: def.inputs[0].clone(),
        output: def.output.clone(),
    }
}

/// The handler scripted last is a reactor where the scenario's row names one.
pub(crate) fn of_its_rows_kind(w: &mut Coordinator) {
    let named = w.row.get("handler");
    let reactor = named.is_some_and(|handler| handler.starts_with("the reactor "));
    let def = w.policies.last_mut().expect("a handler");
    def.reactor = reactor;
}

fn answers_another_stream(w: &mut Coordinator, header: Header, on: String, command: String) {
    let reaction = reaction(&on, &header.output, &command, Root::Another);
    reacts(w, &header, reaction);
    let script = w.policy(&header.name, &header.input, &header.output);
    locked(&script).horizon = Some(CHAIN_HORIZON);
}

/// How many events of its chain a policy that answers "each of the first
/// nine" answers.
const CHAIN_HORIZON: u32 = 9;

/// An arm as a scenario names it.
pub(crate) fn arm_of(text: &str) -> Arm {
    match text {
        "fact" => Arm::Fact,
        _ => Arm::Command,
    }
}

async fn recorded_for_order(
    w: &mut Coordinator,
    event: String,
    correlation: String,
    order: String,
    at: String,
) {
    let cover = w.cover("order", &order);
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

/// The policy's reaction to `on`: `command` at `root`, its Cover naming
/// the aggregate `covering`.
fn answers_covering(
    w: &mut Coordinator,
    on: String,
    command: String,
    covering: String,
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

// ------------------------------------------------- several sources (C-0994)

/// The policy `name`, from "order" to `output`.
fn order_policy(name: String, output: &str) -> Header {
    Header {
        name,
        input: "order".to_string(),
        output: output.to_string(),
    }
}
