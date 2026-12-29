//! Givens declaring the protos: components by their markers, and the
//! commands, facts and events that their words name.

use cucumber::given;

use crate::spec::protos::{Field, full, package_of};
use crate::spec::world::{Generator, component_name_of, marker_of};

/// The scenarios' kinds of component, as they name them.
fn kind_of(words: &str) -> &'static str {
    match words {
        "an aggregate" => "AGGREGATE",
        "a policy" => "POLICY",
        "a projector" => "PROJECTOR",
        "a reactor" => "REACTOR",
        other => panic!("no kind {other}"),
    }
}

/// The quoted names of `text`, in order.
pub(crate) fn quoted(text: &str) -> Vec<String> {
    (text.split('"').skip(1).step_by(2))
        .map(str::to_string)
        .collect()
}

// ---- aggregates

/// An aggregate component `name` owning `aggregate`, and what the scenario
/// says of it after: the commands and facts it takes (`commands "a" and
/// "b"`), or the events it emits.
#[given(
    regex = r#"^an aggregate component "([\w-]+)" owning aggregate "([\w-]+)"((?: with | that emits | that takes ).*)?$"#
)]
fn aggregate_component(w: &mut Generator, name: String, aggregate: String, says: String) {
    w.aggregate(&name, &aggregate);
    match says.trim() {
        "" | "that takes nothing" | "that takes no fact" => {}
        emits if emits.starts_with("that emits ") => {
            for event in quoted(emits) {
                w.emits(&name, &event);
            }
        }
        with => aggregate_with(w, &name, with),
    }
}

/// What `with` says the aggregate `name` has: a message alone, or a command
/// or a fact (or two) it takes, with its mode, the event it emits or its
/// option.
fn aggregate_with(w: &mut Generator, name: &str, with: &str) {
    if let Some(message) = with.strip_prefix("with message ") {
        w.protos.message(&full(&quoted(message)[0]));
        return;
    }
    if let Some(input) = with.strip_suffix(" marking no root field") {
        let kind = input.split(' ').nth(1).expect("a kind");
        crate::spec::roots::unrooted(w, kind, &quoted(input)[0]);
        return;
    }
    if let Some((_, both)) = with.split_once(" and fact ") {
        w.input(&quoted(with)[0], name);
        w.input(&quoted(both)[0], name).fact = true;
        return;
    }
    let fact = with.starts_with("with fact") || with.starts_with("with the fact");
    let (inputs, emits) = match with.find("emit") {
        Some(at) => (quoted(&with[..at]), quoted(&with[at..])),
        None => (quoted(with), Vec::new()),
    };
    for named in &inputs {
        let input = w.input(named, name);
        input.fact = fact;
        input.emits.extend(emits.iter().map(|e| full(e)));
    }
    if let Some((_, mode)) = with.split_once("naming conflict mode ") {
        w.input(&inputs[0], name).conflict = Some(mode.to_string());
    }
}

/// An aggregate whose state is a message of another package (C-0535).
#[given(
    regex = r#"^an aggregate component "(\w+)" owning aggregate "([\w-]+)" whose state message is "([^"]+)"$"#
)]
fn with_state(w: &mut Generator, name: String, aggregate: String, state: String) {
    w.aggregate(&name, &aggregate).keeps = vec![full(&state)];
}

/// An aggregate component `name` owning `aggregate`, its marker in `package`
/// (C-1111), its state perhaps in another (C-1257, C-1259; decision 14.170).
#[given(
    regex = r#"^an aggregate component "([\w-]+)" owning aggregate "([\w-]+)" in package "([\w.]+)"(?: whose state is "([^"]+)")?$"#
)]
fn in_package(w: &mut Generator, name: String, aggregate: String, package: String, state: String) {
    let marker = format!("{package}.{}", marker_of(&name));
    let component = w.declare(&name, &marker, "AGGREGATE");
    component.aggregate = Some(aggregate);
    component
        .keeps
        .extend(Some(state).filter(|s| !s.is_empty()));
}

/// An aggregate component declaring no state (C-1261, decision 14.170).
#[given(
    regex = r#"^an aggregate component "([\w-]+)" owning aggregate "([\w-]+)" that declares no state$"#
)]
fn no_state(w: &mut Generator, name: String, aggregate: String) {
    assert!(w.aggregate(&name, &aggregate).keeps.is_empty());
}

/// An aggregate component, named by its aggregate (the outline of C-0716 leaves
/// a trailing space where its row names no events).
#[given(regex = r#"^an aggregate component "([\w-]+)"\s*$"#)]
fn component_of_kind(w: &mut Generator, name: String) {
    w.aggregate(&name, &name);
}

/// A component declared by the marker named outright, its aggregate (an
/// aggregate's) its package's, and its component_name the one given.
#[given(
    regex = r#"^(an aggregate|a projector) declared by "([^"]+)"(?: owning aggregate "[\w-]+")? whose component_name is (empty|"[^"]*")$"#
)]
fn declared_by(w: &mut Generator, words: String, marker: String, name: String) {
    let kind = kind_of(&words);
    let component = w.declare(&marker, &full(&marker), kind);
    component.component_name = name.trim_matches('"').replace("empty", "");
    if kind == "AGGREGATE" {
        component.aggregate = Some(package_of(&marker).to_string());
    } else {
        component.follows = vec!["order.OrderPlaced".to_string()];
    }
}

#[given(regex = r#"^an aggregate declared by "([^"]+)" owning the aggregate "([^"]*)"$"#)]
fn declared_owning(w: &mut Generator, marker: String, aggregate: String) {
    w.declare(&marker, &full(&marker), "AGGREGATE").aggregate = Some(aggregate);
}

// ---- commands, facts and refusals

/// A command or a fact taken from outside its aggregate's package, or a
/// refusal declared there (C-1111), and a command in the marker's package or
/// its state's (C-1257, C-1259).
#[given(regex = r#"^"(\w+)" takes the command "([^"]+)", in package "\w+"$"#)]
#[given(regex = r#"^the command "([^"]+)" of "([\w-]+)" is declared in package "[\w.]+"$"#)]
fn command_declared(w: &mut Generator, first: String, second: String) {
    // The two texts name the command and its aggregate in either order.
    let (component, command) = match w.names.contains_key(&first) {
        true => (first, second),
        false => (second, first),
    };
    w.input(&command, &component);
}

#[given(
    regex = r#"^"(\w+)" takes the fact "([^"]+)", which emits an event of "(\w+)", in package "\w+"$"#
)]
fn fact_declared(w: &mut Generator, component: String, fact: String, package: String) {
    let input = w.input(&fact, &component);
    input.fact = true;
    input.emits = vec![format!("{package}.FundsDeposited")];
}

#[given(regex = r#"^a command that "(\w+)" takes is refused with "([^"]+)", in package "\w+"$"#)]
fn refused_with(w: &mut Generator, component: String, refusal: String) {
    let command = format!("{}.RefusingCommand", package_of(&w.named(&component)));
    w.input(&command, &component).refuses = vec![full(&refusal)];
}

/// A command or a fact of an aggregate, the events it emits, and a command's
/// mode and refusals.
#[given(
    regex = r#"^a (command|fact) "([^"]+)" of "(\w+)"(?: emitting ([^,]+?))?(?:, naming (?:conflict mode (\w+)|no conflict mode))?((?: whose| and) refuses .+)?$"#
)]
fn input_of(
    w: &mut Generator,
    kind: String,
    name: String,
    component: String,
    emits: String,
    mode: String,
    refuses: String,
) {
    let input = w.input(&name, &component);
    input.fact = kind == "fact";
    input.emits.extend(quoted(&emits).iter().map(|e| full(e)));
    input
        .refuses
        .extend(quoted(&refuses).iter().map(|r| full(r)));
    input.conflict = Some(mode).filter(|m| !m.is_empty());
}

#[given(regex = r#"^"([^"]+)" refuses with (.+)$"#)]
fn refuses_with(w: &mut Generator, command: String, refusals: String) {
    let input = w.untaken(&command);
    input
        .refuses
        .extend(quoted(&refusals).iter().map(|r| full(r)));
}

#[given(regex = r#"^"([^"]+)" declares no refuses$"#)]
fn declares_no_refuses(w: &mut Generator, command: String) {
    assert!(w.untaken(&command).refuses.is_empty(), "{command} refuses");
}

#[given(regex = r#"^the message "([^"]+)" carries \(command\) and \(fact\)$"#)]
fn carries_both(w: &mut Generator, message: String) {
    w.untaken(&message).both = true;
}

#[given(regex = r#"^the message "([^"]+)" carries \((command|fact)\), and "(\w+)" takes it$"#)]
fn carries(w: &mut Generator, message: String, option: String, component: String) {
    w.input(&message, &component).fact = option == "fact";
}

// ---- event handlers

/// A handler in a package of its own, the events it follows, and what it
/// sends.
#[given(
    regex = r#"^(?:a|the) (policy|projector|reactor) "([\w-]+)" that follows (no event|"[^"]+"(?: and "[^"]+")?)(?: and whose sends lists (.+))?$"#
)]
fn handler(w: &mut Generator, kind: String, name: String, follows: String, sends: String) {
    let component = w.component(&name, &kind.to_uppercase(), &format!("{kind}s"));
    component.follows = quoted(&follows).iter().map(|e| full(e)).collect();
    component.sends = sent(&sends);
}

/// What a scenario's list of a handler's sends names: each quoted message,
/// and the delete, quoted or in words.
fn sent(sends: &str) -> Vec<String> {
    let mut sent: Vec<String> = quoted(sends).iter().map(|s| full(s)).collect();
    if sends.ends_with(" and a delete") {
        sent.push(crate::spec::protos::DELETE.to_string());
    }
    sent
}

/// The component declared last sends what `sends` lists (and, said `only`,
/// nothing else: the step adds only it).
#[given(
    regex = r#"^its sends lists ("[^"]+"(?: only| and a delete| and the delete "[^"]+"| and "[^"]+")?)$"#
)]
fn its_sends(w: &mut Generator, sends: String) {
    let name = w.last();
    w.component_named(&name).sends.extend(sent(&sends));
}

/// C-1043: beside `sends`, a fact that no aggregate here takes and that names
/// no event. The fact goes first: the resolver stops at the first fault, so
/// one it found in the fact would hide the other.
#[given(
    regex = r#"^its sends lists "([^"]+)", and "([^"]+)", a fact that any aggregate may take and that none here does$"#
)]
fn its_sends_with_shared(w: &mut Generator, sends: String, fact: String) {
    w.untaken(&fact).fact = true;
    let name = w.last();
    let component = w.component_named(&name);
    component.sends = vec![full(&fact), full(&sends)];
}

/// C-0716: beside a command and the delete, a fact that any aggregate may take.
#[given(
    regex = r#"^its sends lists "([^"]+)", the delete "([^"]+)", and "([^"]+)", a fact that any aggregate may take$"#
)]
fn its_sends_and_shared(w: &mut Generator, command: String, delete: String, fact: String) {
    w.untaken(&fact).fact = true;
    let name = w.last();
    w.component_named(&name).sends = vec![full(&command), full(&delete), full(&fact)];
}

#[given(
    regex = r#"^"([^"]+)" is declared in a file that is generated elsewhere, and nothing in the descriptor set emits it$"#
)]
fn declared_elsewhere(w: &mut Generator, event: String) {
    let event = full(&event);
    w.protos.elsewhere.insert(package_of(&event).to_string());
    w.unemitted.push(event);
}

#[given(
    regex = r#"^"([^"]+)" is among the messages that are generated, and no command or fact emits it$"#
)]
fn nothing_emits(w: &mut Generator, event: String) {
    w.unemitted.push(full(&event));
}

/// The kinds' rows of C-0716 that follow an event.
#[given(regex = r#"^a (projector|reactor) component "([\w-]+)" that follows "([^"]+)"(.*)$"#)]
fn component_following(w: &mut Generator, kind: String, name: String, event: String, says: String) {
    let component = w.component(&name, &kind.to_uppercase(), "shipping");
    component.follows = vec![full(&event)];
    component.idempotent = says.contains("declared idempotent");
    let named = quoted(&says);
    component.sends = (named.first().map(|sends| full(sends)).into_iter()).collect();
    component.keeps = (named.get(1).map(|state| full(state)).into_iter()).collect();
}

// ---- events that commute

/// An event declaring that it commutes with another of its aggregate, which
/// declares nothing of the kind (C-1035).
#[given(
    regex = r#"^the event "([^"]+)" declaring it commutes with "([^"]+)", which declares nothing of the kind$"#
)]
fn commuting(w: &mut Generator, event: String, other: String) {
    let component = w.last();
    w.emits(&component, &other);
    declares_commuting(w, event, other);
}

#[given(regex = r#"^the event "([^"]+)" declares it commutes with "([^"]+)"$"#)]
fn declares_commuting(w: &mut Generator, event: String, other: String) {
    let commutes = &mut w.protos.message(&full(&event)).commutes_with;
    commutes.push(full(&other));
}

// ---- parts of a declaration misspelled, misplaced or the author's own

/// C-2284: a word misspelled in a policy, a command or an event. The rest of
/// the declaration stands.
#[given(
    regex = r#"^the (policy|command|event) "([^"]+)", whose nested message "(\w+)" is meant as "\w+"$"#
)]
fn misspelled(w: &mut Generator, kind: String, name: String, word: String) {
    match kind.as_str() {
        "policy" => {
            w.component(&name, "POLICY", "policies");
        }
        "command" => {
            w.aggregate("OrderAggregate", "order");
            w.input(&name, "OrderAggregate");
        }
        _ => {
            w.aggregate("OrderAggregate", "order");
            w.emits("OrderAggregate", &name);
        }
    }
    let named = w.named(&name);
    w.protos.message(&named).nested.push(word);
}

#[given(regex = r#"^"([^"]+)" has a field "(\w+)" whose type is its nested message "(\w+)"$"#)]
fn nested_field(w: &mut Generator, message: String, field: String, nested: String) {
    let message = w.protos.message(&full(&message));
    message.nested.push(nested.clone());
    message.fields.push(Field {
        name: field,
        ty: nested,
        number: 1,
        ..Field::default()
    });
}

/// The rows of C-2286: a declaration by its marker's full name, with a part
/// it cannot have, or one that names what it does not take.
#[given(regex = r#"^a (policy|projector|reactor) "([^"]+)" that has a Keeps$"#)]
fn keeping(w: &mut Generator, kind: String, name: String) {
    w.declare(&name, &name, &kind.to_uppercase()).keeps = vec!["order.OrderRow".to_string()];
}

#[given(regex = r#"^an aggregate "([^"]+)" whose Takes names the event "([^"]+)"$"#)]
fn taking_an_event(w: &mut Generator, marker: String, event: String) {
    let component = w.declare(&marker, &marker, "AGGREGATE");
    component.aggregate = Some(package_of(&marker).to_string());
    component.takes = vec![event];
}

#[given(regex = r#"^an aggregate "([^"]+)" that takes "([^"]+)", which "([^"]+)" takes$"#)]
fn taking_anothers(w: &mut Generator, marker: String, command: String, first: String) {
    for marker in [first, marker] {
        let name = marker.rsplit_once('.').expect("a full name").1;
        let aggregate = component_name_of(name);
        w.declare(&marker, &marker, "AGGREGATE").aggregate = Some(aggregate);
        w.input(&command, &marker);
    }
}

#[given(regex = r#"^an aggregate "([^"]+)" whose Keeps names "([^"]+)", and "([^"]+)" besides$"#)]
fn keeping_two(w: &mut Generator, marker: String, first: String, second: String) {
    let component = w.declare(&marker, &marker, "AGGREGATE");
    component.aggregate = Some(package_of(&marker).to_string());
    component.keeps = vec![first, second];
}

/// The aggregate `marker`, saying that it records `events` for the fact named
/// `fact`.
fn declaring(w: &mut Generator, marker: &str, fact: &str, events: Vec<String>) {
    let component = w.declare(marker, marker, "AGGREGATE");
    (component.aggregate).get_or_insert_with(|| package_of(marker).to_string());
    component.fact_events.push((fact.to_string(), events));
}

/// `fact`, taken by the component `name`, and by any that says so.
fn takes_shared(w: &mut Generator, name: &str, fact: &str) {
    w.input(fact, name).fact = true;
}

#[given(
    regex = r#"^an aggregate "([^"]+)" that declares events for a fact "(\w+)", and takes none of that name$"#
)]
fn declaring_untaken(w: &mut Generator, marker: String, fact: String) {
    let event = format!("{}.OrderCancelled", package_of(&marker));
    declaring(w, &marker, &fact, vec![event]);
}

#[given(
    regex = r#"^an aggregate "([^"]+)" that declares events for "([^"]+)", a fact of its own package$"#
)]
fn declaring_own(w: &mut Generator, marker: String, fact: String) {
    let event = format!("{}.PaymentRecorded", package_of(&marker));
    let name = fact.rsplit_once('.').expect("a full name").1;
    declaring(w, &marker, name, vec![event.clone()]);
    let input = w.input(&fact, &marker);
    input.fact = true;
    input.emits = vec![event];
}

#[given(
    regex = r#"^an aggregate "([^"]+)" that takes "([^"]+)", a fact that any aggregate may take, and (says nothing of its events|says that it records no event for it)$"#
)]
fn taking_shared(w: &mut Generator, marker: String, fact: String, says: String) {
    w.declare(&marker, &marker, "AGGREGATE").aggregate = Some(package_of(&marker).to_string());
    takes_shared(w, &marker, &fact);
    if says.contains("records no event") {
        let name = fact.rsplit_once('.').expect("a full name").1;
        declaring(w, &marker, name, Vec::new());
    }
}

/// C-2453: `order`, with a command of its own that emits OrderPlaced, and
/// `payment`.
#[given(
    regex = r#"^aggregates "(\w+)" and "(\w+)", which each take "([^"]+)", a fact that any aggregate may take$"#
)]
fn both_taking(w: &mut Generator, first: String, second: String, fact: String) {
    for aggregate in [first, second] {
        w.aggregate(&aggregate, &aggregate);
        takes_shared(w, &aggregate, &fact);
    }
    w.input("order.PlaceOrder", "order").emits = vec!["order.OrderPlaced".to_string()];
}

#[given(
    regex = r#"^"(\w+)" declares "([^"]+)" for it, which no command or fact of its own emits, and "(\w+)" declares "([^"]+)"$"#
)]
fn both_declaring(w: &mut Generator, first: String, one: String, second: String, other: String) {
    for (aggregate, event) in [(first, one), (second, other)] {
        let component = w.component_named(&aggregate);
        let taken = component.takes[0].clone();
        let fact = taken.rsplit_once('.').expect("a full name").1.to_string();
        component.fact_events.push((fact, vec![event]));
    }
}

#[given(
    regex = r#"^it takes "([^"]+)", a fact that any aggregate may take, and declares "([^"]+)" for it$"#
)]
fn it_takes_shared(w: &mut Generator, fact: String, event: String) {
    let component = w.last();
    takes_shared(w, &component, &fact);
    let name = fact.rsplit_once('.').expect("a full name").1.to_string();
    let declared = &mut w.component_named(&component).fact_events;
    declared.push((name, vec![event]));
}

#[given(regex = r#"^the business binary is built as version "([^"]+)"$"#)]
fn built_as(w: &mut Generator, version: String) {
    w.version = Some(version);
}
