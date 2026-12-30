//! Whens and thens on the Rust the generator writes for the handlers: the
//! interfaces (one trait per component, in the domain layer) and the
//! adapters (each handler's attribute and signature), read as syntax. The
//! scenarios say "the handler interfaces are generated"; the Rust is the
//! one language bound here (Python's are the Python generator's).

use cucumber::{given, then, when};

use crate::spec::declarations::quoted;
use crate::spec::protos::{full, package_of};
use crate::spec::world::Generator;

/// Tokens as text without spacing.
fn text(tokens: impl quote::ToTokens) -> String {
    tokens.to_token_stream().to_string().replace(' ', "")
}

/// `Name` of a full or scenario name (`order.OrderPlaced`).
fn short(name: &str) -> &str {
    name.rsplit_once('.').map_or(name, |(_, last)| last)
}

/// `RecordFundsHeld` as `record_funds_held`.
fn snake(name: &str) -> String {
    let mut out = String::new();
    for (i, c) in name.chars().enumerate() {
        if c.is_ascii_uppercase() && i > 0 {
            out.push('_');
        }
        out.push(c.to_ascii_lowercase());
    }
    out
}

/// The domain layer of every package, as one file.
fn domain(w: &mut Generator) -> syn::File {
    let source = w.interfaces().domain.clone();
    syn::parse_file(&source).unwrap_or_else(|e| panic!("{e}:\n{source}"))
}

/// The interface of the component whose marker is `name`: its trait.
fn interface(file: &syn::File, name: &str) -> syn::ItemTrait {
    file.items
        .iter()
        .find_map(|item| match item {
            syn::Item::Trait(t) if t.ident == name => Some(t.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no trait {name}"))
}

/// The methods of a trait.
fn trait_methods(t: &syn::ItemTrait) -> Vec<&syn::TraitItemFn> {
    t.items
        .iter()
        .filter_map(|i| match i {
            syn::TraitItem::Fn(f) => Some(f),
            _ => None,
        })
        .collect()
}

/// The variants of the enum `name`, by name.
fn variants(file: &syn::File, name: &str) -> Vec<String> {
    file.items
        .iter()
        .find_map(|item| match item {
            syn::Item::Enum(e) if e.ident == name => {
                Some(e.variants.iter().map(|v| v.ident.to_string()).collect())
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no enum {name}"))
}

/// Whether the trait `name` has the functions that messages are built by.
fn is_builders(name: &str) -> bool {
    name.ends_with("Outputs") || name.ends_with("Compensations")
}

/// The method `name` of any trait of the domain layer.
fn handler(file: &syn::File, name: &str) -> syn::TraitItemFn {
    file.items
        .iter()
        .filter_map(|item| match item {
            // What sends a message is named after it, too.
            syn::Item::Trait(t) if !is_builders(&t.ident.to_string()) => Some(t),
            _ => None,
        })
        .flat_map(trait_methods)
        .find(|f| f.sig.ident == name)
        .cloned()
        .unwrap_or_else(|| panic!("no handler {name}"))
}

/// The items of the generated module `adapters`, with those of each
/// package's module in it (the adapters over layers at several paths).
fn adapter_items(w: &mut Generator) -> Vec<syn::Item> {
    let source = w.interfaces().adapters.clone();
    let file = syn::parse_file(&source).unwrap_or_else(|e| panic!("{e}:\n{source}"));
    let items = file
        .items
        .into_iter()
        .find_map(|item| match item {
            syn::Item::Mod(m) if m.ident == "adapters" => m.content.map(|(_, items)| items),
            _ => None,
        })
        .expect("the adapters module");
    items
        .into_iter()
        .flat_map(|item| match item {
            syn::Item::Mod(m) => m.content.map(|(_, items)| items).unwrap_or_default(),
            other => vec![other],
        })
        .collect()
}

/// The adapter method that handles `message`, with the attribute the spec
/// names its kind by and its route: the generated `Routed` routes a command
/// `on_command` (the spec's `#[handles_cmd]`) and a fact `on_fact` (its
/// `#[handles_fact]`), to the adapter's inherent method of the message's
/// snake name.
fn adapter_handler(w: &mut Generator, message: &str) -> (syn::ImplItemFn, String, String) {
    let items = adapter_items(w);
    let method = snake(message);
    let routed = items.iter().find_map(|item| match item {
        syn::Item::Impl(imp)
            if imp
                .trait_
                .as_ref()
                .is_some_and(|(path, _)| text(path).ends_with("markup::Routed")) =>
        {
            let route = route_of(&text(imp), message)?;
            Some((text(&imp.self_ty), route))
        }
        _ => None,
    });
    let Some((ty, (kind, route))) = routed else {
        panic!("no handler of {message} in the adapters");
    };
    let f = items
        .into_iter()
        .find_map(|item| match item {
            syn::Item::Impl(imp) if imp.trait_.is_none() && text(&imp.self_ty) == ty => {
                imp.items.into_iter().find_map(|f| match f {
                    syn::ImplItem::Fn(f) if f.sig.ident == method => Some(f),
                    _ => None,
                })
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no method {method} of {ty}"));
    (f, kind, route)
}

/// The route of `message` (its short name) in a `Routed` impl's text: the
/// attribute its kind names (`handles_cmd` for `on_command`, `handles_fact`
/// for `on_fact`) and the route, up to the next.
fn route_of(routed: &str, message: &str) -> Option<(String, String)> {
    [("on_command", "handles_cmd"), ("on_fact", "handles_fact")]
        .into_iter()
        .find_map(|(call, kind)| {
            let opening = format!(".{call}(\"");
            routed.match_indices(&opening).find_map(|(at, _)| {
                let rest = &routed[at + opening.len()..];
                let name = &rest[..rest.find('"')?];
                (short(name) == message).then(|| {
                    let end = rest.find(".on_").unwrap_or(rest.len());
                    (kind.to_string(), rest[..end].to_string())
                })
            })
        })
}

#[when("the handler interfaces are generated")]
fn interfaces_generated(w: &mut Generator) {
    w.generate_interfaces();
}

// ---- C-0861, C-1042, C-1078, C-2142: the policy's one refusal callback

/// The policy `name`'s interface, and its refusal callbacks.
fn callbacks(w: &mut Generator, name: &str) -> Vec<syn::TraitItemFn> {
    let marker = w.named(name);
    let file = domain(w);
    let t = interface(&file, short(&marker));
    trait_methods(&t)
        .into_iter()
        .filter(|f| f.sig.ident == "refused")
        .cloned()
        .collect()
}

/// The argument types of a method, after its receiver.
fn parameters(f: &syn::TraitItemFn) -> Vec<(String, String)> {
    arguments(&f.sig)
}

#[then(
    regex = r#"^"([\w-]+)" must implement one refusal callback taking the refused command and what came back$"#
)]
fn one_callback(w: &mut Generator, policy: String) {
    let found = callbacks(w, &policy);
    let [callback] = found.as_slice() else {
        panic!("{} refusal callbacks, not one", found.len());
    };
    let names: Vec<String> = parameters(callback).into_iter().map(|(n, _)| n).collect();
    assert_eq!(&names[..2], ["command", "refusal"], "{names:?}");
}

#[then(regex = r#"^the refused command is a choice of exactly "([^"]+)"$"#)]
fn refused_command_choice(w: &mut Generator, command: String) {
    let policy = w.last_component.clone().expect("a policy");
    let callback = callbacks(w, &policy).remove(0);
    let (_, choice) = parameters(&callback)[0].clone();
    assert_eq!(variants(&domain(w), &choice), [short(&command)]);
}

/// The policy's interface has no refusal callback: its commands declare no
/// refusal (C-0861).
#[then(regex = r#"^"([\w-]+)" is generated without a refusal callback$"#)]
fn no_callback(w: &mut Generator, policy: String) {
    assert!(callbacks(w, &policy).is_empty());
}

/// What came back, as the scenario names it: each refusal, in the order of the
/// choice's variants.
#[then(regex = r#"^what came back is a choice of exactly (.+)$"#)]
fn came_back_choice(w: &mut Generator, choices: String) {
    let policy = w.last();
    let callback = callbacks(w, &policy).remove(0);
    let (_, choice) = parameters(&callback)[1].clone();
    let choices = quoted(&choices);
    let wanted: Vec<&str> = choices.iter().map(|refusal| short(refusal)).collect();
    assert_eq!(variants(&domain(w), &choice), wanted);
}

/// The callback of the handler declared last returns its compensation, by
/// value: the one fact, which names no target, or nothing; or a `Bug`:
/// nothing says "not mine".
#[then(regex = r#"^the callback answers (.+), or a Bug, and cannot decline$"#)]
#[then(regex = r#"^its refusal callback returns (.+), or a Bug, and names no target$"#)]
fn callback_answers(w: &mut Generator, compensation: String) {
    let handler = w.last();
    let callback = callbacks(w, &handler).remove(0);
    let returned = text(&callback.sig.output);
    // A reactor's answers a future of the same.
    let answered = (returned.strip_prefix("->implstd::future::Future<Output="))
        .and_then(|future| future.strip_suffix(">+Send"))
        .or(returned.strip_prefix("->"));
    let wanted = match quoted(&compensation).as_slice() {
        [] => "Result<(),Bug>".to_string(),
        [fact] => {
            // Named at its package's layer, which is not the interface's.
            let layer = package_of(&full(fact)).replace('.', "_");
            format!(
                "Result<Option<crate::domain::{layer}::{}>,Bug>",
                short(fact)
            )
        }
        several => panic!("one fact or nothing, not {several:?}"),
    };
    assert_eq!(answered, Some(wanted.as_str()), "{returned}");
}

/// `sig`, a method of `policy`'s interface, returns the policy's `Outputs`,
/// which take exactly `wanted`, by short name.
fn returns_exactly(w: &mut Generator, policy: &str, sig: &syn::Signature, wanted: &[String]) {
    let marker = w.named(policy);
    assert_eq!(
        text(&sig.output),
        format!("->Result<Outputs<{}Sends>,Bug>", short(&marker))
    );
    let mut wanted = wanted.to_vec();
    wanted.sort();
    assert_eq!(sends(w, short(&marker)), wanted);
}

// ---- C-0794: a policy sends each output in the arm its destination declares

/// What a scenario's list of outputs names, by short name: each quoted
/// message, and a delete.
fn sendable(outputs: &str) -> Vec<String> {
    let delete = outputs
        .contains("a delete")
        .then_some("DeleteStreamRequest");
    (quoted(outputs).iter())
        .map(|name| short(name).to_string())
        .chain(delete.map(str::to_string))
        .collect()
}

/// What the policy whose marker is `name` may send: each `C` of the domain
/// layer's `impl Sends<C> for <Policy>Sends`, its marker, by short name,
/// but `Unsendable`, which every policy sends so that one output is held
/// by the bound.
pub(crate) fn sends(w: &mut Generator, name: &str) -> Vec<String> {
    marked(w, &format!("{name}Sends"))
}

/// Each `C` of the domain layer's `impl Sends<C> for <marker>`, by its last
/// path segment, but `Unsendable`.
fn marked(w: &mut Generator, marker: &str) -> Vec<String> {
    let mut sent: Vec<String> = domain(w)
        .items
        .into_iter()
        .filter_map(|item| match item {
            syn::Item::Impl(i) if text(&i.self_ty) == marker => {
                let (path, _) = i.trait_?;
                let last = path.segments.last()?;
                (last.ident == "Sends").then(|| {
                    let ty = text(&last.arguments);
                    let ty = ty.trim_start_matches('<').trim_end_matches('>');
                    let ty = ty.rsplit_once("::").map_or(ty, |(_, last)| last);
                    short(ty).to_string()
                })
            }
            _ => None,
        })
        .filter(|ty| ty != "Unsendable")
        .collect();
    sent.sort();
    sent
}

/// The reaction of `policy` to `event`.
fn reaction(w: &mut Generator, policy: &str, event: &str) -> syn::Signature {
    let marker = w.named(policy);
    let t = interface(&domain(w), short(&marker));
    let found = (trait_methods(&t).into_iter())
        .find(|f| f.sig.ident == snake(short(event)))
        .expect("the reaction");
    found.sig.clone()
}

/// The reaction answers its `Outputs` (the owner's ruling "R9 generated
/// API"), which take `output` only where the policy sends it.
#[then(regex = r#"^the reaction of "([\w-]+)" to "([^"]+)" may return "([^"]+)"$"#)]
fn reaction_may_return(w: &mut Generator, policy: String, event: String, output: String) {
    let sig = reaction(w, &policy, &event);
    returns_exactly(w, &policy, &sig, &[short(&output).to_string()]);
}

/// A delete names its stream by the aggregate of the root it is given.
#[then(
    regex = r#"^the reaction of "([\w-]+)" returns a list of a choice of exactly ((?:"[^"]+"| and )+(?:a delete)?)(?:, whose stream is named by its aggregate and a root)?$"#
)]
fn reaction_returns(w: &mut Generator, policy: String, choice: String) {
    let event = w.component_named(&policy).follows[0].clone();
    let sig = reaction(w, &policy, &event);
    returns_exactly(w, &policy, &sig, &sendable(&choice));
}

// ---- C-1044: a reaction returns only what its policy sends

/// `Outputs` take only a type the policy `Sends`: with no `Sends<output>`,
/// a reaction sending it does not compile.
#[then(regex = r#"^a reaction returning (.+?),? does not compile$"#)]
fn reaction_returning_does_not_compile(w: &mut Generator, outputs: String) {
    let policy = w.last();
    let marker = w.named(&policy);
    let sent = sends(w, short(&marker));
    for output in sendable(&outputs) {
        assert!(!sent.contains(&output), "{sent:?}");
    }
}

/// The arm an output travels in is its type's: its generated `Sendable`
/// says whether it is a fact, which `Outputs` reads for every output.
#[then(
    regex = r#"^the generated code of "([\w-]+)" sends "([^"]+)" in the Output's (command|fact) arm$"#
)]
fn sends_in_arm(w: &mut Generator, policy: String, output: String, arm: String) {
    let marker = w.named(&policy);
    assert!(sends(w, short(&marker)).contains(&short(&output).to_string()));
    let file = domain(w);
    let fact = file
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Impl(i)
                if text(&i.self_ty) == short(&output)
                    && i.trait_
                        .as_ref()
                        .is_some_and(|(p, _)| text(p).ends_with("Sendable")) =>
            {
                (i.items.iter())
                    .map(text)
                    .find(|item| item.starts_with("constFACT"))
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no Sendable for {output}"));
    assert_eq!(fact, format!("constFACT:bool={};", arm == "fact"));
}

// ---- C-0797, C-0876: a handler returns a list of its message's emits

/// The return type of the interface's handler of `message`, and what its
/// emits enum offers: a list (`Each`) or one of exactly its Emits, or none.
fn answers(w: &mut Generator, message: &str) -> String {
    let file = domain(w);
    let returns = text(&handler(&file, &snake(message)).sig.output);
    let emits = format!("{message}Emits");
    let declared = w.last_input.clone().expect("an input");
    let declared = w.untaken(&declared).emits.clone();
    let mut wanted: Vec<String> = declared.iter().map(|e| short(e).to_string()).collect();
    // A list, its end and a command's continuation, each of the same.
    wanted.push("Each".to_string());
    let mut offered = variants(&file, &emits);
    offered.retain(|variant| variant != "Then" && variant != "AndEnd");
    assert_eq!(offered, wanted);
    let source = w.interfaces().domain.replace([' ', '\n'], "");
    assert!(source.contains(&format!("Each(Vec<{emits}")), "{emits}");
    let none = format!("pubfnnone()->Self{{{message}Emits::Each(Vec::new())}}");
    assert!(source.contains(&none), "{none}");
    w.handler = Some(message.to_string());
    returns
}

#[then(
    regex = r#"^the (\w+) handler returns a list of the events that its emits lists, which may be empty$"#
)]
fn returns_a_list(w: &mut Generator, message: String) {
    let returns = answers(w, &message);
    let wanted = format!("->Result<{message}Emits");
    assert!(returns.starts_with(&wanted), "{returns}");
}

/// A fact's handler fails with a `Bug` alone: no refusal is among its
/// answers.
#[then(
    regex = r#"^the (\w+) handler returns a list of the events that its emits lists, or fails$"#
)]
fn returns_a_list_or_fails(w: &mut Generator, message: String) {
    let returns = answers(w, &message);
    assert_eq!(returns, format!("->Result<{message}Emits,Bug>"));
}

/// Neither the emits enum nor the handler's failure has a place for `other`.
#[then(
    regex = r#"^one that answers with (?:the refusal )?"([^"]+)"(?:, another event of (?:the component|"\w+"),)? does not compile$"#
)]
fn answer_does_not_compile(w: &mut Generator, other: String) {
    let message = w.handler.clone().expect("the handler's input");
    let file = domain(w);
    let answer = (w.answer.clone()).unwrap_or_else(|| format!("{message}Emits"));
    let emits = variants(&file, &answer);
    assert!(!emits.contains(&short(&other).to_string()), "{emits:?}");
    let returns = text(&handler(&file, &snake(&message)).sig.output);
    assert!(!returns.contains(short(&other)), "{returns}");
}

/// C-2453: the answer of `aggregate` to a fact that any aggregate may take is
/// its own type, of the one event that it declares.
#[then(
    regex = r#"^the (\w+) handler of "(\w+)" returns a list of (\w+) events, which may be empty$"#
)]
fn returns_a_list_of(w: &mut Generator, message: String, aggregate: String, event: String) {
    let marker = w.named(&aggregate);
    let file = domain(w);
    let answer = format!("{}{message}Emits", short(&marker));
    let handler = trait_methods(&interface(&file, short(&marker)))
        .into_iter()
        .find(|f| f.sig.ident == snake(&message))
        .expect("a handler of the fact")
        .clone();
    assert_eq!(text(&handler.sig.output), format!("->Result<{answer},Bug>"));
    let mut offered = variants(&file, &answer);
    offered.retain(|variant| variant != "AndEnd");
    assert_eq!(offered, [event, "Each".to_string()]);
    let source = w.interfaces().domain.replace([' ', '\n'], "");
    let none = format!("pubfnnone()->Self{{{answer}::Each(Vec::new())}}");
    assert!(source.contains(&none), "{none}");
    w.handler = Some(message);
    w.answer = Some(answer);
}

// ---- C-1047: a command's refuses, at its handler and at its callers

/// The names in `one of A and B`.
fn listed(names: &str) -> Vec<String> {
    names.split(" and ").map(str::to_string).collect()
}

/// The handler fails with the command's own choice, which has a place for each
/// of its refusals and for nothing else.
#[then(
    regex = r#"^the (\w+) handler returns either its events or one of (\w+ and \w+), and any other answer does not compile$"#
)]
fn returns_events_or_a_refusal(w: &mut Generator, message: String, refusals: String) {
    let file = domain(w);
    let returns = text(&handler(&file, &snake(&message)).sig.output);
    let wanted = format!("->Result<{message}Emits<Self>,Failed<{message}Refuses>>");
    assert_eq!(returns, wanted);
    assert_eq!(
        variants(&file, &format!("{message}Refuses")),
        listed(&refusals)
    );
}

/// What the client's call of `message` answers, by its `send`.
#[then(
    regex = r#"^the generated client answer for (\w+) is accepted, or refused with a choice of exactly (\w+ and \w+)$"#
)]
fn client_answer(w: &mut Generator, message: String, refusals: String) {
    let file = domain(w);
    let source = w.interfaces().domain.replace([' ', '\n'], "");
    let send = format!(",)->Result<{message}Answer,");
    assert!(source.contains(&send), "{send}");
    let answer = file.items.iter().find_map(|item| match item {
        syn::Item::Type(t) if t.ident == format!("{message}Answer") => Some(text(&t.ty)),
        _ => None,
    });
    let answer = answer.expect("the answer's type");
    let refused = format!(",{message}Refuses,>");
    let accepted = "::angzarr_embedded::Answer<::angzarr_embedded::Accepted<";
    assert!(
        answer.starts_with(accepted) && answer.ends_with(&refused),
        "{answer}"
    );
    assert_eq!(
        variants(&file, &format!("{message}Refuses")),
        listed(&refusals)
    );
}

// ---- C-1048: an AGGREGATE_HANDLES handler is handed the window

/// The argument types of a signature, after its receiver, by name.
fn arguments(sig: &syn::Signature) -> Vec<(String, String)> {
    (sig.inputs.iter())
        .filter_map(|input| match input {
            syn::FnArg::Typed(t) => Some((text(&t.pat), text(&t.ty))),
            syn::FnArg::Receiver(_) => None,
        })
        .collect()
}

/// The scenario's aggregate and its commands' short names, each with whether
/// it names AGGREGATE_HANDLES.
fn commands_by_mode(w: &mut Generator) -> (String, Vec<(String, bool)>) {
    let marker = w.named(&w.last());
    let commands = (w.protos.iter())
        .filter_map(|(name, message)| {
            let input = message.input.as_ref().filter(|input| !input.fact)?;
            let windowed = input.conflict.as_deref() == Some("AGGREGATE_HANDLES");
            Some((short(name).to_string(), windowed))
        })
        .collect();
    (short(&marker).to_string(), commands)
}

#[then(
    regex = r#"^the (\w+) handler takes the window of events after the command's expected sequence$"#
)]
fn takes_the_window(w: &mut Generator, message: String) {
    let (aggregate, _) = commands_by_mode(w);
    let file = domain(w);
    let window = ("window".to_string(), format!("Window<{aggregate}Event>"));
    let interface = handler(&file, &snake(&message));
    assert_eq!(
        arguments(&interface.sig).get(1),
        Some(&window),
        "{}",
        text(&interface.sig)
    );
    let (adapter, _, route) = adapter_handler(w, &message);
    assert!(route.contains("markup::windowed::<"), "{route}");
    let window = ("window".to_string(), "WindowOf<Self>".to_string());
    assert_eq!(
        arguments(&adapter.sig).get(1),
        Some(&window),
        "{}",
        text(&adapter.sig)
    );
}

/// Both the interface and the adapter answer a `Resolved`, which only the
/// window's `resolve` makes (angzarr-embedded's markup holds that).
#[then("it can answer only through the window's resolve")]
fn answers_through_resolve(w: &mut Generator) {
    let (_, commands) = commands_by_mode(w);
    let file = domain(w);
    for (message, _) in commands.iter().filter(|(_, windowed)| *windowed) {
        let interface = text(&handler(&file, &snake(message)).sig.output);
        assert!(interface.contains("Result<Resolved<"), "{interface}");
        let (adapter, _, _) = adapter_handler(w, message);
        let adapter = text(&adapter.sig.output);
        assert!(adapter.contains("Result<Resolved<Emit<Self>>"), "{adapter}");
    }
    assert!(text(&file).contains("markup::{Resolved,Window}"));
}

#[then("the handlers of commands naming another mode take no window")]
fn others_take_no_window(w: &mut Generator) {
    let (_, commands) = commands_by_mode(w);
    let file = domain(w);
    for (message, _) in commands.iter().filter(|(_, windowed)| !*windowed) {
        let interface = handler(&file, &snake(message));
        assert_eq!(
            arguments(&interface.sig).len(),
            2,
            "{}",
            text(&interface.sig)
        );
        assert!(!text(&interface.sig.output).contains("Resolved"));
        let (adapter, _, _) = adapter_handler(w, message);
        assert_eq!(arguments(&adapter.sig).len(), 2, "{}", text(&adapter.sig));
    }
}

// ---- C-2141, C-2142: the functions a component must have, and needs not

/// A component of the outline, declared as its words say, its interface
/// generated.
#[given(
    regex = r#"^(.+), written in Rust, whose author wrote every function but the one for (?:.+)$"#
)]
fn component_written(w: &mut Generator, component: String) {
    let named = quoted(&component);
    let refusable = component.strip_suffix(", which can be refused");
    let component = refusable.unwrap_or(&component);
    let last_word = component.rsplit(' ').next().expect("a word").to_string();
    match component.split(' ').nth(1).expect("a kind") {
        "aggregate" => {
            w.aggregate("OrderAggregate", "order");
            let message = component.split(" takes the ").nth(1);
            let fact = message.is_some_and(|m| m.starts_with("fact"));
            let input = match message {
                Some(_) => last_word,
                None => "AddItem".to_string(),
            };
            let input = w.input(&format!("order.{input}"), "OrderAggregate");
            input.fact = fact;
            input.emits = vec!["order.ItemAdded".to_string()];
        }
        "projector" => {
            w.component(&named[0], "PROJECTOR", "projectors").follows =
                vec![format!("order.{last_word}")];
        }
        "policy" => {
            w.aggregate("InventoryAggregate", "inventory");
            let sent = format!("inventory.{last_word}");
            let input = w.input(&sent, "InventoryAggregate");
            input.fact = component.contains(" fact ");
            if refusable.is_some() {
                input.refuses = vec!["inventory.OutOfStock".to_string()];
            }
            let policy = w.component(&named[0], "POLICY", "policies");
            policy.follows = vec!["order.OrderPlaced".to_string()];
            policy.sends = vec![sent];
        }
        "reactor" => {
            w.aggregate("OrderAggregate", "order");
            let refused = component.contains(" whose command can be refused");
            if refused {
                w.aggregate("InventoryAggregate", "inventory");
                let input = w.input("inventory.ReserveStock", "InventoryAggregate");
                input.refuses = vec!["inventory.OutOfStock".to_string()];
            }
            let follows = match component.contains(" that follows ") {
                true => vec!["order.OrderPlaced", "order.OrderConfirmed"],
                false => vec!["order.OrderPlaced"],
            };
            let reactor = w.component(&named[0], "REACTOR", "shipping");
            reactor.follows = follows.into_iter().map(String::from).collect();
            if refused {
                reactor.sends = vec!["inventory.ReserveStock".to_string()];
            }
            reactor.idempotent = component.ends_with(" is declared idempotent");
        }
        other => panic!("no Rust is generated for a {other}"),
    }
}

#[given(regex = r#"^(.+), whose author wrote no function for (.+)$"#)]
fn component_without(w: &mut Generator, component: String, function: String) {
    component_written(w, component);
    w.unwritten = Some(function);
}

/// The author's own build compiles against the interface, whose methods with
/// no default body are the ones it must write.
#[when(regex = r#"^its author builds it$"#)]
fn author_builds(w: &mut Generator) {
    w.generate_interfaces();
}

/// The method that answers `missing`, as the outline names it.
fn method_of(missing: &str) -> String {
    match missing {
        "a refused command" => "refused".to_string(),
        "whether its act was already done" => "order_placed_verdict".to_string(),
        act if act.starts_with("whether its act for ") => match act.split(' ').nth(4) {
            _ if act.contains(" a refused command ") => "refused_verdict".to_string(),
            _ if act.contains(" a delete ") => "stream_deleted_verdict".to_string(),
            _ if act.contains(" an end ") => "stream_ended_verdict".to_string(),
            event => format!("{}_verdict", snake(event.expect("an event"))),
        },
        fold if fold.starts_with("bringing its state up to date by ") => {
            format!(
                "apply_{}",
                snake(fold.rsplit(' ').next().expect("an event"))
            )
        }
        message => snake(message),
    }
}

/// The interface requires a method of its own for `missing`: rustc refuses
/// an implementation without it, naming the type and the method.
#[then(regex = r#"^that fails, naming the component and (.+)$"#)]
fn build_fails(w: &mut Generator, missing: String) {
    let marker = w.named(&w.last());
    let t = interface(&domain(w), short(&marker));
    let wanted = method_of(&missing);
    let methods = trait_methods(&t);
    let found = (methods.iter())
        .find(|f| f.sig.ident == wanted)
        .unwrap_or_else(|| panic!("no method {wanted}"));
    assert!(found.default.is_none(), "{wanted} is not required");
}

/// The author's build passes without the function: the interface has no method
/// for it, or, where there is something to answer, one with a default.
#[then("it builds")]
fn it_builds(w: &mut Generator) {
    let unwritten = method_of(w.unwritten.as_ref().expect("a function"));
    let marker = w.named(&w.last());
    let interface = interface(&domain(w), short(&marker));
    let methods = trait_methods(&interface);
    let method = methods.iter().find(|method| method.sig.ident == unwritten);
    let defaults = ["stream_deleted_verdict", "stream_ended_verdict"];
    let expected = defaults.contains(&&*unwritten).then_some(true);
    assert_eq!(method.map(|method| method.default.is_some()), expected);
}
