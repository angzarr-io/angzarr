//! Whens and thens on the Rust the generator writes for the handlers: the
//! interfaces (one trait per component, in the domain layer) and the
//! adapters (each handler's attribute and signature), read as syntax. The
//! scenarios say "the handler interfaces are generated"; the Rust is the
//! one language bound here (Python's are the Python generator's).

use cucumber::{then, when};

use crate::spec::protos::full;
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

/// The stem of the names generated for the component anchored on `name`
/// (Scheme A): a state less its `State` (`OrderState` as `Order`), any
/// other anchor as it is.
pub(crate) fn stem(name: &str) -> &str {
    match name.strip_suffix("State") {
        Some(stem) if !stem.is_empty() => stem,
        _ => name,
    }
}

/// The interface of the component anchored on `name`: its trait, named
/// its stem.
fn interface(file: &syn::File, name: &str) -> syn::ItemTrait {
    let trait_name = stem(name);
    file.items
        .iter()
        .find_map(|item| match item {
            syn::Item::Trait(t) if t.ident == trait_name => Some(t.clone()),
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

/// The method `name` of any trait of the domain layer.
fn handler(file: &syn::File, name: &str) -> syn::TraitItemFn {
    file.items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Trait(t) => Some(t),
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

/// The inherent impl of the component `name`'s adapter, over its
/// implementation `I`, in the adapters.
fn adapter(w: &mut Generator, name: &str) -> syn::ItemImpl {
    let ty = format!("{}<I>", stem(name));
    adapter_items(w)
        .into_iter()
        .find_map(|item| match item {
            syn::Item::Impl(i) if i.trait_.is_none() && text(&i.self_ty) == ty => Some(i),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no adapter of {name}"))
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

#[when(
    regex = r#"^(?:the handler interfaces are generated(?: again)?|angzarr-cli scaffolds the component)$"#
)]
fn interfaces_generated(w: &mut Generator) {
    w.generate_interfaces();
}

#[when(
    regex = r#"^"([^"]+)"'s option is changed to \((command|fact)\) with the same component and emits$"#
)]
fn option_changed(w: &mut Generator, message: String, option: String) {
    w.protos
        .message(&full(&message))
        .input
        .as_mut()
        .expect("an input")
        .fact = option == "fact";
}

// ---- C-0612, C-0861: the policy's one refusal callback

/// The policy `name`'s interface, and its refusal callbacks.
fn callbacks(w: &mut Generator, name: &str) -> Vec<syn::TraitItemFn> {
    let anchor = w.named(name);
    let file = domain(w);
    let t = interface(&file, short(&anchor));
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
    regex = r#"^"([\w-]+)" must implement one refusal callback taking the refused command and the refusal$"#
)]
fn one_callback(w: &mut Generator, policy: String) {
    let found = callbacks(w, &policy);
    let [callback] = found.as_slice() else {
        panic!("{} refusal callbacks, not one", found.len());
    };
    let names: Vec<String> = parameters(callback).into_iter().map(|(n, _)| n).collect();
    assert_eq!(&names[..2], ["command", "refusal"], "{names:?}");
}

#[then(regex = r#"^the refusal is a choice of exactly "([^"]+)" and "([^"]+)"$"#)]
fn refusal_choice(w: &mut Generator, first: String, second: String) {
    let policy = w.last_component.clone().expect("a policy");
    let callback = callbacks(w, &policy).remove(0);
    let (_, choice) = parameters(&callback)[1].clone();
    let mut arms = variants(&domain(w), &choice);
    arms.sort();
    let mut wanted = vec![short(&first).to_string(), short(&second).to_string()];
    wanted.sort();
    assert_eq!(arms, wanted);
}

#[then(regex = r#"^the refused command is a choice of exactly "([^"]+)"$"#)]
fn refused_command_choice(w: &mut Generator, command: String) {
    let policy = w.last_component.clone().expect("a policy");
    let callback = callbacks(w, &policy).remove(0);
    let (_, choice) = parameters(&callback)[0].clone();
    assert_eq!(variants(&domain(w), &choice), [short(&command)]);
}

/// The callback answers its `Outputs` over the policy's refusal marker
/// (decision 14.140): a list of a choice of exactly what its sends lists,
/// to any aggregate, or a Bug; never an `Option`, so it cannot decline.
#[then(
    regex = r#"^the callback answers a list of a choice of exactly its sends types, or a Bug, and cannot decline the refusal$"#
)]
fn answers_its_sends(w: &mut Generator) {
    let policy = w.last_component.clone().expect("a policy");
    let anchor = w.named(&policy);
    let callback = callbacks(w, &policy).remove(0);
    assert_eq!(
        text(&callback.sig.output),
        format!(
            "->Result<Outputs<{}RefusalSends>,Bug>",
            stem(short(&anchor))
        )
    );
    let mut declared: Vec<String> = w
        .protos
        .message(&anchor)
        .component
        .as_ref()
        .map(|c| c.sends.iter().map(|s| short(s).to_string()).collect())
        .unwrap_or_default();
    declared.sort();
    assert_eq!(refusal_sends(w, short(&anchor)), declared);
    cannot_decline(w);
}

/// C-1078: the refusal callback answers any of the policy's sends, its
/// source's fact included, which its reaction cannot.
#[then(
    regex = r#"^its refusal callback returns a list of a choice of exactly "([^"]+)" and "([^"]+)"$"#
)]
fn refusal_returns_exactly(w: &mut Generator, first: String, second: String) {
    let policy = w.last_component.clone().expect("a policy");
    let anchor = w.named(&policy);
    let mut wanted = vec![short(&first).to_string(), short(&second).to_string()];
    wanted.sort();
    assert_eq!(refusal_sends(w, short(&anchor)), wanted);
}

#[then("the callback cannot decline the refusal")]
fn cannot_decline(w: &mut Generator) {
    let policy = w.last_component.clone().expect("a policy");
    let callback = callbacks(w, &policy).remove(0);
    assert!(
        !text(&callback.sig.output).contains("Option"),
        "{}",
        text(&callback.sig.output)
    );
    // The adapter has the one callback, answering what the interface's
    // does, never an Option of it.
    let imp = adapter(w, short(&w.named(&policy)));
    let refused: Vec<&syn::ImplItemFn> = imp
        .items
        .iter()
        .filter_map(|i| match i {
            syn::ImplItem::Fn(f) if f.sig.ident == "refused" => Some(f),
            _ => None,
        })
        .collect();
    let [one] = refused.as_slice() else {
        panic!("{} refusal callbacks, not one", refused.len());
    };
    assert!(
        !text(&one.sig.output).contains("Option"),
        "{}",
        text(&one.sig.output)
    );
}

/// A process manager's interface: a handler for another aggregate's event
/// it names, and an applier for its own (C-1036, decision 14.118).
#[then(regex = r#"^"([\w-]+)" has a handler for "([^"]+)" and an applier for "([^"]+)"$"#)]
fn handler_and_applier(w: &mut Generator, name: String, handled: String, folded: String) {
    let anchor = w.named(&name);
    let file = domain(w);
    let interface = interface(&file, short(&anchor));
    let methods: Vec<String> = trait_methods(&interface)
        .iter()
        .map(|f| f.sig.ident.to_string())
        .collect();
    let handler = snake(short(&handled));
    let applier = format!("apply_{}", snake(short(&folded)));
    assert!(methods.contains(&handler), "no {handler} in {methods:?}");
    assert!(methods.contains(&applier), "no {applier} in {methods:?}");
    assert!(
        !methods.contains(&format!("apply_{handler}")),
        "{name} folds {handled}: {methods:?}"
    );
}

#[then(regex = r#"^"([\w-]+)" is generated with no refusal callback$"#)]
fn no_callback(w: &mut Generator, policy: String) {
    assert!(callbacks(w, &policy).is_empty());
    let imp = adapter(w, short(&w.named(&policy)));
    assert!(!text(&imp).contains("on_refused"));
}

// ---- C-0625, C-0745: a refusal is typed and refused under its status

#[then(regex = r#"^the (\w+) handler returns either its events or an? (\w+) refusal$"#)]
fn returns_events_or_refusal(w: &mut Generator, message: String, refusal: String) {
    let file = domain(w);
    let f = handler(&file, &snake(&message));
    let returns = text(&f.sig.output);
    assert!(returns.contains("Vec<"), "{returns}");
    assert!(
        returns.ends_with(&format!("Failed<{refusal}>>")),
        "{returns}"
    );
    let (_, _, args) = adapter_handler(w, &message);
    assert!(args.contains(&format!("refuses({refusal})")), "{args}");
}

/// The handler of the input declared last, its attribute and its signature.
fn last_handler(w: &mut Generator) -> (syn::ImplItemFn, String) {
    let message = short(&w.last_input.clone().expect("an input")).to_string();
    let (f, attribute, _) = adapter_handler(w, &message);
    (f, attribute)
}

/// How the generated adapter routes a handler, as a command or a fact
/// handler: by its attribute, `#[handles_cmd]` or `#[handles_fact]`
/// (decision 14.110).
#[then(regex = r#"^its handler (?:for "([^"]+)" )?is routed as an? (command|fact) handler$"#)]
fn routed_as(w: &mut Generator, _message: String, kind: String) {
    let (_, found) = last_handler(w);
    let attribute = match kind.as_str() {
        "command" => "handles_cmd",
        _ => "handles_fact",
    };
    assert_eq!(found, attribute);
}

#[then(regex = r#"^its generated signature returns (.+)$"#)]
fn signature_returns(w: &mut Generator, returns: String) {
    let (f, _) = last_handler(w);
    let actual = text(&f.sig.output)
        .trim_start_matches("->")
        .replace("::angzarr_embedded::markup::", "");
    let wanted = returns.replace(' ', "");
    match wanted.split_once("Refuses<..>") {
        // A command's failure is its typed refusals, or, naming none, the
        // `Failed<Unrefusable>` of a command that cannot refuse.
        Some((head, tail)) => {
            assert!(actual.starts_with(head), "{actual}");
            assert!(
                actual.contains("Refuses<") || actual.contains("Unrefusable"),
                "{actual}"
            );
            assert!(actual.ends_with(tail), "{actual}");
        }
        None => assert_eq!(actual, wanted),
    }
}

// ---- C-0794: a policy sends each output in the arm its destination declares

/// What the policy anchored on `name` may send: each `C` of the domain
/// layer's `impl Sends<C> for <Policy>Sends`, its marker, by short name,
/// but `Unsendable`, which every policy sends so that one output is held
/// by the bound.
pub(crate) fn sends(w: &mut Generator, name: &str) -> Vec<String> {
    let marker = format!("{}Sends", stem(name));
    marked(w, &marker)
}

/// What the policy anchored on `name`'s refusal callback may answer: each
/// `C` of `impl Sends<C> for <Policy>RefusalSends`, by short name.
fn refusal_sends(w: &mut Generator, name: &str) -> Vec<String> {
    let marker = format!("{}RefusalSends", stem(name));
    marked(w, &marker)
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

/// The reaction answers its `Outputs` (the owner's ruling "R9 generated
/// API"), which take `output` only where the policy sends it.
#[then(regex = r#"^the reaction of "([\w-]+)" to "([^"]+)" may return "([^"]+)"$"#)]
fn reaction_may_return(w: &mut Generator, policy: String, event: String, output: String) {
    let anchor = w.named(&policy);
    let file = domain(w);
    let t = interface(&file, short(&anchor));
    let reaction = trait_methods(&t)
        .into_iter()
        .find(|f| f.sig.ident == snake(short(&event)))
        .expect("the reaction")
        .clone();
    assert_eq!(
        text(&reaction.sig.output),
        format!("->Result<Outputs<{}Sends>,Bug>", stem(short(&anchor)))
    );
    let sent = sends(w, short(&anchor));
    assert!(sent.contains(&short(&output).to_string()), "{sent:?}");
}

// ---- C-1044: a reaction returns only what its policy sends

#[then(regex = r#"^the reaction of "([\w-]+)" returns a list of a choice of exactly "([^"]+)"$"#)]
fn reaction_returns_exactly(w: &mut Generator, policy: String, output: String) {
    let anchor = w.named(&policy);
    assert_eq!(sends(w, short(&anchor)), [short(&output)]);
}

/// `Outputs::send` and `send_to` take only a type the policy `Sends`:
/// with no `Sends<output>`, a reaction sending it does not compile.
#[then(regex = r#"^a reaction returning "([^"]+)" does not compile$"#)]
fn reaction_returning_does_not_compile(w: &mut Generator, output: String) {
    let policy = w.last_component.clone().expect("a policy");
    let anchor = w.named(&policy);
    let sent = sends(w, short(&anchor));
    assert!(!sent.contains(&short(&output).to_string()), "{sent:?}");
}

/// The arm an output travels in is its type's: its generated `Sendable`
/// says whether it is a fact, which `Outputs` reads for every output.
#[then(
    regex = r#"^the generated code of "([\w-]+)" sends "([^"]+)" in the Output's (command|fact) arm$"#
)]
fn sends_in_arm(w: &mut Generator, policy: String, output: String, arm: String) {
    let anchor = w.named(&policy);
    assert!(sends(w, short(&anchor)).contains(&short(&output).to_string()));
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
                Some(text(&i.items[0]))
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no Sendable for {output}"));
    assert_eq!(fact, format!("constFACT:bool={};", arm == "fact"));
}

// ---- C-0797: a handler returns a list of its component's events

/// The handler returns its input's emits enum (the owner's ruling "R9
/// generated API"): a list (`Each`) of the component's events, each a
/// variant, of no fixed cardinality.
#[then(regex = r#"^the (\w+) handler returns a list of the component's events$"#)]
fn returns_a_list(w: &mut Generator, message: String) {
    let file = domain(w);
    let f = handler(&file, &snake(&message));
    let returns = text(&f.sig.output);
    let emits = format!("{message}Emits");
    assert!(
        returns.starts_with(&format!("->Result<{emits}")),
        "{returns}"
    );
    assert!(variants(&file, &emits).contains(&"Each".to_string()));
    let source = w.interfaces().domain.replace([' ', '\n'], "");
    assert!(source.contains(&format!("Each(Vec<{emits}")), "{emits}");
    w.handler = Some(message);
}

/// Its emits enum's `none()` is the empty list.
#[then("it may return an empty list")]
fn may_be_empty(w: &mut Generator) {
    let message = w.handler.clone().expect("the handler's input");
    let source = w.interfaces().domain.replace([' ', '\n'], "");
    let wanted = format!("pubfnnone()->Self{{{message}Emits::Each(Vec::new())}}");
    assert!(source.contains(&wanted), "{wanted}");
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

/// The aggregate of the scenario and its commands' short names, each with
/// whether it names AGGREGATE_HANDLES.
fn commands_by_mode(w: &mut Generator) -> (String, Vec<(String, bool)>) {
    let anchor = w.last_component.clone().expect("an aggregate");
    let commands = (w.protos.messages.iter())
        .filter_map(|(name, message)| {
            let input = message.input.as_ref()?;
            let windowed = input.conflict.as_deref() == Some("AGGREGATE_HANDLES");
            (input.component == anchor && !input.fact).then(|| (short(name).to_string(), windowed))
        })
        .collect();
    (short(&anchor).to_string(), commands)
}

#[then(
    regex = r#"^the (\w+) handler takes the window of events after the command's expected sequence$"#
)]
fn takes_the_window(w: &mut Generator, message: String) {
    let (aggregate, _) = commands_by_mode(w);
    let file = domain(w);
    let window = (
        "window".to_string(),
        format!("Window<{}Event>", stem(&aggregate)),
    );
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
