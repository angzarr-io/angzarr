//! Each input's emits and `(root)` field as the scenario declares them,
//! and as the descriptor carries them (decisions 14.146, 14.150): an
//! aggregate's events are those it folds and those its inputs emit, and
//! a root field is copied by its number and kind; a root field the
//! generator cannot derive a root from fails generation.

use angzarr_codegen::{CodegenError, MarkupError};
use angzarr_proto::v1::RootKind;
use coded_diagnostic::Diagnostic as _;
use cucumber::{given, then};

use crate::generation::aggregate_arm_of;
use crate::protos::{Field, full};
use crate::world::Generator;

/// The component the scenario declared last.
fn last(w: &Generator) -> String {
    w.last_component.clone().expect("a component")
}

/// A command or fact of `component` emitting none, one or two events; an
/// event nothing folds is declared as a message only.
#[given(
    regex = r#"^a (command|fact) "([^"]+)" for "(\w+)" emitting (?:nothing|"([^"]+)"(?: and "([^"]+)")?)(?:, which nothing folds)?$"#
)]
fn input_emitting(
    w: &mut Generator,
    kind: String,
    input: String,
    component: String,
    first: String,
    second: String,
) {
    let events: Vec<String> = [first, second]
        .iter()
        .filter(|e| !e.is_empty())
        .map(|e| full(e))
        .collect();
    for event in &events {
        w.protos.message(event);
    }
    let declared = w.input(&input, &component);
    declared.fact = kind == "fact";
    declared.emits.extend(events);
}

/// An input of the component declared last, its `field` of `ty` marked
/// `(root)`.
fn rooted(w: &mut Generator, kind: &str, input: &str, field: Field) {
    let component = last(w);
    w.input(input, &component).fact = kind == "fact";
    if field.ty.starts_with("io.angzarr.v1.") {
        let types = "io/angzarr/v1/types.proto".to_string();
        if !w.protos.imports.contains(&types) {
            w.protos.imports.push(types);
        }
    }
    w.marked = Some((full(input), field.name.clone()));
    w.protos.message(&full(input)).fields.push(field);
}

#[given(
    regex = r#"^a (command|fact) "([^"]+)" whose (string|io\.angzarr\.v1\.UUID) field "(\w+)", number (\d+), is marked \(root\)$"#
)]
fn input_rooted(
    w: &mut Generator,
    kind: String,
    input: String,
    ty: String,
    name: String,
    number: u32,
) {
    let field = Field {
        name,
        ty,
        number,
        root: true,
        ..Field::default()
    };
    rooted(w, &kind, &input, field);
}

#[given(regex = r#"^a (command|fact) "([^"]+)" marking no root field$"#)]
fn input_unrooted(w: &mut Generator, kind: String, input: String) {
    let component = last(w);
    w.input(&input, &component).fact = kind == "fact";
    w.protos.message(&full(&input)).fields.push(Field {
        name: "note".to_string(),
        ty: "string".to_string(),
        number: 1,
        ..Field::default()
    });
}

/// A root field no root can be derived from: an int64, a repeated
/// string, a oneof member, or a mark on an event.
#[given(
    regex = r#"^an? (command|event) "([^"]+)" whose (int64|repeated string|string) field "(\w+)"(, a member of a oneof,)? is marked \(root\)$"#
)]
fn underivable(
    w: &mut Generator,
    kind: String,
    message: String,
    ty: String,
    name: String,
    oneof: String,
) {
    let field = Field {
        name: name.clone(),
        ty: ty.trim_start_matches("repeated ").to_string(),
        number: 1,
        repeated: ty.starts_with("repeated "),
        in_oneof: !oneof.is_empty(),
        root: true,
    };
    if kind == "event" {
        let component = w.named(&last(w));
        let event = w.protos.message(&full(&message));
        event.events.push((component, None));
        event.fields.push(field);
        w.marked = Some((full(&message), name));
        return;
    }
    rooted(w, "command", &message, field);
}

#[given(
    regex = r#"^a command "([^"]+)" whose fields "(\w+)" and "(\w+)" are both marked \(root\)$"#
)]
fn two_roots(w: &mut Generator, command: String, first: String, second: String) {
    for (number, name) in [(1, first), (2, second)] {
        let field = Field {
            name,
            ty: "string".to_string(),
            number,
            root: true,
            ..Field::default()
        };
        rooted(w, "command", &command, field);
    }
}

#[then(
    regex = r#"^(?:its aggregate arm lists )?(command|fact) "([^"]+)" with (?:emits "([^"]+)"|no emits)$"#
)]
fn input_emits(w: &mut Generator, kind: String, input: String, emits: String) {
    let aggregate = aggregate_arm_of(w);
    let wanted: Vec<String> = Some(emits)
        .filter(|e| !e.is_empty())
        .map(|e| full(&e))
        .into_iter()
        .collect();
    let found = match kind.as_str() {
        "fact" => (aggregate.facts.iter())
            .find(|f| f.type_name == full(&input))
            .map(|f| f.emits.clone()),
        _ => (aggregate.commands.iter())
            .find(|c| c.type_name == full(&input))
            .map(|c| c.emits.clone()),
    };
    let found = found.unwrap_or_else(|| panic!("no {kind} {input} in {aggregate:?}"));
    assert_eq!(found, wanted);
}

#[then(regex = r#"^events "([^"]+)", "([^"]+)" and "([^"]+)", each once$"#)]
fn every_event_once(w: &mut Generator, first: String, second: String, third: String) {
    let mut listed: Vec<String> = (aggregate_arm_of(w).events.into_iter())
        .map(|e| e.type_name)
        .collect();
    listed.sort();
    let mut wanted: Vec<String> = [first, second, third].iter().map(|e| full(e)).collect();
    wanted.sort();
    assert_eq!(listed, wanted);
}

#[then(
    regex = r#"^(?:its aggregate arm lists )?(command|fact) "([^"]+)" with (?:root field number (\d+), kind (\w+)|no root field)$"#
)]
fn input_root(w: &mut Generator, kind: String, input: String, number: String, root_kind: String) {
    let aggregate = aggregate_arm_of(w);
    let found = match kind.as_str() {
        "fact" => (aggregate.facts.iter())
            .find(|f| f.type_name == full(&input))
            .map(|f| f.root),
        _ => (aggregate.commands.iter())
            .find(|c| c.type_name == full(&input))
            .map(|c| c.root),
    };
    let found = found.unwrap_or_else(|| panic!("no {kind} {input} in {aggregate:?}"));
    match number.parse::<u32>() {
        Ok(number) => {
            let root = found.expect("a root field");
            assert_eq!(root.number, number);
            let wanted = RootKind::from_str_name(&format!("ROOT_KIND_{root_kind}"))
                .unwrap_or_else(|| panic!("no root kind {root_kind}"));
            assert_eq!(root.kind(), wanted);
        }
        Err(_) => assert_eq!(found, None),
    }
}

#[then("generation fails naming the message and the field")]
fn fails_naming(w: &mut Generator) {
    let (message, field) = w.marked.clone().expect("a marked field");
    let Some(Err(error)) = w.layers.as_ref() else {
        panic!(
            "generation did not fail: {:?}",
            w.layers.as_ref().map(|l| l.is_ok())
        );
    };
    assert!(
        matches!(
            error,
            CodegenError::Markup(
                MarkupError::RootFieldType { .. }
                    | MarkupError::RootOnNonInput { .. }
                    | MarkupError::TwoRootFields { .. }
            )
        ),
        "{error:?} is not a root field's"
    );
    let args: Vec<String> = error.args().iter().map(|(_, a)| format!("{a:?}")).collect();
    assert!(args.iter().any(|a| a.contains(&message)), "{args:?}");
    assert!(args.iter().any(|a| a.contains(&field)), "{args:?}");
}

// ---- C-1100, C-1101: a policy's output is sent by the root its type allows

#[given(regex = r#"^"([^"]+)"'s (string|io\.angzarr\.v1\.UUID) field "(\w+)" is marked \(root\)$"#)]
fn field_marked(w: &mut Generator, input: String, ty: String, name: String) {
    if ty.starts_with("io.angzarr.v1.") {
        let types = "io/angzarr/v1/types.proto".to_string();
        if !w.protos.imports.contains(&types) {
            w.protos.imports.push(types);
        }
    }
    w.marked = Some((full(&input), name.clone()));
    w.protos.message(&full(&input)).fields.push(Field {
        name,
        ty,
        number: 1,
        root: true,
        ..Field::default()
    });
}

#[given(
    regex = r#"^an aggregate component "([\w-]+)" owning aggregate "([\w-]+)" with (command|fact) "([^"]+)" marking no root field$"#
)]
fn unrooted_component(
    w: &mut Generator,
    name: String,
    aggregate: String,
    kind: String,
    input: String,
) {
    let words = "an aggregate component".to_string();
    let none = String::new;
    crate::declarations::stateful(
        w,
        words,
        name,
        aggregate,
        kind.clone(),
        input.clone(),
        none(),
        none(),
        none(),
    );
    input_unrooted(w, kind, input);
}

/// Tokens as text without spacing.
fn text(tokens: impl quote::ToTokens) -> String {
    tokens.to_token_stream().to_string().replace(' ', "")
}

/// `Name` of a full or scenario name.
fn short(name: &str) -> &str {
    name.rsplit_once('.').map_or(name, |(_, last)| last)
}

/// The domain layer's impl of the markup trait `name` for `ty`.
fn markup_impl(w: &mut Generator, name: &str, ty: &str) -> Option<syn::ItemImpl> {
    let source = w.interfaces().domain.clone();
    let file = syn::parse_file(&source).unwrap_or_else(|e| panic!("{e}:\n{source}"));
    file.items.into_iter().find_map(|item| match item {
        syn::Item::Impl(i)
            if text(&i.self_ty) == ty
                && (i.trait_.as_ref())
                    .is_some_and(|(p, _)| text(p).ends_with(&format!("::{name}"))) =>
        {
            Some(i)
        }
        _ => None,
    })
}

/// The policy `policy` sends `message`, and so its reactions' `Outputs`
/// take it.
fn sent(w: &mut Generator, policy: &str, message: &str) {
    let anchor = w.named(policy);
    let sent = crate::interfaces::sends(w, short(&anchor));
    assert!(sent.contains(&message.to_string()), "{sent:?}");
}

/// `Outputs::send` takes a `Rooted` type alone, with no root.
#[then(regex = r#"^the reaction of "([\w-]+)" sends a (\w+) with no root argument$"#)]
fn sends_with_no_root(w: &mut Generator, policy: String, message: String) {
    sent(w, &policy, &message);
    assert!(
        markup_impl(w, "Rooted", &message).is_some(),
        "{message} is not Rooted"
    );
    assert!(markup_impl(w, "Unrooted", &message).is_none());
}

#[then(
    regex = r#"^the generated code addresses it to the root compute_root\("([\w-]+)", its (\w+)\)$"#
)]
fn addressed_by_key(w: &mut Generator, aggregate: String, field: String) {
    let (message, _) = w.marked.clone().expect("a marked field");
    let rooted = markup_impl(w, "Rooted", short(&message)).expect("Rooted");
    let body = text(&rooted.items[0]);
    let wanted = format!("natural_root(\"{aggregate}\",&self.{field})");
    assert!(body.contains(&wanted), "{wanted}: {body}");
}

/// `Outputs::send_to` takes an `Unrooted` type with its `Root`: the root
/// type of its own aggregate.
#[then(
    regex = r#"^the reaction of "([\w-]+)" sends a (\w+) with a root of the "([\w-]+)" aggregate's root type$"#
)]
fn sends_with_typed_root(w: &mut Generator, policy: String, message: String, aggregate: String) {
    sent(w, &policy, &message);
    assert!(markup_impl(w, "Rooted", &message).is_none());
    let unrooted = markup_impl(w, "Unrooted", &message).expect("Unrooted");
    let root = root_type(&aggregate);
    assert_eq!(text(&unrooted.items[0]), format!("typeRoot={root};"));
    w.handler = Some(root);
}

/// `inventory` as `InventoryRoot`.
fn root_type(aggregate: &str) -> String {
    let mut chars = aggregate.chars();
    let first = chars
        .next()
        .map(|c| c.to_ascii_uppercase())
        .unwrap_or_default();
    format!("{first}{}Root", chars.as_str())
}

#[then(regex = r#"^the root type is built from a UUID or from a natural key under "([\w-]+)"$"#)]
fn root_built(w: &mut Generator, aggregate: String) {
    let root = w.handler.clone().expect("the root type");
    // `of` a UUID, and the trait's `natural`, compute_root under its
    // AGGREGATE.
    let built = markup_impl(w, "AggregateRoot", &root).expect("AggregateRoot");
    let items: Vec<String> = built.items.iter().map(text).collect();
    let aggregate = format!("constAGGREGATE:&'staticstr=\"{aggregate}\";");
    assert!(items.contains(&aggregate), "{items:?}");
    assert!(
        items
            .iter()
            .any(|i| i.starts_with("fnof(uuid:::angzarr_embedded::v1::Uuid)")),
        "{items:?}"
    );
}

/// The root type holds its UUID privately and converts from nothing: no
/// bytes become one but through `of` or `natural`, and each aggregate's is
/// its own type, so another's does not compile where it is taken.
#[then("sending it with another aggregate's root, or with raw bytes, does not compile")]
fn roots_are_typed(w: &mut Generator) {
    let root = w.handler.clone().expect("the root type");
    let source = w.interfaces().domain.clone();
    let file = syn::parse_file(&source).unwrap_or_else(|e| panic!("{e}:\n{source}"));
    let declared = file.items.iter().find_map(|item| match item {
        syn::Item::Struct(s) if s.ident == root => Some(s),
        _ => None,
    });
    let declared = declared.unwrap_or_else(|| panic!("no {root}"));
    assert!(
        declared
            .fields
            .iter()
            .all(|f| matches!(f.vis, syn::Visibility::Inherited)),
        "{root}'s UUID is private"
    );
    let converts = file.items.iter().any(|item| match item {
        syn::Item::Impl(i) => {
            text(&i.self_ty) == root
                && (i.trait_.as_ref()).is_some_and(|(p, _)| text(p).starts_with("From<"))
        }
        _ => false,
    });
    assert!(!converts, "{root} converts from a value");
}
