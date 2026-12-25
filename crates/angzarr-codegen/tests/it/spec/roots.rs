//! Each input's emits and `(root)` field as the scenario declares them,
//! and as the descriptor carries them (decisions 14.146, 14.150): a root field is copied by its number and kind; a root field the
//! generator cannot derive a root from fails generation.

use angzarr_proto::v1::RootKind;
use coded_diagnostic::Diagnostic as _;
use cucumber::{given, then};

use crate::spec::generation::aggregate_arm_of;
use crate::spec::protos::{Field, full};
use crate::spec::world::Generator;

/// The input `name` of the component declared last, a fact or a command, with
/// `fields`.
fn declared(w: &mut Generator, kind: &str, name: &str, fields: Vec<Field>) {
    let component = w.last();
    w.input(name, &component).fact = kind == "fact";
    if let Some(field) = fields.iter().find(|f| f.root) {
        w.marked = Some((full(name), field.name.clone()));
    }
    w.protos.message(&full(name)).fields.extend(fields);
}

/// The field `name` of `ty`, numbered `number`, marked `(root)`.
fn root(name: String, ty: &str, number: u32) -> Field {
    Field {
        name,
        ty: ty.to_string(),
        number,
        root: true,
        ..Field::default()
    }
}

#[given(
    regex = r#"^a command "([^"]+)" whose string field "(\w+)", number (\d+), is marked \(root\)$"#
)]
fn command_rooted(w: &mut Generator, command: String, name: String, number: u32) {
    declared(w, "command", &command, vec![root(name, "string", number)]);
}

/// A fact with its root and the fields that make its id, each `"name",
/// number n` (C-1103).
#[given(
    regex = r#"^a fact "([^"]+)" whose io\.angzarr\.v1\.UUID field "(\w+)", number (\d+), is marked \(root\), and whose fields (.+), are marked as the parts of its id$"#
)]
fn fact_rooted(w: &mut Generator, fact: String, name: String, number: u32, parts: String) {
    let numbers = (parts.split("number ").skip(1))
        .map(|rest| rest.split(',').next().and_then(|n| n.parse().ok()))
        .map(|number| number.expect("a field's number"));
    let mut fields = vec![root(name, "io.angzarr.v1.UUID", number)];
    for (name, number) in crate::spec::declarations::quoted(&parts)
        .into_iter()
        .zip(numbers)
    {
        fields.push(Field {
            id_part: true,
            root: false,
            ..root(name, "string", number)
        });
    }
    declared(w, "fact", &fact, fields);
}

#[given(regex = r#"^a command "([^"]+)" marking no root field$"#)]
fn command_unrooted(w: &mut Generator, command: String) {
    unrooted(w, "command", &command);
}

/// An input of a field that is marked as nothing.
pub(crate) fn unrooted(w: &mut Generator, kind: &str, input: &str) {
    let note = Field {
        root: false,
        ..root("note".to_string(), "string", 1)
    };
    declared(w, kind, input, vec![note]);
}

#[given(regex = r#"^the field "(\w+)" of "([^"]+)" is marked as a part of an id$"#)]
fn id_part(w: &mut Generator, name: String, command: String) {
    let part = Field {
        id_part: true,
        root: false,
        ..root(name, "string", 1)
    };
    w.protos.message(&full(&command)).fields.push(part);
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
        repeated: ty.starts_with("repeated "),
        in_oneof: !oneof.is_empty(),
        ..root(name.clone(), ty.trim_start_matches("repeated "), 1)
    };
    if kind == "event" {
        let component = w.last();
        w.emits(&component, &message);
        w.protos.message(&full(&message)).fields.push(field);
        w.marked = Some((full(&message), name));
        return;
    }
    declared(w, "command", &message, vec![field]);
}

#[given(
    regex = r#"^a command "([^"]+)" whose fields "(\w+)" and "(\w+)" are both marked \(root\)$"#
)]
fn two_roots(w: &mut Generator, command: String, first: String, second: String) {
    let fields = vec![root(first, "string", 1), root(second.clone(), "string", 2)];
    declared(w, "command", &command, fields);
    w.marked = Some((full(&command), second));
}

#[then(
    regex = r#"^(?:its aggregate arm lists )?(command|fact) "([^"]+)" with (?:emits "([^"]+)"|no emits)$"#
)]
fn input_emits(w: &mut Generator, kind: String, input: String, emits: String) {
    let aggregate = aggregate_arm_of(w);
    let wanted: Vec<String> = Some(emits).filter(|e| !e.is_empty()).into_iter().collect();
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
    let mut wanted = [first, second, third];
    wanted.sort();
    assert_eq!(listed, wanted);
}

/// An input's root field and, a fact's, the numbers of the fields that make
/// its id.
#[then(
    regex = r#"^(?:its aggregate arm lists )?(command|fact) "([^"]+)" with (?:root field number (\d+), kind (\w+)(?:, and the id parts (\d+) and (\d+))?|no root field)$"#
)]
fn input_root(
    w: &mut Generator,
    kind: String,
    input: String,
    number: String,
    root_kind: String,
    first: String,
    second: String,
) {
    let aggregate = aggregate_arm_of(w);
    let found = match kind.as_str() {
        "fact" => (aggregate.facts.iter())
            .find(|f| f.type_name == full(&input))
            .map(|f| (f.root, f.id_parts.clone())),
        _ => (aggregate.commands.iter())
            .find(|c| c.type_name == full(&input))
            .map(|c| (c.root, Vec::new())),
    };
    let (found, parts) = found.unwrap_or_else(|| panic!("no {kind} {input} in {aggregate:?}"));
    let wanted: Vec<u32> = [first, second].iter().flat_map(|n| n.parse()).collect();
    assert_eq!(parts, wanted);
    let Ok(number) = number.parse::<u32>() else {
        assert_eq!(found, None);
        return;
    };
    let root = found.expect("a root field");
    assert_eq!(root.number, number);
    let wanted = RootKind::from_str_name(&format!("ROOT_KIND_{root_kind}"))
        .unwrap_or_else(|| panic!("no root kind {root_kind}"));
    assert_eq!(root.kind(), wanted);
}

/// Refused under its spec key (decision 14.157), naming the message and
/// the field.
#[then(regex = r#"^generation fails with reason ([A-Z_]+) naming the message and the field$"#)]
fn fails_naming(w: &mut Generator, key: String) {
    let (message, field) = w.marked.clone().expect("a marked field");
    let Some(Err(error)) = w.layers.as_ref() else {
        panic!(
            "generation did not fail: {:?}",
            w.layers.as_ref().map(|l| l.is_ok())
        );
    };
    assert_eq!(error.code(), key, "{error:?}");
    let args: Vec<String> = error.args().iter().map(|(_, a)| format!("{a:?}")).collect();
    assert!(args.iter().any(|a| a.contains(&message)), "{args:?}");
    assert!(args.iter().any(|a| a.contains(&field)), "{args:?}");
}

// ---- C-1100, C-1101: a policy's output is sent by the root its type allows

#[given(regex = r#"^"([^"]+)"'s string field "(\w+)" is marked \(root\)$"#)]
fn field_marked(w: &mut Generator, input: String, name: String) {
    w.marked = Some((full(&input), name.clone()));
    let fields = &mut w.protos.message(&full(&input)).fields;
    fields.push(root(name, "string", 1));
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
    let marker = w.named(policy);
    let sent = crate::spec::interfaces::sends(w, short(&marker));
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
    let wanted = format!("natural_root::<Self>(\"{aggregate}\",\"{field}\",&self.{field})");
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
    let root = root_type(w, &aggregate);
    assert_eq!(text(&unrooted.items[0]), format!("typeRoot={root};"));
    w.handler = Some(root);
}

/// The root type of the component that owns `aggregate`: its marker's name,
/// and `Root`.
fn root_type(w: &Generator, aggregate: &str) -> String {
    let owner = (w.protos.iter())
        .find(|(_, m)| {
            let owned = m.component.as_ref().and_then(|c| c.aggregate.as_deref());
            owned == Some(aggregate)
        })
        .unwrap_or_else(|| panic!("no aggregate {aggregate}"));
    format!("{}Root", short(owner.0))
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
