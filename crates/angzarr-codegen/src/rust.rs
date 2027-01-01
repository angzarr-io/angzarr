//! The Rust emitter: a package's domain layer for marked-up components on
//! angzarr-embedded ([`markup_package`]).
//!
//! Every domain type is a plain Rust type with its wire conversions: into the
//! prost message infallibly, back out fallibly with angzarr-embedded's `WireError`
//! naming the field. Message fields are required (the wire's `Option` is
//! gone), proto3 `optional` stays an `Option`, and enums are closed: the
//! zero value (`*_UNSPECIFIED`) and any number without a variant are refused.
//! Enums convert by number, so nothing here depends on how prost names
//! variants. A oneof is a required choice of its arms (`<Message><Oneof>`),
//! a nested type is named after its enclosing messages, `Timestamp` and
//! `Duration` are jiff's `Timestamp` and `SignedDuration`, angzarr's `UUID` and
//! `Cover` are their own types on both sides (a UUID declaring `id_type` its
//! newtype), and another package's type is
//! that package's domain type, at its layer's path. A type derives
//! `Default` where every field has one.

use std::collections::BTreeMap;

use coded_diagnostic::code;
use proc_macro2::{Span, TokenStream};
use prost_reflect::{EnumDescriptor, FieldDescriptor, Kind, MessageDescriptor};
use quote::{format_ident, quote};

use crate::Paths;
use crate::common::{
    choice_name, enum_name, message_name, refusal_choice_name, refusal_key, refusal_reason,
    wire_name,
};
use crate::error::ProtoError;
use crate::model::{COVER, Component, ComponentKind, DURATION, Package, SEQUENCE, TIMESTAMP, UUID};
use crate::scaffold::Home;

mod client;
mod ingest_client;
mod outputs;

/// The runtime crate the generated code targets, as its Rust identifier:
/// every path into it and the prose naming it in generated docs are built
/// from this one name.
pub(crate) const RUNTIME: &str = "angzarr_embedded";

/// The runtime crate's identifier.
pub(crate) fn runtime() -> syn::Ident {
    format_ident!("{RUNTIME}")
}

/// `::<runtime>`, the runtime's crate root: the API the generated code is
/// written against, its kernel, `markup` and re-exported diagnostics.
pub(crate) fn root() -> TokenStream {
    let runtime = runtime();
    quote!(::#runtime)
}

/// The markup domain layer for one package: its domain types with their
/// wire conversions, a `DomainMessage` impl for every input, event and
/// refusal of its components, and each component's command and event enums
/// with their `Payload` impls. No `State` impl: the adapters implement it.
/// The package whose layer is being written, and where every package's
/// code is.
struct Layer<'a> {
    package: &'a str,
    paths: &'a Paths,
}

impl Layer<'_> {
    /// The module path of prost's types in `message`'s own module, for a
    /// type declared in it: its package's wire path, then a module per
    /// enclosing message (`place_order::gift`), as prost nests them.
    fn wire_module(&self, message: &MessageDescriptor) -> TokenStream {
        let wire = &self.paths.wire[message.package_name()];
        let mut modules: Vec<syn::Ident> = Vec::new();
        let mut parent = message.parent_message();
        while let Some(p) = parent {
            modules.push(prost_field(p.name()));
            parent = p.parent_message();
        }
        modules.reverse();
        quote!(#wire #(::#modules)*)
    }

    /// `message`'s prost type.
    fn wire_type(&self, message: &MessageDescriptor) -> TokenStream {
        let module = self.wire_module(message);
        let name = prost_type(message.name());
        quote!(#module::#name)
    }

    /// The prost choice of `oneof`: `<message module>::<Oneof>`.
    fn wire_choice(&self, oneof: &prost_reflect::OneofDescriptor) -> TokenStream {
        let message = oneof.parent_message();
        let module = self.wire_module(message);
        let inner = prost_field(message.name());
        let name = prost_type(oneof.name());
        quote!(#module::#inner::#name)
    }

    /// The domain type named `local` of `package`: bare in its own layer,
    /// else at that package's domain path.
    fn domain(&self, package: &str, local: &str) -> TokenStream {
        let name = ident(local);
        if package == self.package {
            quote!(#name)
        } else {
            let path = &self.paths.domain[package];
            quote!(#path::#name)
        }
    }
}

pub(crate) fn markup_package(
    package: &Package,
    name: &str,
    paths: &Paths,
) -> Result<String, ProtoError> {
    let at = Layer {
        package: name,
        paths,
    };
    let wire = &paths.wire[name];
    let mut items = TokenStream::new();
    for e in &package.enums {
        items.extend(enumeration(e));
    }
    items.extend(id_types(package));
    items.extend(taken_from_elsewhere(package, &at));
    for message in &package.messages {
        items.extend(outputs::said_of(package, message));
        items.extend(structure(message, &at));
    }
    if !package.components.is_empty() {
        items.extend(handler_context());
    }
    items.extend(window_reexports(package));
    items.extend(reexports_of(package.components.iter()));
    for fact in &package.shared_facts {
        items.extend(crate::decided::shared_fact(fact));
    }
    let mut refusals: Vec<&MessageDescriptor> = Vec::new();
    for component in &package.components {
        for refusal in component.inputs.iter().flat_map(|i| &i.refuses) {
            if !refusals.contains(&refusal) {
                refusals.push(refusal);
            }
        }
        items.extend(payloads(component));
    }
    for refusal in refusals {
        items.extend(refusal_diagnostic(refusal, &at));
    }
    items.extend(package.components.iter().map(choices_of_refusals));
    items.extend(
        package
            .components
            .iter()
            .map(|c| client::items(c, &package.shared_facts, &at)),
    );
    items.extend(client::shared_facts(package).map(|fact| client::shared(fact, &at)));
    items.extend(outputs::shared_items(package, &at));
    items.extend(wire_settings(&package.messages, &at));
    items.extend(domain_messages(package, &at));
    for component in package
        .components
        .iter()
        .filter(|c| c.kind == ComponentKind::Aggregate && c.events.is_empty())
    {
        items.extend(no_events_message(component, wire));
    }
    let mut out = printed(items)?;
    for (_, interface) in &package.interfaces {
        out.push('\n');
        out.push_str(interface);
    }
    Ok(out)
}

/// What the layer declares of `component`, an aggregate, for its handlers and its
/// adapter; nothing of any other, which decides nothing.
fn payloads(component: &crate::model::Component) -> TokenStream {
    if component.kind != ComponentKind::Aggregate {
        return quote!();
    }
    let commands: Vec<MessageDescriptor> = component
        .inputs
        .iter()
        .filter(|i| !i.fact)
        .map(|i| i.message.clone())
        .collect();
    let commands = plain_enum(
        &format_ident!("{}Command", component.name),
        &commands,
        &format!(" A command of {}.", component.name),
    );
    let decided = crate::decided::items(component);
    let facts = fact_enum(component);
    let events = plain_enum(
        &format_ident!("{}Event", component.name),
        &component.events,
        &format!(
            " An event of {}, for a decision recording any number of them.",
            component.name
        ),
    );
    let source = event_source(component);
    quote! {
        #commands
        #decided
        #facts
        #events
        #source
    }
}

/// The choice of each command of `component` that refuses with one of several.
fn choices_of_refusals(component: &crate::model::Component) -> TokenStream {
    let several = component.inputs.iter().filter(|i| i.refuses.len() > 1);
    several.map(refusal_choice).collect()
}

/// The names that a layer calls the language's own types and traits by, and its one
/// module: an item of such a name would take their place in it.
const OF_RUST: &[&str] = &[
    "FnOnce",
    "From",
    "Into",
    "IntoIterator",
    "Option",
    "Result",
    "Sized",
    "String",
    "ToString",
    "TryFrom",
    "Vec",
    "bool",
    "f32",
    "f64",
    "i32",
    "i64",
    "str",
    "u32",
    "u64",
    "u8",
    "wire_settings",
];

/// `package`'s layer with names that compile. Refused: a type, or a component's
/// interface, with a name of [`OF_RUST`]; and what prost, casing names, gives no name
/// of its own: two fields of a message, or two messages in one place, of one name
/// ([`prost_field`], [`prost_type`]), or one of no letter; and an enum's value that
/// has none beside the enum's own name.
pub(crate) fn names_that_compile(package: &Package) -> Result<(), ProtoError> {
    let components = package.components.iter().map(|c| &c.marker);
    let components = components.map(|m| (m.full_name().to_string(), m.name().to_string()));
    let mut named = package.names().into_iter().chain(components);
    if let Some((message, name)) = named.find(|(_, name)| OF_RUST.contains(&name.as_str())) {
        return Err(ProtoError::ReservedName { message, name });
    }
    package.messages.iter().try_for_each(members_cased_apart)?;
    let unnamed = |e: &EnumDescriptor| {
        let mut values = e.values().filter(|v| v.number() != 0);
        values.find(|v| wire_name(e, v.name()).trim_matches('_').is_empty())
    };
    if let Some(value) = package.enums.iter().find_map(unnamed) {
        return Err(ProtoError::ReservedName {
            message: value.full_name().to_string(),
            name: value.name().to_string(),
        });
    }
    let mut places: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
    for message in &package.messages {
        let (full, name) = (message.full_name(), message.name());
        let place = full.strip_suffix(name).unwrap_or_default().to_string();
        let there = places.entry(place).or_default();
        there.push((full.to_string(), name.to_string()));
    }
    let mut places = places.into_values();
    places.try_for_each(|there| cased_apart(there, prost_type))
}

/// `message`, which prost gives each field and each arm of a choice a name of its own.
pub(crate) fn members_cased_apart(message: &MessageDescriptor) -> Result<(), ProtoError> {
    cased_apart(named_in(message), prost_field)?;
    message.oneofs().try_for_each(|oneof| {
        let arms = oneof.fields();
        let arms = arms.map(|f| (f.full_name().to_string(), f.name().to_string()));
        cased_apart(arms, prost_type)
    })
}

/// The full name and the name of each field of `message`, a oneof being one.
fn named_in(message: &MessageDescriptor) -> impl Iterator<Item = (String, String)> {
    let fields = message.fields().filter(|f| !in_a_choice(f));
    let fields = fields.map(|f| (f.full_name().to_string(), f.name().to_string()));
    let oneofs = message.oneofs().filter(|o| !o.is_synthetic());
    let oneofs = oneofs.map(|o| (o.full_name().to_string(), o.name().to_string()));
    fields.chain(oneofs)
}

/// `named`, each a full name and its last part, with a name of its own each as
/// `cased`.
pub(crate) fn cased_apart(
    named: impl IntoIterator<Item = (String, String)>,
    cased: fn(&str) -> syn::Ident,
) -> Result<(), ProtoError> {
    let named = named
        .into_iter()
        .map(|(message, name)| match name.trim_matches('_').is_empty() {
            true => Err(ProtoError::ReservedName { message, name }),
            false => Ok((message, cased(&name).to_string())),
        });
    crate::model::refuse_taken(&named.collect::<Result<Vec<_>, _>>()?)
}

/// Whether `field` is an arm of a oneof, which prost has in the choice.
fn in_a_choice(field: &FieldDescriptor) -> bool {
    field.containing_oneof().is_some_and(|o| !o.is_synthetic())
}

/// A function or an arm that a generated item has by a name of the author's.
pub(crate) struct Member {
    /// The author's field, message or event, by its full name.
    pub(crate) declared: String,
    pub(crate) name: String,
    pub(crate) item: String,
    /// The names of those that the item has itself.
    pub(crate) own: &'static [&'static str],
}

/// `package`'s layer with each function and arm of one name: a field, a message or
/// an event that takes one that the generated item has itself, refused.
pub(crate) fn members_apart(package: &Package) -> Result<(), ProtoError> {
    let mut members = package.components.iter().flat_map(|c| {
        let members = client::members(c).chain(crate::decided::members(c));
        members.chain(crate::scaffold::members(c))
    });
    match members.find(|member| member.own.contains(&member.name.as_str())) {
        Some(Member {
            declared,
            name,
            item,
            ..
        }) => Err(ProtoError::MemberTaken {
            declared,
            name,
            item,
        }),
        None => Ok(()),
    }
}

/// `package`'s layer with each item of one name: a component of it, or a message,
/// that takes the name of another's, or of a runtime type that the layer names,
/// refused. The names are read from what [`markup_package`] writes. A layer of
/// types alone has the builders of its facts for any aggregate, and nothing else.
pub(crate) fn one_item_of_each_name(package: &Package) -> Result<(), ProtoError> {
    let messages = package.names();
    let calls = client::shared_facts(package);
    let mut items: Vec<(String, String)> = calls
        .map(|fact| (fact.full_name().to_string(), client::fact_call_name(fact)))
        .chain(outputs::shared_names(package))
        .collect();
    if package.interfaces.is_empty() {
        return no_item_taken(&messages, &items);
    }
    for (component, source) in &package.interfaces {
        let source = syn::parse_str(source).map_err(ProtoError::not_rust)?;
        items.extend(declared(source).map(|name| (component.clone(), name)));
    }
    let reactor = package.components.iter();
    let reactor = reactor.filter(|c| c.kind == ComponentKind::Reactor).take(1);
    let mut read: Vec<(&Component, String)> = Vec::new();
    for c in reactor {
        read.extend(declared_in(reactor_reexports())?.map(|name| (c, name)));
    }
    let is_read = |name: &String| read.iter().any(|(_, other)| other == name);
    let (context, window) = (handler_context(), window_reexports(package));
    let runtime: Vec<String> = declared_in(quote!(#context #window))?.collect();
    let mut named = (messages.iter().filter(|(_, name)| runtime.contains(name)))
        .chain((items.iter()).filter(|(_, name)| runtime.contains(name) || is_read(name)));
    if let Some((message, name)) = named.next().cloned() {
        return Err(ProtoError::ReservedName { message, name });
    }
    let named = |c: &Component, name: String| (c.marker.full_name().to_string(), name);
    for c in &package.components {
        let (payloads, refusals) = (payloads(c), choices_of_refusals(c));
        let of = declared_in(quote!(#payloads #refusals))?;
        items.extend(of.chain(client::names(c)).map(|name| named(c, name)));
    }
    items.extend(read.into_iter().map(|(c, name)| named(c, name)));
    no_item_taken(&messages, &items)
}

/// Each of `items`, a name and what has it, of a name that none of `messages` and none of
/// the items before it has.
fn no_item_taken(
    messages: &[(String, String)],
    items: &[(String, String)],
) -> Result<(), ProtoError> {
    for (at, (component, name)) in items.iter().enumerate() {
        let mut others = messages.iter().chain(&items[..at]);
        if let Some((message, _)) = others.find(|(_, other)| other == name) {
            return Err(ProtoError::InterfaceName {
                message: message.clone(),
                name: name.clone(),
                component: component.clone(),
            });
        }
    }
    Ok(())
}

/// [`declared`], of `items` as the emitter writes them.
fn declared_in(items: TokenStream) -> Result<impl Iterator<Item = String>, ProtoError> {
    Ok(declared(parsed(items)?))
}

/// `items`, a whole file as the emitter writes it, read as Rust.
fn parsed(items: TokenStream) -> Result<syn::File, ProtoError> {
    syn::parse2(items).map_err(ProtoError::not_rust)
}

/// `items`, a whole file, as formatted source: what every emitter writes by.
pub(crate) fn printed(items: TokenStream) -> Result<String, ProtoError> {
    Ok(prettyplease::unparse(&parsed(items)?))
}

/// The name of each type and trait that `file` declares or imports.
fn declared(file: syn::File) -> impl Iterator<Item = String> {
    let names = file.items.into_iter().flat_map(|item| match item {
        syn::Item::Enum(item) => vec![item.ident],
        syn::Item::Struct(item) => vec![item.ident],
        syn::Item::Trait(item) => vec![item.ident],
        syn::Item::Type(item) => vec![item.ident],
        syn::Item::Use(item) => imported(item.tree),
        _ => Vec::new(),
    });
    names.map(|name| name.to_string())
}

/// Each name that `tree` of an import names.
fn imported(tree: syn::UseTree) -> Vec<syn::Ident> {
    match tree {
        syn::UseTree::Path(path) => imported(*path.tree),
        syn::UseTree::Name(name) => vec![name.ident],
        syn::UseTree::Rename(name) => vec![name.rename],
        syn::UseTree::Group(group) => group.items.into_iter().flat_map(imported).collect(),
        syn::UseTree::Glob(_) => Vec::new(),
    }
}

/// The wiring layer of `policies` (decision 14.153): its handler context and
/// `Bug`, then `items`, each policy's choices and interface, as source.
pub(crate) fn wiring_layer(
    policies: &[&Component],
    items: &[String],
) -> Result<String, ProtoError> {
    let context = handler_context();
    let more = reexports_of(policies.iter().copied());
    let mut out = printed(quote!(#context #more))?;
    for item in items.iter().filter(|i| !i.is_empty()) {
        out.push('\n');
        out.push_str(item);
    }
    Ok(out)
}

/// The facts of other packages that this one's aggregates take, and the events of
/// other packages that they record, each named here as its own package's layer
/// names it; nothing where that is this layer's own path.
fn taken_from_elsewhere(package: &Package, at: &Layer) -> TokenStream {
    let text = |package: &str| {
        let path = at.paths.domain.get(package);
        path.map(|path| quote!(#path).to_string())
    };
    package
        .taken_from_elsewhere()
        .filter(|fact| text(fact.package_name()) != text(at.package))
        .map(|fact| {
            let path = &at.paths.domain[fact.package_name()];
            let name = ident(fact.name());
            let shared = package.components.iter().any(|c| c.takes(fact));
            let doc = match shared {
                true => format!(" `{}`, which any aggregate may take.", fact.full_name()),
                false => format!(
                    " `{}`, an event that its package declares.",
                    fact.full_name()
                ),
            };
            quote! {
                #[doc = #doc]
                pub use #path::#name;
            }
        })
        .collect()
}

/// The `DomainMessage` impl of every aggregate's state, and every input,
/// refusal and event of the package's components this layer holds, of each
/// state and event it holds of an aggregate of another package, and of each fact it
/// declares that any aggregate may take, each once.
fn domain_messages(package: &Package, at: &Layer) -> TokenStream {
    let mut items = TokenStream::new();
    let mut messages: Vec<&MessageDescriptor> = package.kept_elsewhere.iter().collect();
    let kept: Vec<&str> = messages.iter().map(|m| m.full_name()).collect();
    let facts = package.shared_facts.iter();
    messages.extend(facts.filter(|fact| !kept.contains(&fact.full_name())));
    for component in &package.components {
        let declared = (component.state.iter())
            .chain(
                component
                    .inputs
                    .iter()
                    .flat_map(|i| std::iter::once(&i.message).chain(&i.refuses)),
            )
            .chain(&component.events);
        // Only a type this layer holds: a projector's event an owner of
        // another package folds is that owner's, with its impl there.
        for message in declared.filter(|m| package.messages.contains(m)) {
            if !messages.contains(&message) {
                messages.push(message);
            }
        }
    }
    let root = root();
    for message in messages {
        let name = ident(&message_name(message));
        let w = at.wire_type(message);
        let its_root = its_root(package, message);
        let id_parts = id_parts(message);
        items.extend(quote! {
            impl #root::markup::DomainMessage for #name {
                type Wire = #w;

                fn to_wire(&self) -> #w {
                    #w::from(self.clone())
                }

                fn from_wire(wire: #w) -> Result<Self, #root::WireError> {
                    #name::try_from(wire)
                }

                #its_root
                #id_parts
            }
        });
    }
    items
}

/// What `message` answers for its `(root)` field, where it is an input of an
/// aggregate of `package` that marks one: nothing, for any other.
fn its_root(package: &Package, message: &MessageDescriptor) -> Option<TokenStream> {
    let root = root();
    let (aggregate, field) = package.components.iter().find_map(|component| {
        let mut taken = component.inputs.iter();
        let input = taken.find(|i| i.message == *message && component.at_home(i))?;
        Some((&component.aggregate, input.root.as_ref()?))
    })?;
    let derived = crate::decided::derived_root(aggregate, field);
    let name = prost_field(field.field.name());
    Some(quote! {
        fn its_root(&self) -> Option<#root::markup::Named> {
            Some(#root::markup::Named { key: self.#name.to_string(), root: #derived.ok() })
        }
    })
}

/// What `message`, a fact that marks the parts of its id, answers for them:
/// nothing, for any other.
fn id_parts(message: &MessageDescriptor) -> Option<TokenStream> {
    let parts = crate::model::id_parts(message);
    (!parts.is_empty()).then(|| {
        quote! {
            fn id_parts() -> &'static [u32] {
                &[#(#parts),*]
            }
        }
    })
}

/// The event type of an aggregate with no events (`{Component}Event`, an enum
/// with no value) as a `DomainMessage`, which the markup's `Emit::of` takes
/// of nothing else: the adapter's empty decision is `Emit::of(None::<..>)`
/// of it. Its wire type is the aggregate's marker, a prost message with a type
/// URL no event of the aggregate has; nothing decodes to it.
fn no_events_message(component: &crate::model::Component, wire: &syn::Path) -> TokenStream {
    let root = root();
    let events = format_ident!("{}Event", component.name);
    let marker = prost_type(component.marker.name());
    let full = component.marker.full_name();
    quote! {
        impl #root::markup::DomainMessage for #events {
            type Wire = #wire::#marker;

            fn to_wire(&self) -> #wire::#marker {
                match *self {}
            }

            fn from_wire(_wire: #wire::#marker) -> Result<Self, #root::WireError> {
                Err(#root::WireError::Missing { message: #full, field: "event" })
            }
        }
    }
}

/// The prost settings the domain layer is generated for, checked where the
/// wire types are compiled: a `bytes` field is a `Vec<u8>` (prost's
/// default) and a map a `BTreeMap` (`btree_map(["."])`), as
/// `angzarr_build::generate` builds them. A prost crate built otherwise fails
/// to compile with the named error, `angzarr-codegen-wire-bytes` or
/// `angzarr-codegen-wire-map`, at the field, instead of a type mismatch
/// deep in a conversion. Nothing is emitted for messages holding neither.
fn wire_settings(messages: &[MessageDescriptor], at: &Layer) -> TokenStream {
    let (mut bytes, mut maps) = (false, false);
    let mut checks = Vec::new();
    for message in messages {
        let w = at.wire_type(message);
        let mut fields = Vec::new();
        // A oneof's arms are in prost's choice, not fields of the message.
        for field in message
            .fields()
            .filter(|f| f.containing_oneof().is_none_or(|o| o.is_synthetic()))
        {
            let f = prost_field(field.name());
            if field.is_map() {
                maps = true;
                fields.push(quote!(wire_settings::map(&wire.#f);));
            } else if field.kind() == Kind::Bytes {
                bytes = true;
                // A list's or an `optional`'s each value.
                let several =
                    field.is_list() || field.containing_oneof().is_some_and(|o| o.is_synthetic());
                fields.push(if several {
                    quote!(wire.#f.iter().for_each(wire_settings::bytes);)
                } else {
                    quote!(wire_settings::bytes(&wire.#f);)
                });
            }
        }
        if !fields.is_empty() {
            checks.push(quote! {
                const _: fn(&#w) = |wire| {
                    #(#fields)*
                };
            });
        }
    }
    if checks.is_empty() {
        return TokenStream::new();
    }
    // The compile errors' codes are this crate's, named by the package
    // that generates them (code!), written into the generated source as
    // literals.
    let bytes = bytes.then(|| {
        let message = concat!(
            code!("wire-bytes"),
            ": a bytes field of the prost types is `{Self}`; the domain layer is generated for `Vec<u8>`"
        );
        quote! {
            #[diagnostic::on_unimplemented(
                message = #message,
                label = "not `Vec<u8>`",
                note = "build the prost types with angzarr_build::generate, or prost-build with its default bytes"
            )]
            pub trait Bytes {}

            impl Bytes for Vec<u8> {}

            pub fn bytes<T: Bytes>(_: &T) {}
        }
    });
    let maps = maps.then(|| {
        let message = concat!(
            code!("wire-map"),
            ": a map field of the prost types is `{Self}`; the domain layer is generated for `BTreeMap`"
        );
        quote! {
            #[diagnostic::on_unimplemented(
                message = #message,
                label = "not a `BTreeMap`",
                note = "build the prost types with angzarr_build::generate, or prost-build with btree_map([\".\"])"
            )]
            pub trait Map {}

            impl<K, V> Map for ::std::collections::BTreeMap<K, V> {}

            pub fn map<T: Map>(_: &T) {}
        }
    });
    quote! {
        /// The prost settings this layer is generated for, checked against
        /// the wire types: bytes as `Vec<u8>`, maps as `BTreeMap`.
        mod wire_settings {
            #bytes
            #maps
        }

        #(#checks)*
    }
}

/// The runtime's types a handler reads and fails with, re-exported under the
/// domain layer's names: the contexts, `Failed` with its retryable statuses,
/// and `Report`.
fn handler_reexports() -> TokenStream {
    let root = root();
    quote! {
        /// What a command handler reads besides its command and state: the
        /// instant its events are recorded at, and the router's context of
        /// the input (its stream, sequences, resolution, conflict and
        /// identity) as `ctx.command`.
        pub use #root::markup::Context;

        /// What a policy reaction reads: its trigger, the trigger's
        /// correlation and when it was recorded.
        pub use #root::markup::PolicyContext;

        /// The refused command's context, whole, as its target's handler
        /// was handed it: what a fact's continuation step reads.
        pub use #root::markup::CommandContext;

        /// The refused answer a policy's refusal callback reads: the
        /// refused command as delivered, the refusal, the trigger and its
        /// metadata.
        pub use #root::markup::Refused;

        /// What a projector's handler reads besides the event: the stream
        /// it is from (its source aggregate and root), its sequence there and
        /// when it was recorded.
        pub use #root::markup::ProjectionContext;

        /// What an `apply_` fold reads besides the event: the page it is
        /// on, its stream, its sequence and its `EventMeta` (causation,
        /// correlation, when it was recorded, program version), the same at
        /// decide time and on replay.
        pub use #root::markup::PageContext;

        /// What a command handler fails with, one of three:
        /// `Failed::Rejected`, one of the command's typed refusals, an OK
        /// answer the caller reads from the response body;
        /// `Failed::Bug`, a [`Bug`],
        /// answered at once; or `Failed::retryable_bug(status, &bug)`,
        /// a [`Bug`] under the [`RetryableStatus`] the handler picks: a
        /// client's command is tried a few times, then answered; an event
        /// that led to the command is tried until it is handled.
        /// `Err(refusal)?` and `Err(bug)?` both convert. A command that
        /// refuses nothing fails with `Failed<Unrefusable>`.
        ///
        /// The retryable statuses are not interchangeable: `Unavailable`
        /// means resend (the dependency is down for now);
        /// `DeadlineExceeded` means resend only if the call is idempotent,
        /// since the work may have happened (a command is, by its
        /// `command_id`); `ResourceExhausted` means wait longer before
        /// resending (a quota or a capacity limit was hit).
        pub use #root::markup::{Failed, RetryableStatus, Unrefusable};

        /// The marker of a function that its author has not written: it warns when it is
        /// built, and fails when it is run.
        pub use #root::unwritten;

        /// Why an aggregate's `restore` refuses a snapshot: a diagnostic key
        /// and its args, never text.
        pub use #root::markup::Report;

        /// What a policy's reaction returns, built by value. A message is built by the
        /// function of its name, which its aggregate's `<Aggregate>Outputs` has, with a
        /// root of that aggregate (`AggregateRoot`: `of` a UUID, or `natural` from a key)
        /// where no field of it names its stream: a step for each field, then `send()`.
        /// A fact that any aggregate may take has its own `<Fact>Outputs`, and the root
        /// says for whom it is. A message that is there whole goes by `send`, `send_to`
        /// and `send_to_any`. `delete` takes the root of the stream to delete. Each
        /// compiles only for what the policy's `sends` lists.
        pub use #root::markup::{AggregateRoot, Outputs};

        /// What `refused` builds its compensation with, as `Outputs` does a message: the
        /// function of a fact is on the followed aggregate's `<Aggregate>Compensations`.
        pub use #root::markup::Compensation;
    }
}

/// The window an AGGREGATE_HANDLES command's handler is handed and the
/// `Resolved` it answers through (decision 14.122), re-exported where a
/// component of `package` has such a command; nothing otherwise.
fn window_reexports(package: &Package) -> TokenStream {
    let windowed = (package.components.iter())
        .flat_map(|component| &component.inputs)
        .any(|input| input.conflict == angzarr_proto::v1::ConflictMode::AggregateHandles);
    if !windowed {
        return quote!();
    }
    let root = root();
    quote! {
        /// What an AGGREGATE_HANDLES command's handler is handed, the
        /// events after the command's expected sequence, and answers
        /// through: `window.resolve(events)`, the one way to the
        /// `Resolved` it returns.
        pub use #root::markup::{Resolved, Window};
    }
}

/// What the functions of a reactor name besides what every layer re-exports: its context
/// and its verdict.
fn reactor_reexports() -> TokenStream {
    let root = root();
    quote! {
        /// What a reactor's function reads besides the event or the refusal: what
        /// a policy's reads, its key, the same each time it is handed the
        /// same, and a reactor's answer before each act: `Verdict::Deliver` to
        /// act, `Verdict::Skip` with what an act done already would have sent.
        pub use #root::markup::{ReactorContext, Verdict};
    }
}

/// [`reactor_reexports`] where a reactor is among `components`.
fn reexports_of<'a>(mut components: impl Iterator<Item = &'a Component>) -> TokenStream {
    let reactor = components.any(|c| c.kind == ComponentKind::Reactor);
    reactor.then(reactor_reexports).unwrap_or_default()
}

/// What the user's handlers read and fail with, under the domain layer's
/// names, so a user file imports only `crate::aggregate`: the runtime's
/// contexts and its `Failed`, `Unrefusable` and `RetryableStatus`
/// re-exported ([`handler_reexports`]), and `Bug`, a
/// defect: a diagnostic key and its args, never text (decision 14.37).
fn handler_context() -> TokenStream {
    let root = root();
    let reexports = handler_reexports();
    quote! {
        #reexports

        /// A bug: a defect, never a business answer. The other class a
        /// handler fails with besides a typed refusal. A command handler
        /// fails with it as
        /// `Failed::Bug` (`Err(Bug::new("key").arg(..))?`), a fact handler,
        /// a policy and a projector as their `Err`, since what they handle
        /// already happened. A diagnostic key and its args, never text; it
        /// goes out as ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, the key its
        /// `cause`, and the runtime alerts it and dead-letters the input at
        /// once; or, marked `retryable` (a dependency down for now), under
        /// the status the handler picks: an event is tried again, ever more
        /// slowly, until it is handled, and a client is answered after a few
        /// tries.
        #[derive(Clone, Debug, PartialEq, Eq)]
        pub struct Bug {
            pub key: &'static str,
            pub args: Vec<(&'static str, String)>,
            /// The status it is retried under, when the handler marks it
            /// retryable; `None`, a bug dead-lettered at once.
            pub retryable: Option<#root::markup::RetryableStatus>,
            /// Whether it says that the author wrote no answer
            /// ([`Bug::unwritten`]): it fails UNIMPLEMENTED.
            unwritten: bool,
        }

        impl Bug {
            /// A bug keyed `key`, with no args yet, not retryable.
            pub fn new(key: &'static str) -> Bug {
                Bug { key, args: Vec::new(), retryable: None, unwritten: false }
            }

            /// What a handler fails with on an event of type `event_type`
            /// that its author wrote no answer to: UNIMPLEMENTED, keyed
            /// `answer-unwritten`, dead-lettered until the answer is written.
            pub fn unwritten(event_type: &'static str) -> Bug {
                let bug = Bug::new("answer-unwritten").arg("event_type", event_type);
                Bug { unwritten: true, ..bug }
            }

            /// This bug with the arg `name` set to `value`.
            ///
            /// **The value outlives the stream**: it goes to the log and into dead
            /// letters, other streams' too, and stays there when the stream is
            /// deleted. Give ids, and never a person's data.
            pub fn arg(mut self, name: &'static str, value: impl ToString) -> Bug {
                self.args.push((name, value.to_string()));
                self
            }

            /// This bug marked retryable under `status`: `Unavailable`,
            /// resend (the dependency is down for now); `DeadlineExceeded`,
            /// resend only if the work is idempotent; `ResourceExhausted`,
            /// wait longer before resending.
            pub fn retryable(mut self, status: #root::markup::RetryableStatus) -> Bug {
                self.retryable = Some(status);
                self
            }
        }

        /// Its key and its args, never English.
        impl ::std::fmt::Display for Bug {
            fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                ::angzarr_embedded::coded_diagnostic::display(self, f)
            }
        }

        impl ::std::error::Error for Bug {}

        impl ::angzarr_embedded::coded_diagnostic::Diagnostic for Bug {
            fn code(&self) -> &str {
                self.key
            }

            fn args(&self) -> Vec<(&str, ::angzarr_embedded::coded_diagnostic::Arg)> {
                self.args
                    .iter()
                    .map(|(name, value)| (*name, value.as_str().into()))
                    .collect()
            }
        }

        /// What a function that has the marker `unwritten!` fails with.
        impl #root::Unwritten for Bug {
            fn unwritten(at: &'static str) -> Bug {
                let bug = Bug::new("answer-unwritten").arg("at", at);
                Bug { unwritten: true, ..bug }
            }
        }

        /// What a handler asked for and cannot be read (`ctx.event::<T>()?`).
        impl ::core::convert::From<#root::PayloadError> for Bug {
            fn from(cause: #root::PayloadError) -> Bug {
                Bug::new("event-unreadable").arg("cause", cause)
            }
        }

        /// A compensation without a field that it must have: a bug that names both.
        impl ::core::convert::From<#root::WireError> for Bug {
            fn from(cause: #root::WireError) -> Bug {
                Bug::new("field-missing").arg("cause", cause)
            }
        }

        /// A command handler's bug, as it fails: `Failed::Bug`, or
        /// `Failed::RetryableBug` under its status when it is retryable.
        impl ::core::convert::From<Bug> for Failed<Unrefusable> {
            fn from(bug: Bug) -> Self {
                match bug.retryable {
                    Some(status) => Failed::retryable_bug(status, &bug),
                    None => Failed::bug(&bug),
                }
            }
        }

        /// A fact handler's, a projector's, a policy's or a process
        /// manager's failure: the router's `Bug`,
        /// under this bug's key and args, retryable under its status when
        /// it is (a fact or an event is never refused, so a bug is its one
        /// failure).
        impl ::core::convert::From<Bug> for #root::markup::Bug {
            fn from(bug: Bug) -> Self {
                let args = bug.args.into_iter().map(|(name, value)| (name.to_string(), value));
                if bug.unwritten {
                    return #root::markup::Bug::unimplemented(bug.key, args);
                }
                match bug.retryable {
                    Some(status) => #root::markup::Bug::retryable(status, bug.key, args),
                    None => #root::markup::Bug::coded(bug.key, args),
                }
            }
        }
    }
}

/// A typed refusal as a diagnostic (decision 14.50): its code
/// [`refusal_key`] of the message's full name and, when it declares a
/// nested `Reason` enum as its `reason` field, the reason's wire name; its
/// args the fields that are set, each by its proto name (see
/// [`field_arg`]).
fn refusal_diagnostic(message: &MessageDescriptor, at: &Layer) -> TokenStream {
    let name = ident(&message_name(message));
    let code = match refusal_reason(message) {
        Some(e) => {
            let ty = ident(&enum_name(&e));
            let arms = e.values().filter(|v| v.number() != 0).map(|v| {
                let variant = variant(wire_name(&e, v.name()));
                let key = refusal_key(message.full_name(), Some(wire_name(&e, v.name())));
                quote!(#ty::#variant => #key)
            });
            quote!(match self.reason { #(#arms),* })
        }
        _ => {
            let key = refusal_key(message.full_name(), None);
            quote!(#key)
        }
    };
    let args: Vec<TokenStream> = message.fields().filter_map(|f| field_arg(&f, at)).collect();
    let args = if args.is_empty() {
        quote!(Vec::new())
    } else {
        quote! {
            let mut args = Vec::new();
            #(#args)*
            args
        }
    };
    quote! {
        /// A bug of the handler refusing with this, as it fails:
        /// `Failed::Bug`, or `Failed::RetryableBug` under its status when
        /// it is retryable.
        impl ::core::convert::From<Bug> for Failed<#name> {
            fn from(bug: Bug) -> Self {
                match bug.retryable {
                    Some(status) => Failed::retryable_bug(status, &bug),
                    None => Failed::bug(&bug),
                }
            }
        }

        /// This refusal, packed as the kernel answers it.
        impl ::core::convert::From<#name> for ::angzarr_embedded::markup::TypedRefusal {
            fn from(refusal: #name) -> Self {
                ::angzarr_embedded::markup::TypedRefusal::of(refusal)
            }
        }

        /// Its code and its args, never English.
        impl ::std::fmt::Display for #name {
            fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                ::angzarr_embedded::coded_diagnostic::display(self, f)
            }
        }

        impl ::angzarr_embedded::coded_diagnostic::Diagnostic for #name {
            fn code(&self) -> &str {
                #code
            }

            fn args(&self) -> Vec<(&str, ::angzarr_embedded::coded_diagnostic::Arg)> {
                #args
            }
        }
    }
}

/// What a command naming several `refuses` types refuses with: one of
/// them, each `From` its type, its diagnostic the chosen one's, and
/// `Into<TypedRefusal>`, the chosen one packed, as the kernel answers it.
/// Each variant boxes its refusal (owner's ruling), so the
/// choice, and a `Failed` of it, is the same small size however large a
/// refusal message grows, and a handler's `Result` stays under clippy's
/// `result_large_err` bound.
fn refusal_choice(input: &crate::model::Input) -> TokenStream {
    let name = format_ident!("{}", refusal_choice_name(&input.message));
    let types: Vec<syn::Ident> = input
        .refuses
        .iter()
        .map(|r| ident(&message_name(r)))
        .collect();
    let doc = format!(
        " What {} refuses with: one of its refuses types.",
        input.message.name()
    );
    quote! {
        #[doc = #doc]
        #[derive(Clone, Debug, PartialEq)]
        pub enum #name { #(#types(::std::boxed::Box<#types>)),* }

        #(
            impl From<#types> for #name {
                fn from(refusal: #types) -> Self {
                    #name::#types(::std::boxed::Box::new(refusal))
                }
            }
        )*

        /// The chosen refusal, packed as the kernel answers it.
        impl ::core::convert::From<#name> for ::angzarr_embedded::markup::TypedRefusal {
            fn from(choice: #name) -> Self {
                match choice {
                    #(#name::#types(refusal) => ::angzarr_embedded::markup::TypedRefusal::of(*refusal),)*
                }
            }
        }

        /// A refusal that a client was answered, as the one of these it is.
        impl ::angzarr_embedded::markup::Refusals for #name {
            fn read(
                refusal: &::angzarr_embedded::Any,
            ) -> Result<Option<Self>, ::angzarr_embedded::PayloadError> {
                Ok(None #(.or(<#types as ::angzarr_embedded::markup::Refusals>::read(refusal)?.map(Self::from)))*)
            }
        }

        /// A bug of the handler refusing with this, as it fails:
        /// `Failed::Bug`, or `Failed::RetryableBug` under its status when
        /// it is retryable.
        impl ::core::convert::From<Bug> for Failed<#name> {
            fn from(bug: Bug) -> Self {
                match bug.retryable {
                    Some(status) => Failed::retryable_bug(status, &bug),
                    None => Failed::bug(&bug),
                }
            }
        }

        impl ::std::fmt::Display for #name {
            fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                match self {
                    #(#name::#types(refusal) => ::std::fmt::Display::fmt(refusal, f),)*
                }
            }
        }

        impl ::angzarr_embedded::coded_diagnostic::Diagnostic for #name {
            fn code(&self) -> &str {
                match self {
                    #(#name::#types(refusal) => ::angzarr_embedded::coded_diagnostic::Diagnostic::code(&**refusal),)*
                }
            }

            fn args(&self) -> Vec<(&str, ::angzarr_embedded::coded_diagnostic::Arg)> {
                match self {
                    #(#name::#types(refusal) => ::angzarr_embedded::coded_diagnostic::Diagnostic::args(&**refusal),)*
                }
            }
        }
    }
}

/// The statement pushing `field` onto a refusal's args when it is set:
/// a proto3 `optional` one when it is `Some`, any other always. An
/// integer is its number, a string itself, an enum its value's wire
/// name ([`wire_name`]), bytes their lower-case hex, a bool or a float
/// its Rust text. A message, list or map field is not an arg (`None`).
fn field_arg(field: &FieldDescriptor, at: &Layer) -> Option<TokenStream> {
    if field.is_list()
        || field.is_map()
        || field.containing_oneof().is_some_and(|o| !o.is_synthetic())
    {
        return None;
    }
    let arg = quote!(::angzarr_embedded::coded_diagnostic::Arg);
    let value = match field.kind() {
        Kind::Message(_) => return None,
        Kind::Enum(e) => {
            let ty = at.domain(e.package_name(), &enum_name(&e));
            let arms = e.values().filter(|v| v.number() != 0).map(|v| {
                let variant = variant(wire_name(&e, v.name()));
                let wire = wire_name(&e, v.name());
                quote!(#ty::#variant => #wire)
            });
            quote!(#arg::from(match value { #(#arms),* }))
        }
        Kind::String => quote!(#arg::from(value.as_str())),
        Kind::Bytes => quote! {
            #arg::from(value.iter().map(|b| format!("{b:02x}")).collect::<String>())
        },
        Kind::Bool | Kind::Float | Kind::Double => quote!(#arg::from(value.to_string())),
        _ => quote!(#arg::from(*value)),
    };
    let name = prost_field(field.name());
    let proto = field.name();
    Some(
        if field.containing_oneof().is_some_and(|o| o.is_synthetic()) {
            quote! {
                if let Some(value) = &self.#name {
                    args.push((#proto, #value));
                }
            }
        } else {
            quote! {
                let value = &self.#name;
                args.push((#proto, #value));
            }
        },
    )
}

/// An enum of `messages`, one variant each, named as its type, with a
/// `From` of each type and its `Payload`: the aggregate's one nameable payload
/// set, which the adapters' `Aggregate` names as its `Command` and
/// `Event`. Its `Payload` stands on markup's public functions, so
/// writing the enum by hand is writing the same code.
fn plain_enum(name: &syn::Ident, messages: &[MessageDescriptor], doc: &str) -> TokenStream {
    let variants: Vec<(syn::Ident, TokenStream)> = messages
        .iter()
        .map(|m| {
            let v = ident(&message_name(m));
            (v.clone(), quote!(#v))
        })
        .collect();
    typed_enum(name, &variants, doc)
}

/// [`plain_enum`] of variants each named as its type, each type at the
/// path given: a type of another package's layer at that layer's.
fn typed_enum(name: &syn::Ident, variants: &[(syn::Ident, TokenStream)], doc: &str) -> TokenStream {
    let froms = variants.iter().map(|(v, ty)| {
        quote! {
            impl From<#ty> for #name {
                fn from(value: #ty) -> Self {
                    #name::#v(value)
                }
            }
        }
    });
    let payload = typed_payload(name, variants);
    let arms = variants.iter().map(|(v, ty)| quote!(#v(#ty)));
    quote! {
        #[doc = #doc]
        #[derive(Clone, Debug, PartialEq)]
        pub enum #name { #(#arms),* }

        #(#froms)*

        #payload
    }
}

/// An aggregate's events as a policy's source (`markup::EventSource` on
/// `<Component>Event`): its aggregate and the full names of its events, as its
/// adapter's. What a policy's adapter names as its source, so a policy
/// generated in another crate reads it through this layer alone (decision
/// 14.153).
fn event_source(component: &crate::model::Component) -> TokenStream {
    let name = format_ident!("{}Event", component.name);
    let root = root();
    let aggregate = &component.aggregate;
    let events = component.events.iter().map(|e| e.full_name().to_string());
    quote! {
        impl #root::markup::EventSource for #name {
            const AGGREGATE: &'static str = #aggregate;

            fn event_types() -> Vec<String> {
                vec![#(#events.to_string()),*]
            }
        }
    }
}

/// An aggregate's facts as one choice (`<Aggregate>Fact`), when it takes any: one
/// variant per fact, each `From` its type; a `Payload`, the adapters'
/// `Aggregate`'s `Fact`, which the kernel decodes.
fn fact_enum(component: &crate::model::Component) -> TokenStream {
    let Some(name) = crate::scaffold::fact_choice(component) else {
        return quote!();
    };
    let name = format_ident!("{name}");
    let facts: Vec<syn::Ident> = component
        .inputs
        .iter()
        .filter(|i| i.fact)
        .map(|i| ident(i.message.name()))
        .collect();
    let doc = format!(
        " A fact of {}: the facts the kernel decodes for it.",
        component.name
    );
    let payload = payload(&name, &facts);
    quote! {
        #[doc = #doc]
        #[derive(Clone, Debug, PartialEq)]
        pub enum #name { #(#facts(#facts)),* }

        #(
            impl From<#facts> for #name {
                fn from(value: #facts) -> Self {
                    #name::#facts(value)
                }
            }
        )*

        #payload
    }
}

/// The choices of `sender`, a policy, as source for the layer `home`
/// ([`crate::scaffold::home`]; decisions 14.126, 14.140): `<Sender>Sends`, the
/// marker its answers' `Outputs` carry, `Sends<C>` for each command or fact its
/// `sends` lists, of any aggregate in `pool`, a fact that any may take and a
/// delete among them; and, when a command it sends can
/// be refused, `<Sender>Command`, exactly those that can, `<Sender>Refusal`,
/// exactly their refusals, and, of several, `<Sender>Compensation`
/// ([`refusal_choices`]). A type of another
/// package's layer is named at that layer's path in `paths`. An ingester, whom nobody
/// answers, has its client alone ([`ingest_client`]).
pub(crate) fn sender_choices(
    sender: &crate::model::Component,
    home: Home,
    pool: &[crate::model::Component],
    paths: &crate::Paths,
) -> Result<String, crate::CodegenError> {
    if sender.kind == ComponentKind::Ingester {
        let items = ingest_client::items(sender, home, pool, paths)?;
        return Ok(printed(items)?);
    }
    let doc = format!(
        " What {} sends, as its `sends` in the proto declares: the marker its `Outputs` carry.",
        sender.name
    );
    let marker = format_ident!("{}", sends_marker_name(sender));
    let marker = all_sends_marker(&marker, sender, home, pool, paths, &doc)?;
    let choices = refusal_choices(sender, home, pool, paths)?;
    Ok(printed(quote! {
        #marker

        #choices
    })?)
}

/// The marker `marker`, documented `doc`: `Sends<C>` for each command or
/// fact `sender`'s `sends` lists, of any aggregate in `pool` or for any to
/// take, for a delete it lists, and for `Unsendable`. A type `home`, the layer this is, does not hold is named
/// at its package's domain path, which `paths` must give.
fn all_sends_marker(
    marker: &syn::Ident,
    sender: &crate::model::Component,
    home: Home,
    pool: &[crate::model::Component],
    paths: &crate::Paths,
    doc: &str,
) -> Result<TokenStream, crate::CodegenError> {
    let root = root();
    let own = crate::common::sent(sender, pool).map(|(_, input)| &input.message);
    let mut sent = (own.chain(&sender.shared))
        .map(|message| at_home(message, home, paths))
        .collect::<Result<Vec<_>, _>>()?;
    if sender.deletes() {
        sent.push(quote!(#root::v1::DeleteStreamRequest));
    }
    Ok(quote! {
        #[doc = #doc]
        pub enum #marker {}

        #(impl #root::markup::Sends<#sent> for #marker {})*
        impl #root::markup::Sends<#root::markup::Unsendable> for #marker {}
    })
}

/// `message`'s domain type as the layer `home` names it: its name in its
/// package's own layer, else at its package's domain path in `paths`,
/// refused where `paths` gives none.
pub(crate) fn at_home(
    message: &MessageDescriptor,
    home: Home,
    paths: &crate::Paths,
) -> Result<TokenStream, crate::CodegenError> {
    layer_item(message, &message_name(message), home, paths)
}

/// The item `local` of the layer of `of`'s package as the layer `home`
/// names it: bare in its own layer, else at that package's domain path in
/// `paths`, refused, naming `of`, where `paths` gives none.
pub(crate) fn layer_item(
    of: &MessageDescriptor,
    local: &str,
    home: Home,
    paths: &crate::Paths,
) -> Result<TokenStream, crate::CodegenError> {
    let name = ident(local);
    let package = of.package_name();
    if home.holds(package) {
        return Ok(quote!(#name));
    }
    let path = paths
        .domain
        .get(package)
        .ok_or_else(|| crate::error::UseError::NoDomainPath {
            package: package.to_string(),
            message: of.full_name().to_string(),
        })?;
    Ok(quote!(#path::#name))
}

/// [`at_home`] as the text a signature carries: the path without spacing.
pub(crate) fn at_home_text(
    message: &MessageDescriptor,
    home: Home,
    paths: &crate::Paths,
) -> Result<String, crate::CodegenError> {
    Ok(at_home(message, home, paths)?.to_string().replace(' ', ""))
}

/// `<Sender>Command` and `<Sender>Refusal` of [`sender_choices`], when a
/// command `sender` sends can be refused: exactly the commands that can, and
/// exactly the refusal messages they name, each once. `read` reads both from the
/// refused answer. Matching either is exhaustive, so an arm missing
/// from the callback does not compile. Beside them, when `sender` may
/// compensate with one of several facts, their choice,
/// `<Sender>Compensation`.
fn refusal_choices(
    sender: &crate::model::Component,
    home: Home,
    pool: &[crate::model::Component],
    paths: &crate::Paths,
) -> Result<TokenStream, crate::CodegenError> {
    let Some(name) = crate::scaffold::refusal_choice(sender, pool) else {
        return Ok(quote!());
    };
    let name = format_ident!("{name}");
    let command = format_ident!("{}", crate::scaffold::sent_command_name(sender));
    let typed =
        |message: &MessageDescriptor| -> Result<(syn::Ident, TokenStream), crate::CodegenError> {
            Ok((
                ident(&message_name(message)),
                at_home(message, home, paths)?,
            ))
        };
    let commands = crate::common::returnable(sender, pool).map(|i| i.message.clone());
    let commands: Vec<MessageDescriptor> = commands.collect();
    let refusals = crate::common::sent_refusal_messages(sender, pool);
    // Each an arm named after its message, of whatever package.
    for arms in [&commands, &refusals] {
        let named = arms.iter();
        let named = named.map(|m| (m.full_name().to_string(), message_name(m)));
        crate::model::refuse_taken(&named.collect::<Vec<_>>())?;
    }
    let commands = commands.iter().map(typed).collect::<Result<Vec<_>, _>>()?;
    let refusals = refusals.iter().map(typed).collect::<Result<Vec<_>, _>>()?;
    let command_doc = format!(
        " A command {} sends that can be refused: what its refusal callback is handed.",
        sender.name
    );
    let commands = typed_enum(&command, &commands, &command_doc);
    let refusal = returned_choice(&name, &command, &refusals, sender);
    let compensation = match crate::scaffold::compensation_choice(sender, pool) {
        Some(name) => {
            let facts = crate::common::compensations(sender, pool)
                .map(typed)
                .collect::<Result<Vec<_>, _>>()?;
            let doc = format!(
                " What {} may compensate a refusal with: a fact of the aggregate it follows.",
                sender.name
            );
            typed_enum(&format_ident!("{name}"), &facts, &doc)
        }
        None => quote!(),
    };
    Ok(quote! {
        #commands

        #refusal

        #compensation
    })
}

/// A policy's `<Policy>Refusal`, `name`: an arm of each of `refusals`, and its
/// `read`.
fn returned_choice(
    name: &syn::Ident,
    command: &syn::Ident,
    refusals: &[(syn::Ident, TokenStream)],
    policy: &crate::model::Component,
) -> TokenStream {
    let doc = format!(
        " Why a command {} sent was refused: what its one refusal callback is handed.",
        policy.name
    );
    let root = root();
    let m = quote!(#root::markup);
    let arms = refusals.iter().map(|(v, ty)| quote!(#v(#ty)));
    let read = refusals.iter().map(|(v, ty)| {
        quote! {
            if let Some(value) = #m::decode_message::<#ty>(refused.refusal_object())
                .map_err(|_| Bug::new("refusal-unknown"))?
            {
                return Ok((command, #name::#v(::std::sync::Arc::unwrap_or_clone(value))));
            }
        }
    });
    quote! {
        #[doc = #doc]
        #[derive(Clone, Debug, PartialEq)]
        pub enum #name {
            #(#arms,)*
        }

        impl #name {
            /// The refused command and its refusal, read from what the
            /// policy's refusal callback is handed. A bug when it holds
            /// neither as the policy's: the kernel hands the callback only
            /// a refusal of a command the policy sent.
            pub fn read(refused: &Refused) -> Result<(#command, #name), Bug> {
                use #root::Payload as _;
                let command = #command::from_any(refused.command_payload())
                    .map_err(|_| Bug::new("refused-command-unknown"))?;
                #(#read)*
                Err(Bug::new("refusal-unknown"))
            }
        }
    }
}

/// The name of `policy`'s sends marker, `<Policy>Sends`: the type its
/// reactions' `Outputs` carry.
pub(crate) fn sends_marker_name(policy: &crate::model::Component) -> String {
    format!("{}Sends", policy.name)
}

/// The `Payload` of the enum `name` of `variants`: each variant packed as
/// its message, each type read back by its type URL, any other refused as
/// the kernel's unknown type, and the types listed.
fn payload(name: &syn::Ident, variants: &[syn::Ident]) -> TokenStream {
    let typed: Vec<(syn::Ident, TokenStream)> =
        variants.iter().map(|v| (v.clone(), quote!(#v))).collect();
    typed_payload(name, &typed)
}

/// [`payload`] of variants each holding the type at its path.
fn typed_payload(name: &syn::Ident, typed: &[(syn::Ident, TokenStream)]) -> TokenStream {
    let root = root();
    let m = quote!(#root::markup);
    let variants: Vec<&syn::Ident> = typed.iter().map(|(v, _)| v).collect();
    let types: Vec<&TokenStream> = typed.iter().map(|(_, ty)| ty).collect();
    quote! {
        impl #root::Payload for #name {
            fn into_any(self) -> #root::Any {
                match self { #(#name::#variants(value) => #m::pack_message(value),)* }
            }

            fn from_any(any: &#root::Any) -> Result<Self, #root::PayloadError> {
                #(
                    if let Some(value) = #m::decode_message::<#types>(any)? {
                        return Ok(#name::#variants(::std::sync::Arc::unwrap_or_clone(value)));
                    }
                )*
                Err(#root::PayloadError::UnknownType {
                    type_url: any.type_url.clone(),
                })
            }

            fn type_urls() -> Vec<String> {
                [#(#m::type_url_of::<#types>()),*].to_vec()
            }
        }
    }
}

fn enumeration(e: &EnumDescriptor) -> TokenStream {
    let name = ident(&enum_name(e));
    let values: Vec<(syn::Ident, i32)> = e
        .values()
        .filter(|v| v.number() != 0)
        .map(|v| (variant(wire_name(e, v.name())), v.number()))
        .collect();
    let variants = values.iter().map(|(v, _)| v);
    let into = values.iter().map(|(v, n)| quote!(#name::#v => #n));
    let from = values.iter().map(|(v, n)| quote!(#n => Ok(#name::#v)));
    quote! {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum #name { #(#variants),* }

        impl From<#name> for i32 {
            fn from(value: #name) -> i32 {
                match value { #(#into),* }
            }
        }

        impl TryFrom<i32> for #name {
            type Error = i32;

            fn try_from(value: i32) -> Result<Self, i32> {
                match value {
                    #(#from,)*
                    other => Err(other),
                }
            }
        }
    }
}

/// Each id newtype the package's messages declare (`id_type` on a UUID
/// field), once: angzarr-proto's `Uuid` under the name, with its
/// conversions both ways and its text (canonical hyphenated, as `Uuid`'s).
fn id_types(package: &Package) -> TokenStream {
    let root = root();
    let uuid = quote!(#root::v1::Uuid);
    let mut seen: Vec<String> = Vec::new();
    let mut items = TokenStream::new();
    for field in package.messages.iter().flat_map(|m| m.fields()) {
        let Some(id) = crate::options::id_type(&field) else {
            continue;
        };
        if seen.contains(&id) {
            continue;
        }
        let doc = format!(" An id: a UUID, as `{}` holds it.", field.full_name());
        let name = ident(&id);
        items.extend(quote! {
            #[doc = #doc]
            #[derive(Clone, Debug, Default, PartialEq)]
            pub struct #name(pub #uuid);

            impl From<#uuid> for #name {
                fn from(value: #uuid) -> Self {
                    #name(value)
                }
            }

            impl From<#name> for #uuid {
                fn from(value: #name) -> Self {
                    value.0
                }
            }

            impl ::std::fmt::Display for #name {
                fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                    ::std::fmt::Display::fmt(&self.0, f)
                }
            }

            impl ::std::str::FromStr for #name {
                type Err = #root::ids::UuidError;

                fn from_str(s: &str) -> Result<Self, Self::Err> {
                    s.parse().map(#name)
                }
            }
        });
        seen.push(id);
    }
    items
}

/// Whether `message`'s domain type has a `Default` ([`defaultable`]).
pub(crate) fn has_default(message: &MessageDescriptor) -> bool {
    defaultable(message, &mut Vec::new())
}

/// Whether every field of `message` has a `Default`, so its domain type
/// derives one: not a singular enum (closed: its zero is no value), nor a
/// oneof's choice, nor a singular message without one. `visiting` breaks
/// a cycle of singular messages, which has none.
fn defaultable(message: &MessageDescriptor, visiting: &mut Vec<String>) -> bool {
    if visiting.iter().any(|v| v == message.full_name()) {
        return false;
    }
    visiting.push(message.full_name().to_string());
    let all = message.fields().all(|f| {
        if f.is_list() || f.is_map() {
            return true;
        }
        match f.containing_oneof() {
            Some(o) if o.is_synthetic() => return true,
            Some(_) => return false,
            None => {}
        }
        match f.kind() {
            Kind::Enum(_) => false,
            // Timestamp, Duration, UUID, Cover and Sequence, held as they are, are scalars
            // all through: defaultable, as every other message of such
            // fields is.
            Kind::Message(m) => defaultable(&m, visiting),
            _ => true,
        }
    });
    visiting.pop();
    all
}

/// The fields of `message`'s domain type, each oneof as one, and the choice that
/// each oneof is.
fn fields_of(message: &MessageDescriptor, at: &Layer) -> (Vec<Field>, TokenStream) {
    let mut fields: Vec<Field> = Vec::new();
    let mut choices = TokenStream::new();
    for f in message.fields() {
        match f.containing_oneof() {
            Some(oneof) if !oneof.is_synthetic() => {
                if fields.iter().any(|known| known.proto_name == oneof.name()) {
                    continue;
                }
                let (field, choice) = Field::choice(&oneof, at);
                fields.push(field);
                choices.extend(choice);
            }
            _ => fields.push(Field::of(&f, at)),
        }
    }
    (fields, choices)
}

fn structure(message: &MessageDescriptor, at: &Layer) -> TokenStream {
    let root = root();
    let name = ident(&message_name(message));
    let wire = at.wire_type(message);
    let full = message.full_name();
    let (fields, choices) = fields_of(message, at);
    let decls = fields.iter().map(|f| {
        let (n, ty) = (&f.name, f.shape.domain_type());
        quote!(pub #n: #ty)
    });
    let to = fields.iter().map(|f| {
        let n = &f.name;
        let value = f.shape.encoded(quote!(value.#n));
        quote!(#n: #value)
    });
    let from = fields.iter().map(|f| {
        let n = &f.name;
        let value = f.shape.decoded(quote!(value.#n), full, &f.proto_name);
        quote!(#n: #value)
    });
    let param = if fields.is_empty() {
        quote!(_value)
    } else {
        quote!(value)
    };
    let derives = if defaultable(message, &mut Vec::new()) {
        quote!(#[derive(Clone, Debug, Default, PartialEq)])
    } else {
        quote!(#[derive(Clone, Debug, PartialEq)])
    };
    quote! {
        #derives
        pub struct #name { #(#decls),* }

        impl From<#name> for #wire {
            fn from(#param: #name) -> Self {
                #wire { #(#to),* }
            }
        }

        impl TryFrom<#wire> for #name {
            type Error = #root::WireError;

            fn try_from(#param: #wire) -> Result<Self, Self::Error> {
                Ok(#name { #(#from),* })
            }
        }

        #choices
    }
}

/// One field: its Rust name, its proto name (for errors) and its shape.
struct Field {
    name: syn::Ident,
    proto_name: String,
    shape: Shape,
}

impl Field {
    fn of(field: &FieldDescriptor, at: &Layer) -> Field {
        let shape = if field.is_map() {
            let Kind::Message(entry) = field.kind() else {
                unreachable!("a map field's kind is its entry message")
            };
            Shape::Map(
                Elem::of(&entry.map_entry_key_field(), at).domain_type(),
                Elem::of(&entry.map_entry_value_field(), at),
            )
        } else if field.is_list() {
            Shape::Repeated(Elem::of(field, at))
        } else if field.containing_oneof().is_some_and(|o| o.is_synthetic()) {
            Shape::Optional(Elem::of(field, at))
        } else {
            Shape::Single(Elem::of(field, at))
        };
        Field {
            name: prost_field(field.name()),
            proto_name: field.name().to_string(),
            shape,
        }
    }

    /// The field holding `oneof`'s choice, and the choice: an enum of a
    /// variant per arm, named after the message and the oneof.
    fn choice(oneof: &prost_reflect::OneofDescriptor, at: &Layer) -> (Field, TokenStream) {
        let name = ident(&choice_name(oneof));
        let arms: Vec<ChoiceArm> = oneof
            .fields()
            .map(|f| ChoiceArm {
                variant: prost_type(f.name()),
                proto_name: f.name().to_string(),
                elem: Elem::of(&f, at),
            })
            .collect();
        let variants = arms.iter().map(|a| {
            let (v, ty) = (&a.variant, a.elem.domain_type());
            quote!(#v(#ty))
        });
        let doc = format!(" The choice of `{}`: one of its arms.", oneof.full_name());
        let declaration = quote! {
            #[doc = #doc]
            #[derive(Clone, Debug, PartialEq)]
            pub enum #name { #(#variants),* }
        };
        let field = Field {
            name: prost_field(oneof.name()),
            proto_name: oneof.name().to_string(),
            shape: Shape::Choice {
                aggregate: name,
                wire: at.wire_choice(oneof),
                arms,
            },
        };
        (field, declaration)
    }
}

/// One arm of a oneof: its variant, in the aggregate choice and prost's, its
/// proto name and its value.
struct ChoiceArm {
    variant: syn::Ident,
    proto_name: String,
    elem: Elem,
}

/// What one value of a field is.
enum Elem {
    /// A scalar: the same Rust type on both sides.
    Scalar(TokenStream),
    /// A message held as its own type on both sides: angzarr-proto's `Uuid`,
    /// `Cover` or `Sequence`.
    AsIs(TokenStream),
    /// An instant or a duration, jiff's; prost-types' on the wire.
    Time(TokenStream),
    /// An id newtype of angzarr-proto's `Uuid` (`id_type`).
    Id(TokenStream),
    /// An aggregate enum; `i32` on the wire.
    Enum(TokenStream),
    /// An aggregate message, and its wire type.
    Message(TokenStream, TokenStream),
}

impl Elem {
    fn of(field: &FieldDescriptor, at: &Layer) -> Elem {
        let root = root();
        match field.kind() {
            Kind::Message(m) if m.full_name() == TIMESTAMP => Elem::Time(quote!(#root::Timestamp)),
            Kind::Message(m) if m.full_name() == DURATION => {
                Elem::Time(quote!(#root::SignedDuration))
            }
            Kind::Message(m) if m.full_name() == UUID => match crate::options::id_type(field) {
                Some(id) => Elem::Id(at.domain(field.parent_message().package_name(), &id)),
                None => Elem::AsIs(quote!(#root::v1::Uuid)),
            },
            Kind::Message(m) if m.full_name() == COVER => Elem::AsIs(quote!(#root::v1::Cover)),
            Kind::Message(m) if m.full_name() == SEQUENCE => {
                Elem::AsIs(quote!(#root::v1::Sequence))
            }
            Kind::Message(m) => Elem::Message(
                at.domain(m.package_name(), &message_name(&m)),
                at.wire_type(&m),
            ),
            Kind::Enum(e) => Elem::Enum(at.domain(e.package_name(), &enum_name(&e))),
            Kind::Double => Elem::Scalar(quote!(f64)),
            Kind::Float => Elem::Scalar(quote!(f32)),
            Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => Elem::Scalar(quote!(i32)),
            Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => Elem::Scalar(quote!(i64)),
            Kind::Uint32 | Kind::Fixed32 => Elem::Scalar(quote!(u32)),
            Kind::Uint64 | Kind::Fixed64 => Elem::Scalar(quote!(u64)),
            Kind::Bool => Elem::Scalar(quote!(bool)),
            Kind::String => Elem::Scalar(quote!(String)),
            Kind::Bytes => Elem::Scalar(quote!(Vec<u8>)),
        }
    }

    fn domain_type(&self) -> TokenStream {
        match self {
            Elem::Scalar(ty) | Elem::AsIs(ty) | Elem::Time(ty) | Elem::Id(ty) | Elem::Enum(ty) => {
                ty.clone()
            }
            Elem::Message(ty, _) => ty.clone(),
        }
    }

    /// The function taking one aggregate value to its wire value, or `None`
    /// where the two are one type.
    fn wire_fn(&self) -> Option<TokenStream> {
        let root = root();
        match self {
            Elem::Scalar(_) | Elem::AsIs(_) => None,
            Elem::Time(_) => Some(quote!(#root::WireTime::of)),
            Elem::Id(_) => Some(quote!(#root::v1::Uuid::from)),
            Elem::Enum(_) => Some(quote!(i32::from)),
            Elem::Message(_, w) => Some(quote!(#w::from)),
        }
    }

    /// `value`, one wire value, as its aggregate value (`?` refusing what the
    /// domain type cannot hold), `field` naming it in a refusal.
    fn decoded_one(&self, value: TokenStream, message: &str, field: &str) -> TokenStream {
        let root = root();
        match self {
            Elem::Scalar(_) | Elem::AsIs(_) => value,
            Elem::Time(_) => {
                let not_a_time = not_a_time(message, field);
                quote!(#root::WireTime::time(&#value).ok_or(#not_a_time)?)
            }
            Elem::Id(id) => quote!(#id::from(#value)),
            Elem::Enum(e) => quote! {
                #e::try_from(#value).map_err(|value| #root::WireError::UnknownEnum {
                    message: #message, field: #field, value
                })?
            },
            Elem::Message(d, _) => quote!(#d::try_from(#value)?),
        }
    }
}

/// The refusal of a value of `field` that is no time.
fn not_a_time(message: &str, field: &str) -> TokenStream {
    let root = root();
    quote!(#root::WireError::NotATime { message: #message, field: #field })
}

/// How a field holds its values.
enum Shape {
    /// One value. A message is required: the wire's absence is refused.
    Single(Elem),
    /// proto3 `optional`: `Option` on both sides.
    Optional(Elem),
    Repeated(Elem),
    /// A map, by its key's Rust type.
    Map(TokenStream, Elem),
    /// A oneof: the aggregate choice, prost's, and the arms. Required: an
    /// unset oneof is refused.
    Choice {
        aggregate: syn::Ident,
        wire: TokenStream,
        arms: Vec<ChoiceArm>,
    },
}

impl Shape {
    fn domain_type(&self) -> TokenStream {
        match self {
            Shape::Single(e) => e.domain_type(),
            Shape::Optional(e) => {
                let t = e.domain_type();
                quote!(Option<#t>)
            }
            Shape::Repeated(e) => {
                let t = e.domain_type();
                quote!(Vec<#t>)
            }
            Shape::Map(k, e) => {
                let t = e.domain_type();
                quote!(::std::collections::BTreeMap<#k, #t>)
            }
            Shape::Choice { aggregate, .. } => quote!(#aggregate),
        }
    }

    /// `value`, an aggregate value of this shape, as its wire value.
    fn encoded(&self, value: TokenStream) -> TokenStream {
        match self {
            Shape::Single(e @ (Elem::Scalar(_) | Elem::Enum(_))) => match e.wire_fn() {
                Some(f) => quote!(#f(#value)),
                None => value,
            },
            Shape::Single(e) => match e.wire_fn() {
                Some(f) => quote!(Some(#f(#value))),
                None => quote!(Some(#value)),
            },
            Shape::Optional(e) => match e.wire_fn() {
                Some(f) => quote!(#value.map(#f)),
                None => value,
            },
            Shape::Repeated(e) => match e.wire_fn() {
                Some(f) => quote!(#value.into_iter().map(#f).collect()),
                None => value,
            },
            Shape::Map(_, e) => match e.wire_fn() {
                Some(f) => quote!(#value.into_iter().map(|(k, v)| (k, #f(v))).collect()),
                None => value,
            },
            Shape::Choice {
                aggregate,
                wire,
                arms,
            } => {
                let arms = arms.iter().map(|a| {
                    let v = &a.variant;
                    let inner = match a.elem.wire_fn() {
                        Some(f) => quote!(#f(v)),
                        None => quote!(v),
                    };
                    quote!(#aggregate::#v(v) => #wire::#v(#inner))
                });
                quote!(Some(match #value { #(#arms),* }))
            }
        }
    }

    /// `value`, a wire value of this shape, as its aggregate value, refusing
    /// what the domain type cannot hold.
    fn decoded(&self, value: TokenStream, message: &str, field: &str) -> TokenStream {
        let root = root();
        let missing = quote! {
            #root::WireError::Missing { message: #message, field: #field }
        };
        let unknown = quote! {
            |value| #root::WireError::UnknownEnum { message: #message, field: #field, value }
        };
        let not_a_time = not_a_time(message, field);
        let one = |e: &Elem, v: TokenStream| e.decoded_one(v, message, field);
        match self {
            Shape::Single(e @ (Elem::Scalar(_) | Elem::Enum(_))) => one(e, value),
            Shape::Single(e) => one(e, quote!(#value.ok_or(#missing)?)),
            Shape::Optional(Elem::Scalar(_) | Elem::AsIs(_))
            | Shape::Repeated(Elem::Scalar(_) | Elem::AsIs(_))
            | Shape::Map(_, Elem::Scalar(_) | Elem::AsIs(_)) => value,
            Shape::Optional(Elem::Time(_)) => quote! {
                #value.map(|v| #root::WireTime::time(&v).ok_or(#not_a_time)).transpose()?
            },
            Shape::Repeated(Elem::Time(_)) => quote! {
                #value
                    .into_iter()
                    .map(|v| #root::WireTime::time(&v).ok_or(#not_a_time))
                    .collect::<Result<Vec<_>, _>>()?
            },
            Shape::Map(_, Elem::Time(_)) => quote! {
                #value
                    .into_iter()
                    .map(|(k, v)| #root::WireTime::time(&v).map(|v| (k, v)).ok_or(#not_a_time))
                    .collect::<Result<::std::collections::BTreeMap<_, _>, _>>()?
            },
            Shape::Optional(Elem::Id(id)) => quote!(#value.map(#id::from)),
            Shape::Optional(Elem::Enum(e)) => {
                quote!(#value.map(|v| #e::try_from(v).map_err(#unknown)).transpose()?)
            }
            Shape::Optional(Elem::Message(d, _)) => quote!(#value.map(#d::try_from).transpose()?),
            Shape::Repeated(Elem::Id(id)) => quote!(#value.into_iter().map(#id::from).collect()),
            Shape::Repeated(Elem::Enum(e)) => quote! {
                #value
                    .into_iter()
                    .map(|v| #e::try_from(v).map_err(#unknown))
                    .collect::<Result<Vec<_>, _>>()?
            },
            Shape::Repeated(Elem::Message(d, _)) => quote! {
                #value.into_iter().map(#d::try_from).collect::<Result<Vec<_>, _>>()?
            },
            Shape::Map(_, Elem::Id(id)) => {
                quote!(#value.into_iter().map(|(k, v)| (k, #id::from(v))).collect())
            }
            Shape::Map(_, Elem::Enum(e)) => quote! {
                #value
                    .into_iter()
                    .map(|(k, v)| #e::try_from(v).map(|v| (k, v)).map_err(#unknown))
                    .collect::<Result<::std::collections::BTreeMap<_, _>, _>>()?
            },
            Shape::Map(_, Elem::Message(d, _)) => quote! {
                #value
                    .into_iter()
                    .map(|(k, v)| #d::try_from(v).map(|v| (k, v)))
                    .collect::<Result<::std::collections::BTreeMap<_, _>, _>>()?
            },
            Shape::Choice {
                aggregate,
                wire,
                arms,
            } => {
                let arms = arms.iter().map(|a| {
                    let v = &a.variant;
                    let inner = a.elem.decoded_one(quote!(v), message, &a.proto_name);
                    quote!(#wire::#v(v) => #aggregate::#v(#inner))
                });
                quote!(match #value.ok_or(#missing)? { #(#arms),* })
            }
        }
    }
}

/// `name` as an identifier, escaped as prost escapes it (prost-build's
/// `sanitize_identifier`), so the generated code names prost's items: `_`
/// after a keyword no raw identifier may be (`self_`, `Self_`), raw where
/// it is any other Rust keyword (`r#type`), in any edition: `gen` is one in
/// that of 2024, and syn takes it for none.
pub(crate) fn ident(name: &str) -> syn::Ident {
    match name {
        "_" | "super" | "self" | "Self" | "extern" | "crate" => format_ident!("{name}_"),
        "gen" => syn::Ident::new_raw(name, Span::call_site()),
        digit if digit.starts_with(|c: char| c.is_ascii_digit()) => format_ident!("_{digit}"),
        _ => syn::parse_str::<syn::Ident>(name)
            .unwrap_or_else(|_| syn::Ident::new_raw(name, Span::call_site())),
    }
}

/// A field, a oneof, or a module of a message or a package, as prost names it
/// (prost-build's `to_snake`): `fooBar` as `foo_bar`. A domain type's field has
/// the same name.
pub(crate) fn prost_field(name: &str) -> syn::Ident {
    ident(&heck::ToSnakeCase::to_snake_case(name))
}

/// A message, a oneof's choice or an arm of it, as prost names it
/// (prost-build's `to_upper_camel`): `HTTPGet` as `HttpGet`.
pub(crate) fn prost_type(name: &str) -> syn::Ident {
    ident(&heck::ToUpperCamelCase::to_upper_camel_case(name))
}

/// The variant of an enum's value, `name` without the enum's own.
fn variant(name: &str) -> syn::Ident {
    ident(&camel(name))
}

/// `SHIPPED_LATE` as `ShippedLate`.
fn camel(screaming: &str) -> String {
    screaming
        .split('_')
        .filter(|w| !w.is_empty())
        .map(|w| {
            let lower = w.to_ascii_lowercase();
            let mut chars = lower.chars();
            chars
                .next()
                .map(|c| c.to_ascii_uppercase().to_string() + chars.as_str())
                .unwrap_or_default()
        })
        .collect()
}
