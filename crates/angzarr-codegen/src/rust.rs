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
//! a nested type is named after its enclosing messages, `Timestamp`,
//! `Duration` and angzarr's `UUID` and `Cover` are their own types on both
//! sides (a UUID declaring `id_type` its newtype), and another package's type is
//! that package's domain type, at its layer's path. A type derives
//! `Default` where every field has one.

use coded_diagnostic::code;
use proc_macro2::{Span, TokenStream};
use prost_reflect::{EnumDescriptor, FieldDescriptor, Kind, MessageDescriptor};
use quote::{format_ident, quote};

use crate::Paths;
use crate::common::{
    choice_name, enum_name, message_name, output_name, refusal_choice_name, refusal_key,
    refusal_reason, screaming, snake, upper_camel, wire_name,
};
use crate::model::{COVER, DURATION, Package, TIMESTAMP, UUID};
use crate::scaffold::Home;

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
            modules.push(ident(&snake(p.name())));
            parent = p.parent_message();
        }
        modules.reverse();
        quote!(#wire #(::#modules)*)
    }

    /// `message`'s prost type.
    fn wire_type(&self, message: &MessageDescriptor) -> TokenStream {
        let module = self.wire_module(message);
        let name = ident(message.name());
        quote!(#module::#name)
    }

    /// The prost choice of `oneof`: `<message module>::<Oneof>`.
    fn wire_choice(&self, oneof: &prost_reflect::OneofDescriptor) -> TokenStream {
        let message = oneof.parent_message();
        let module = self.wire_module(message);
        let inner = ident(&snake(message.name()));
        let name = ident(&upper_camel(oneof.name()));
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

pub(crate) fn markup_package(package: &Package, name: &str, paths: &Paths) -> String {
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
    for message in &package.messages {
        items.extend(structure(message, &at));
    }
    items.extend(handler_context(!package.components.is_empty()));
    items.extend(window_reexports(package));
    let mut refusals: Vec<&MessageDescriptor> = Vec::new();
    for component in &package.components {
        for refusal in component.inputs.iter().flat_map(|i| &i.refuses) {
            if !refusals.contains(&refusal) {
                refusals.push(refusal);
            }
        }
        // A projector decides nothing: no command or event enum.
        if component.kind == crate::model::ComponentKind::Projector {
            continue;
        }
        // A process manager takes no input: its own events alone. What it
        // sends and is refused is its choices' ([`process_manager_choices`]).
        if component.kind == crate::model::ComponentKind::ProcessManager {
            items.extend(plain_enum(
                &format_ident!("{}Event", component.name),
                &component.events,
                &format!(
                    " An event of {}, its own, for an answer recording any number of them.",
                    component.name
                ),
            ));
            items.extend(event_source(component));
            continue;
        }
        let commands: Vec<MessageDescriptor> = component
            .inputs
            .iter()
            .filter(|i| !i.fact)
            .map(|i| i.message.clone())
            .collect();
        items.extend(plain_enum(
            &format_ident!("{}Command", component.name),
            &commands,
            &format!(" A command of {}.", component.name),
        ));
        items.extend(output_enum(component));
        items.extend(crate::decided::items(component));
        items.extend(fact_enum(component));
        items.extend(plain_enum(
            &format_ident!("{}Event", component.name),
            &component.events,
            &format!(
                " An event of {}, for a decision recording any number of them.",
                component.name
            ),
        ));
        items.extend(event_source(component));
    }
    for refusal in refusals {
        items.extend(refusal_diagnostic(refusal));
    }
    for component in &package.components {
        for input in component.inputs.iter().filter(|i| i.refuses.len() > 1) {
            items.extend(refusal_choice(input));
        }
    }
    items.extend(wire_settings(&package.messages, &at));
    items.extend(domain_messages(package, &at));
    for component in package
        .components
        .iter()
        .filter(|c| c.kind.is_stateful() && c.events.is_empty())
    {
        items.extend(no_events_message(component, wire));
    }
    let file: syn::File = syn::parse2(items).expect("the emitter writes valid Rust");
    let mut out = prettyplease::unparse(&file);
    for interface in &package.interfaces {
        out.push('\n');
        out.push_str(interface);
    }
    out
}

/// The wiring layer (decision 14.153): its handler context and `Bug`, then
/// `items`, each policy's choices and interface, as source.
pub(crate) fn wiring_layer(items: &[String]) -> String {
    let file: syn::File =
        syn::parse2(handler_context(true)).expect("the emitter writes valid Rust");
    let mut out = prettyplease::unparse(&file);
    for item in items.iter().filter(|i| !i.is_empty()) {
        out.push('\n');
        out.push_str(item);
    }
    out
}

/// The `DomainMessage` impl of what every aggregate's and process
/// manager's events fold into ([`crate::model::Component::fold`]), and
/// every input, refusal and event of the package's components this layer
/// holds, and of each state it holds of a component of another package,
/// each once.
fn domain_messages(package: &Package, at: &Layer) -> TokenStream {
    let mut items = TokenStream::new();
    let mut messages: Vec<&MessageDescriptor> = package.states.iter().collect();
    for component in &package.components {
        let declared = component
            .kind
            .is_stateful()
            .then(|| component.fold())
            .into_iter()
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
    let mut names = Vec::new();
    for message in messages {
        let name = ident(&message_name(message));
        let w = at.wire_type(message);
        items.extend(quote! {
            impl #root::markup::DomainMessage for #name {
                type Wire = #w;

                fn to_wire(&self) -> #w {
                    #w::from(self.clone())
                }

                fn from_wire(wire: #w) -> Result<Self, #root::WireError> {
                    #name::try_from(wire)
                }
            }
        });
        names.push(name);
    }
    items.extend(quote! {
        /// This layer's messages, each its domain type, added to `codec`:
        /// what the application's codec (`codec()`, beside `register`) knows
        /// of them, to decode what it reads back and what a byte transport
        /// carries.
        pub fn codec_messages(codec: #root::MessageCodec) -> #root::MessageCodec {
            codec #(.message::<#names>())*
        }
    });
    items
}

/// The event type of an aggregate with no events (`{Component}Event`, an enum
/// with no value) as a `DomainMessage`, which the markup's `Emit::of` takes
/// of nothing else: the adapter's empty decision is `Emit::of(None::<..>)`
/// of it. Its wire type is the aggregate's state message, a prost message
/// with a type URL no event of the aggregate has; nothing decodes to it.
fn no_events_message(component: &crate::model::Component, wire: &syn::Path) -> TokenStream {
    let root = root();
    let events = format_ident!("{}Event", component.name);
    let state = ident(component.anchor.name());
    let anchor = component.anchor.full_name();
    quote! {
        impl #root::markup::DomainMessage for #events {
            type Wire = #wire::#state;

            fn to_wire(&self) -> #wire::#state {
                match *self {}
            }

            fn from_wire(_wire: #wire::#state) -> Result<Self, #root::WireError> {
                Err(#root::WireError::Missing { message: #anchor, field: "event" })
            }
        }
    }
}

/// The prost settings the domain layer is generated for, checked where the
/// wire types are compiled: a `bytes` field is a `Vec<u8>` (prost's
/// default) and a map a `BTreeMap` (`btree_map(["."])`), as
/// `angzarr_build::wire` builds them. A prost crate built otherwise fails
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
            let f = ident(field.name());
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
                note = "build the prost types with angzarr_build::wire, or prost-build with its default bytes"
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
                note = "build the prost types with angzarr_build::wire, or prost-build with btree_map([\".\"])"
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

/// The runtime's types a handler reads and fails with, re-exported under
/// the domain layer's names: the contexts, `Compensation` and `Compensated`, `Failed` with its
/// retryable statuses, and `Report`.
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
        /// correlation, when it was recorded, rules version), the same at
        /// decide time and on replay.
        pub use #root::markup::PageContext;

        /// What a process manager rolls back with (decision 14.74): each
        /// step it completes paired, in code, with the undo that reverses
        /// it, and the rollback built from them, `Compensated`: the
        /// events it records and the undos it sends, in one write.
        pub use #root::markup::{Compensated, Compensation};

        /// What a command handler fails with, one of three:
        /// `Failed::Rejected`, one of the command's typed refusals, an OK
        /// answer the caller reads from the response body;
        /// `Failed::Bug`, a [`Bug`],
        /// dead-lettered at once; or `Failed::retryable_bug(status, &bug)`,
        /// a [`Bug`] under the [`RetryableStatus`] the handler picks,
        /// retried with capped backoff, then dead-lettered.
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

        /// Why an aggregate's or a process manager's `restore` refuses a
        /// snapshot: a diagnostic key and its args, never text.
        pub use #root::markup::Report;

        /// What a policy's reaction returns, built by value: `send` for an
        /// input naming its own stream by its `(root)` field, `send_to` with
        /// a root of its aggregate (`AggregateRoot`: `of` a UUID, or
        /// `natural` from a key) for one naming none. Each compiles only for
        /// what the policy's `sends` lists. A process manager's handler
        /// returns `Managed`: its own events (`record`) beside the same
        /// outputs.
        pub use #root::markup::{AggregateRoot, Managed, Outputs};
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

/// What the user's handlers read and fail with, under the domain layer's
/// names, so a user file imports only `crate::aggregate`: the runtime's
/// contexts and its `Failed`, `Unrefusable` and `RetryableStatus`
/// re-exported ([`handler_reexports`]), and `Bug`, a
/// defect: a diagnostic key and its args, never text (decision 14.37).
///
/// A layer `serving` no handler (a package of types alone, which another
/// package's component reaches) re-exports only what its own refusals and
/// `Bug` name, so nothing it imports goes unused.
fn handler_context(serving: bool) -> TokenStream {
    let root = root();
    let reexports = if serving {
        handler_reexports()
    } else {
        quote! {
            /// What a command handler fails with.
            pub use #root::markup::{Failed, Unrefusable};
        }
    };
    quote! {
        #reexports

        /// A bug: a defect, never a business answer. The other class a
        /// handler fails with besides a typed refusal. A command handler
        /// fails with it as
        /// `Failed::Bug` (`Err(Bug::new("key").arg(..))?`), a fact handler,
        /// a policy, a process manager and a projector as their `Err`, since what they handle
        /// already happened. A diagnostic key and its args, never text; it
        /// goes out as ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, the key its
        /// `cause`, and the runtime alerts it and dead-letters the input at
        /// once; or, marked `retryable` (a dependency down for now), under
        /// the status the handler picks, retried with capped backoff, then
        /// dead-lettered.
        #[derive(Clone, Debug, PartialEq, Eq)]
        pub struct Bug {
            pub key: &'static str,
            pub args: Vec<(&'static str, String)>,
            /// The status it is retried under, when the handler marks it
            /// retryable; `None`, a bug dead-lettered at once.
            pub retryable: Option<#root::markup::RetryableStatus>,
        }

        impl Bug {
            /// A bug keyed `key`, with no args yet, not retryable.
            pub fn new(key: &'static str) -> Bug {
                Bug { key, args: Vec::new(), retryable: None }
            }

            /// This bug with the arg `name` set to `value`.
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
fn refusal_diagnostic(message: &MessageDescriptor) -> TokenStream {
    let name = ident(message.name());
    let code = match refusal_reason(message) {
        Some(e) => {
            let ty = ident(&enum_name(&e));
            let arms = e.values().filter(|v| v.number() != 0).map(|v| {
                let variant = ident(&camel(wire_name(&e, v.name())));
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
    let args: Vec<TokenStream> = message.fields().filter_map(|f| field_arg(&f)).collect();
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
                ::angzarr_embedded::markup::TypedRefusal::of(&refusal)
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
/// Each variant boxes its refusal (owner's ruling, 2026-12-14), so the
/// choice, and a `Failed` of it, is the same small size however large a
/// refusal message grows, and a handler's `Result` stays under clippy's
/// `result_large_err` bound.
fn refusal_choice(input: &crate::model::Input) -> TokenStream {
    let name = format_ident!("{}", refusal_choice_name(&input.message));
    let types: Vec<syn::Ident> = input.refuses.iter().map(|r| ident(r.name())).collect();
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
                    #(#name::#types(refusal) => ::angzarr_embedded::markup::TypedRefusal::of(&*refusal),)*
                }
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
fn field_arg(field: &FieldDescriptor) -> Option<TokenStream> {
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
            let ty = ident(&enum_name(&e));
            let arms = e.values().filter(|v| v.number() != 0).map(|v| {
                let variant = ident(&camel(wire_name(&e, v.name())));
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
    let name = ident(field.name());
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
            let v = ident(m.name());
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

/// What a policy sends `component` (`<Component>Output`): one variant per
/// input, command or fact, each `From` its type. The policy's generated
/// adapter sends each in the arm the input declares (decision 14.69).
fn output_enum(component: &crate::model::Component) -> TokenStream {
    let name = format_ident!("{}", output_name(component));
    let variants: Vec<syn::Ident> = component
        .inputs
        .iter()
        .map(|i| ident(i.message.name()))
        .collect();
    let doc = format!(
        " What a policy sends {}: its commands and facts, each in its arm. As a \
         `markup::CommandTarget`, its aggregate and commands: the destination a \
         process manager's compensation step names (decision 14.74).",
        component.name
    );
    let root = root();
    let aggregate = &component.aggregate;
    let commands: Vec<String> = component
        .inputs
        .iter()
        .filter(|i| !i.fact)
        .map(|i| i.message.full_name().to_string())
        .collect();
    quote! {
        #[doc = #doc]
        #[derive(Clone, Debug, PartialEq)]
        pub enum #name { #(#variants(#variants)),* }

        impl #root::markup::CommandTarget for #name {
            const AGGREGATE: &'static str = #aggregate;

            fn command_types() -> Vec<String> {
                vec![#(#commands.to_string()),*]
            }
        }

        #(
            impl From<#variants> for #name {
                fn from(value: #variants) -> Self {
                    #name::#variants(value)
                }
            }
        )*
    }
}

/// An aggregate's or a process manager's events as a policy's source
/// (`markup::EventSource` on `<Component>Event`): its aggregate and the full
/// names of its events, as its adapter's. What a policy's adapter names as
/// its source, so a policy generated in another crate reads it through this
/// layer alone (decision 14.153).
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

/// The choices `policy`'s one refusal callback is handed, when a command
/// it sends `target` can refuse (decision 14.126), as source for the
/// target's layer: `<Policy>Command`, exactly the sent commands that can
/// refuse, and `<Policy>Refusal`, exactly their refusal messages, each
/// once, with `read`, which reads both from the refused answer. Matching
/// either is exhaustive, so an arm missing from the callback does not
/// compile. What its reactions send is held by `markup::Sends` over
/// `<Policy>Sends`, what its callback answers over `<Policy>RefusalSends`
/// ([`refusal_sends_marker`]); they are declared in the layer `home`
/// ([`crate::scaffold::home`]), and a type it does not hold is named at its
/// package's layer's path in `paths`.
pub(crate) fn policy_choices(
    policy: &crate::model::Component,
    (target, home): (&crate::model::Component, Home),
    pool: &[crate::model::Component],
    paths: &crate::Paths,
) -> Result<String, crate::CodegenError> {
    let marker = sends_marker(policy, target, home, paths)?;
    let refusal_marker = crate::scaffold::refusal_choice(policy, target)
        .map(|_| refusal_sends_marker(policy, home, pool, paths))
        .transpose()?;
    let choices = sent_refusal_choices(policy, target, home, paths)?;
    let items = quote! {
        #marker

        #refusal_marker

        #choices
    };
    if items.is_empty() {
        return Ok(String::new());
    }
    let file: syn::File = syn::parse2(items).expect("the emitter writes valid Rust");
    Ok(prettyplease::unparse(&file))
}

/// The name of `policy`'s refusal marker, `<Policy>RefusalSends`: the
/// type its refusal callback's `Outputs` carry.
pub(crate) fn refusal_sends_marker_name(policy: &crate::model::Component) -> String {
    format!("{}RefusalSends", policy.name)
}

/// What `policy`'s refusal callback answers (decision 14.140), the marker
/// its `Outputs` carry: `Sends<C>` for each command or fact its `sends`
/// lists, of any aggregate in `pool`, its source's facts (a compensation)
/// among them, and for `Unsendable`. A type `home`, the layer this is, does
/// not hold is named at its package's domain path, which `paths` must give.
fn refusal_sends_marker(
    policy: &crate::model::Component,
    home: Home,
    pool: &[crate::model::Component],
    paths: &crate::Paths,
) -> Result<TokenStream, crate::CodegenError> {
    let doc = format!(
        " What {}'s refusal callback answers, as its `sends` in the proto declares: \
         the marker its `Outputs` carry.",
        policy.name
    );
    let marker = format_ident!("{}", refusal_sends_marker_name(policy));
    all_sends_marker(&marker, policy, home, pool, paths, &doc)
}

/// The marker `marker`, documented `doc`: `Sends<C>` for each command or
/// fact `sender`'s `sends` lists, of any aggregate in `pool`, and for
/// `Unsendable`. A type `home`, the layer this is, does not hold is named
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
    let mut sent: Vec<TokenStream> = Vec::new();
    for sends in &sender.sends {
        let Some(input) = (pool.iter())
            .filter(|c| c.kind == crate::model::ComponentKind::Aggregate)
            .flat_map(|c| &c.inputs)
            .find(|i| i.message.full_name() == sends)
        else {
            continue;
        };
        sent.push(at_home(&input.message, home, paths)?);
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
    layer_item(message, message.name(), home, paths)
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

/// A process manager's choices, as source for its own layer (decisions
/// 14.118, 14.140): `<ProcessManager>Sends`, the marker its `Managed`
/// answers carry, `Sends<C>` for each command or fact its `sends` lists,
/// of any aggregate in `pool`; and, when a command it sends can refuse,
/// `<ProcessManager>Command`, exactly those commands, and
/// `<ProcessManager>Refusal`, exactly their refusal messages, each once,
/// with `read`, which reads both from the refused answer. A type of
/// another package's layer is named at that layer's path in `paths`.
pub(crate) fn process_manager_choices(
    manager: &crate::model::Component,
    pool: &[crate::model::Component],
    paths: &crate::Paths,
) -> Result<String, crate::CodegenError> {
    let home = Home::Package(manager.anchor.package_name());
    let doc = format!(
        " What {} sends, as its `sends` in the proto declares: the marker its \
         `Managed` answers carry.",
        manager.name
    );
    let marker = format_ident!("{}", sends_marker_name(manager));
    let marker = all_sends_marker(&marker, manager, home, pool, paths, &doc)?;
    let choices = managed_refusal_choices(manager, pool, paths)?;
    let file: syn::File = syn::parse2(quote! {
        #marker

        #choices
    })
    .expect("the emitter writes valid Rust");
    Ok(prettyplease::unparse(&file))
}

/// `<ProcessManager>Command` and `<ProcessManager>Refusal` of
/// [`process_manager_choices`], when a command `manager` sends can refuse.
fn managed_refusal_choices(
    manager: &crate::model::Component,
    pool: &[crate::model::Component],
    paths: &crate::Paths,
) -> Result<TokenStream, crate::CodegenError> {
    let Some(name) = crate::scaffold::managed_refusal_choice(manager, pool) else {
        return Ok(quote!());
    };
    let home = Home::Package(manager.anchor.package_name());
    let typed =
        |message: &MessageDescriptor| -> Result<(syn::Ident, TokenStream), crate::CodegenError> {
            Ok((ident(message.name()), at_home(message, home, paths)?))
        };
    let mut commands = Vec::new();
    let mut refusals: Vec<MessageDescriptor> = Vec::new();
    for input in crate::common::managed_refusals(manager, pool) {
        commands.push(typed(&input.message)?);
        for refusal in &input.refuses {
            if !refusals.contains(refusal) {
                refusals.push(refusal.clone());
            }
        }
    }
    let refusals = refusals.iter().map(typed).collect::<Result<Vec<_>, _>>()?;
    let name = format_ident!("{name}");
    let command = format_ident!("{}", crate::scaffold::sent_command_name(manager));
    let command_doc = format!(
        " A command {} sends that can refuse: what its refusal callback is handed refused.",
        manager.name
    );
    let refusal_doc = format!(
        " A typed refusal of a command {} sends: what its one refusal callback is handed.",
        manager.name
    );
    let commands = typed_enum(&command, &commands, &command_doc);
    let choice = typed_enum(&name, &refusals, &refusal_doc);
    let root = root();
    Ok(quote! {
        #commands

        #choice

        impl #name {
            /// The command refused and the refusal it was refused with,
            /// read from the answer the process manager's refusal callback
            /// is handed. A bug when the answer holds neither as the
            /// manager's: the kernel hands the callback only a typed
            /// refusal of a command the manager sent.
            pub fn read(refused: &Refused) -> Result<(#command, #name), Bug> {
                use #root::Payload as _;
                let command = #command::from_any(refused.command_payload())
                    .map_err(|_| Bug::new("refused-command-unknown"))?;
                let refusal = #name::from_any(refused.refusal_object())
                    .map_err(|_| Bug::new("refusal-unknown"))?;
                Ok((command, refusal))
            }
        }
    })
}

/// The name of `policy`'s sends marker, `<Policy>Sends`: the type its
/// reactions' `Outputs` carry; a process manager's, the type its `Managed`
/// answers carry.
pub(crate) fn sends_marker_name(policy: &crate::model::Component) -> String {
    format!("{}Sends", policy.name)
}

/// What `policy` sends (`markup::Sends`), the marker its reactions'
/// `Outputs` carry: an uninhabited type implementing `Sends<C>` for each
/// input of `target` its `sends` lists, and for `Unsendable`, so even one
/// output is held by the bound. It is the domain layer's, not any
/// implementation's: every implementation of the policy sends exactly what
/// the proto declares, and no Rust code beside the proto adds a send. Each
/// input is named as the layer `home` names it.
fn sends_marker(
    policy: &crate::model::Component,
    target: &crate::model::Component,
    home: Home,
    paths: &crate::Paths,
) -> Result<TokenStream, crate::CodegenError> {
    let marker = format_ident!("{}", sends_marker_name(policy));
    let root = root();
    let sent = crate::common::sent(policy, target)
        .map(|i| at_home(&i.message, home, paths))
        .collect::<Result<Vec<_>, _>>()?;
    let doc = format!(
        " What {} sends, as its `sends` in the proto declares: the marker its reactions' `Outputs` carry.",
        policy.name
    );
    Ok(quote! {
        #[doc = #doc]
        pub enum #marker {}

        #(impl #root::markup::Sends<#sent> for #marker {})*
        impl #root::markup::Sends<#root::markup::Unsendable> for #marker {}
    })
}

/// `<Policy>Command` and `<Policy>Refusal` of [`policy_choices`], when a
/// command `policy` sends can refuse, each type as the layer `home` names
/// it.
fn sent_refusal_choices(
    policy: &crate::model::Component,
    target: &crate::model::Component,
    home: Home,
    paths: &crate::Paths,
) -> Result<TokenStream, crate::CodegenError> {
    let Some(name) = crate::scaffold::refusal_choice(policy, target) else {
        return Ok(quote!());
    };
    let name = format_ident!("{name}");
    let command = format_ident!("{}", crate::scaffold::sent_command_name(policy));
    let typed =
        |message: &MessageDescriptor| -> Result<(syn::Ident, TokenStream), crate::CodegenError> {
            Ok((ident(message.name()), at_home(message, home, paths)?))
        };
    let commands = crate::common::sent_refusals(policy, target)
        .map(|i| typed(&i.message))
        .collect::<Result<Vec<_>, _>>()?;
    let refusals = (crate::common::sent_refusal_messages(policy, target).iter())
        .map(typed)
        .collect::<Result<Vec<_>, _>>()?;
    let command_doc = format!(
        " A command {} sends that can refuse: what its refusal callback is handed refused.",
        policy.name
    );
    let refusal_doc = format!(
        " A typed refusal of a command {} sends: what its one refusal callback is handed.",
        policy.name
    );
    let commands = typed_enum(&command, &commands, &command_doc);
    let choice = typed_enum(&name, &refusals, &refusal_doc);
    let root = root();
    Ok(quote! {
        #commands

        #choice

        impl #name {
            /// The command refused and the refusal it was refused with,
            /// read from the answer the policy's refusal callback is
            /// handed. A bug when the answer holds neither as the policy's:
            /// the kernel hands the callback only a typed refusal of a
            /// command the policy sent, and refuses an output it does not
            /// send.
            pub fn read(refused: &Refused) -> Result<(#command, #name), Bug> {
                use #root::Payload as _;
                let command = #command::from_any(refused.command_payload())
                    .map_err(|_| Bug::new("refused-command-unknown"))?;
                let refusal = #name::from_any(refused.refusal_object())
                    .map_err(|_| Bug::new("refusal-unknown"))?;
                Ok((command, refusal))
            }
        }
    })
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
    let (packing, typing) = if variants.is_empty() {
        (quote!(match *self {}), quote!(match *self {}))
    } else {
        (
            quote!(match self { #(#name::#variants(value) => #m::pack_message(value),)* }),
            quote!(match self { #(#name::#variants(value) => #m::message_of(value),)* }),
        )
    };
    quote! {
        impl #root::Payload for #name {
            fn to_any(&self) -> #root::Any {
                #packing
            }

            fn to_message(&self) -> #root::Message {
                #typing
            }

            fn from_any(any: &#root::Any) -> Result<Self, #root::PayloadError> {
                #(
                    if let Some(value) = #m::decode_message::<#types>(any)? {
                        return Ok(#name::#variants(value));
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
    let prefix = format!("{}_", screaming(e.name()));
    let values: Vec<(syn::Ident, i32)> = e
        .values()
        .filter(|v| v.number() != 0)
        .map(|v| {
            let bare = v.name().strip_prefix(&prefix).unwrap_or(v.name());
            (ident(&camel(bare)), v.number())
        })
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
            // Timestamp, Duration, UUID and Cover, held as they are, are scalars
            // all through: defaultable, as every other message of such
            // fields is.
            Kind::Message(m) => defaultable(&m, visiting),
            _ => true,
        }
    });
    visiting.pop();
    all
}

fn structure(message: &MessageDescriptor, at: &Layer) -> TokenStream {
    let root = root();
    let name = ident(&message_name(message));
    let wire = at.wire_type(message);
    let full = message.full_name();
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
            name: ident(field.name()),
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
                variant: ident(&upper_camel(f.name())),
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
            name: ident(oneof.name()),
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
    /// A message held as its own type on both sides: angzarr-embedded's
    /// `Timestamp`, prost's `Duration`, or angzarr-proto's `Uuid` or `Cover`.
    AsIs(TokenStream),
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
            Kind::Message(m) if m.full_name() == TIMESTAMP => Elem::AsIs(quote!(#root::Timestamp)),
            Kind::Message(m) if m.full_name() == DURATION => {
                Elem::AsIs(quote!(::prost_types::Duration))
            }
            Kind::Message(m) if m.full_name() == UUID => match crate::options::id_type(field) {
                Some(id) => Elem::Id(at.domain(field.parent_message().package_name(), &id)),
                None => Elem::AsIs(quote!(#root::v1::Uuid)),
            },
            Kind::Message(m) if m.full_name() == COVER => Elem::AsIs(quote!(#root::v1::Cover)),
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
            Elem::Scalar(ty) | Elem::AsIs(ty) | Elem::Id(ty) | Elem::Enum(ty) => ty.clone(),
            Elem::Message(ty, _) => ty.clone(),
        }
    }

    /// The function taking one aggregate value to its wire value, or `None`
    /// where the two are one type.
    fn wire_fn(&self) -> Option<TokenStream> {
        let root = root();
        match self {
            Elem::Scalar(_) | Elem::AsIs(_) => None,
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
        let one = |e: &Elem, v: TokenStream| e.decoded_one(v, message, field);
        match self {
            Shape::Single(e @ (Elem::Scalar(_) | Elem::Enum(_))) => one(e, value),
            Shape::Single(e) => one(e, quote!(#value.ok_or(#missing)?)),
            Shape::Optional(Elem::Scalar(_) | Elem::AsIs(_))
            | Shape::Repeated(Elem::Scalar(_) | Elem::AsIs(_))
            | Shape::Map(_, Elem::Scalar(_) | Elem::AsIs(_)) => value,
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
/// it is any other Rust keyword (`r#type`).
pub(crate) fn ident(name: &str) -> syn::Ident {
    match name {
        "_" | "super" | "self" | "Self" | "extern" | "crate" => format_ident!("{name}_"),
        _ => syn::parse_str::<syn::Ident>(name)
            .unwrap_or_else(|_| syn::Ident::new_raw(name, Span::call_site())),
    }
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

/// The modules of the prost types of `files`' packages (`<package>.rs` in
/// `OUT_DIR`), nested as the packages are (`io::angzarr::examples::v1`) so
/// prost's `super::` paths resolve, each part, and the file prost writes
/// for the package, escaped as prost escapes it (`acme::r#type::v1` in
/// `acme.r#type.v1.rs`), each package's module carrying the
/// allowance its output needs (its oneofs nest past the complexity gate's
/// threshold): what a crate root `include!`s as its wire types, no
/// allowance of its own. angzarr's own package is angzarr-proto's, never
/// here.
pub(crate) fn wire_modules(packages: &[String]) -> String {
    /// One module of the tree: its children by name, and the package whose
    /// types it holds, when one ends here.
    #[derive(Default)]
    struct Node {
        children: std::collections::BTreeMap<String, Node>,
        package: Option<String>,
    }
    fn tokens(name: &str, node: &Node) -> TokenStream {
        let module = ident(name);
        let children = node.children.iter().map(|(n, child)| tokens(n, child));
        let (allow, include) = match &node.package {
            Some(package) => {
                let parts: Vec<String> = package.split('.').map(|p| ident(p).to_string()).collect();
                let file = format!("/{}.rs", parts.join("."));
                (
                    quote!(#[allow(clippy::excessive_nesting)]),
                    quote!(include!(concat!(env!("OUT_DIR"), #file));),
                )
            }
            None => (quote!(), quote!()),
        };
        quote! {
            #allow
            pub mod #module {
                #include
                #(#children)*
            }
        }
    }
    let mut root = Node::default();
    for package in packages {
        let mut node = &mut root;
        for part in package.split('.') {
            node = node.children.entry(part.to_string()).or_default();
        }
        node.package = Some(package.clone());
    }
    let modules = root.children.iter().map(|(n, child)| tokens(n, child));
    let file: syn::File = syn::parse2(quote!(#(#modules)*)).expect("the emitter writes valid Rust");
    format!(
        "// @generated by angzarr-codegen. Do not edit: every build rewrites it.\n\n{}",
        prettyplease::unparse(&file)
    )
}
