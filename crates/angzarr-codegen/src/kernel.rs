//! The kernel's traits, implemented by each generated adapter (the owner's
//! ruling R9: the proto is the only declaration). The generator has every
//! declaration a component makes, so it writes angzarr-embedded's
//! `Aggregate` (its descriptors the proto's: exact emits, refusals,
//! conflict mode and root field per input; each event with what it
//! commutes with), `Routed`, `State`, `Decides`, `Ingests`,
//! `ProcessManager`, `Policy` and `AsyncProjector` itself: no markup
//! macro re-reads them.

use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::model::{Component, ComponentKind, Input};
use crate::rust::{ident, root};

/// `markup` of the runtime.
fn markup() -> TokenStream {
    let root = root();
    quote!(#root::markup)
}

/// The `TypeName` of the message of full name `full`.
fn type_name(full: &str) -> TokenStream {
    let m = markup();
    let (package, name) = full.rsplit_once('.').unwrap_or(("", full));
    quote!(#m::TypeName { package: #package, name: #name })
}

/// `names` as a `Vec<String>` expression.
fn strings<'a>(names: impl IntoIterator<Item = &'a str>) -> TokenStream {
    let names = names.into_iter();
    quote!(::std::vec![#(#names.to_string()),*])
}

/// `input`'s root field, as its descriptor carries it.
fn root_field(input: &Input) -> TokenStream {
    let root = root();
    match &input.root {
        None => quote!(::core::option::Option::None),
        Some(field) => {
            let number = field.field.number();
            let kind = format_ident!("{}", format!("{:?}", field.kind));
            quote! {
                ::core::option::Option::Some(#root::v1::RootField {
                    number: #number,
                    kind: #root::v1::RootKind::#kind as i32,
                })
            }
        }
    }
}

/// The full names of the events `input` may record.
fn emits(input: &Input) -> TokenStream {
    strings(input.emits.iter().map(|e| e.full_name()))
}

/// The aggregate's command descriptors, as its proto declares them.
fn commands(component: &Component) -> TokenStream {
    let root = root();
    let commands = component.inputs.iter().filter(|i| !i.fact).map(|input| {
        let name = input.message.full_name();
        let conflict = format_ident!("{}", format!("{:?}", input.conflict));
        let refuses = strings(input.refuses.iter().map(|r| r.full_name()));
        let emits = emits(input);
        let field = root_field(input);
        quote! {
            #root::v1::CommandDescriptor {
                type_name: #name.to_string(),
                conflict: #root::v1::ConflictMode::#conflict as i32,
                refuses: #refuses,
                emits: #emits,
                root: #field,
            }
        }
    });
    quote!(::std::vec![#(#commands),*])
}

/// The aggregate's fact descriptors, as its proto declares them.
fn facts(component: &Component) -> TokenStream {
    let root = root();
    let facts = component.inputs.iter().filter(|i| i.fact).map(|input| {
        let name = input.message.full_name();
        let emits = emits(input);
        let field = root_field(input);
        quote! {
            #root::v1::FactDescriptor {
                type_name: #name.to_string(),
                emits: #emits,
                root: #field,
            }
        }
    });
    quote!(::std::vec![#(#facts),*])
}

/// The aggregate's events, each once, with what it commutes with.
fn events(component: &Component) -> TokenStream {
    let root = root();
    let events = component.events.iter().map(|event| {
        let name = event.full_name();
        let commutes = component.commutes.get(name).cloned().unwrap_or_default();
        let commutes = strings(commutes.iter().map(String::as_str));
        quote! {
            #root::v1::EventDescriptor {
                type_name: #name.to_string(),
                commutes_with: #commutes,
            }
        }
    });
    quote!(::std::vec![#(#events),*])
}

/// What an aggregate's or a process manager's adapter `name` implements of
/// the kernel, each handler its inherent method of the input's snake name,
/// each fold `interface`'s `apply_*` on the implementation it wraps.
pub(crate) fn aggregate(
    component: &Component,
    name: &syn::Ident,
    interface: &TokenStream,
) -> TokenStream {
    let (root, m) = (root(), markup());
    let command = format_ident!("{}Command", component.name);
    let event = format_ident!("{}Event", component.name);
    let fact = match crate::scaffold::fact_choice(component) {
        Some(choice) => {
            let choice = format_ident!("{choice}");
            quote!(#choice)
        }
        None => quote!(::std::convert::Infallible),
    };
    let aggregate = &component.aggregate;
    let arms = component.events.iter().map(|e| {
        let v = ident(e.name());
        let apply = format_ident!("apply_{}", crate::common::snake(e.name()));
        quote!(#event::#v(event) => #interface::#apply(&mut state.0, event),)
    });
    let apply = match component.events.is_empty() {
        true => quote!(match *event {}),
        false => quote!(match event { #(#arms)* }),
    };
    let (commands_d, events_d, facts_d) =
        (commands(component), events(component), facts(component));
    let routes = component
        .inputs
        .iter()
        .filter(|i| !i.fact)
        .chain(component.inputs.iter().filter(|i| i.fact))
        .map(|input| route(name, input));
    let decides = component
        .inputs
        .iter()
        .filter(|i| !i.fact)
        .map(|i| ident(i.message.name()));
    let ingests = component
        .inputs
        .iter()
        .filter(|i| i.fact)
        .map(|i| ident(i.message.name()));
    let starts = (component.kind == ComponentKind::ProcessManager).then(|| {
        let starts = component
            .inputs
            .iter()
            .filter(|i| i.starts)
            .map(|i| type_name(i.message.full_name()));
        quote! {
            impl #m::ProcessManager for #name {
                const STARTS: &'static [#m::TypeName] = &[#(#starts),*];
            }
        }
    });
    quote! {
        impl #root::Aggregate for #name {
            type State = Self;
            type Command = #command;
            type Fact = #fact;
            type Event = #event;
            type Rejection = #m::TypedRefusal;

            const NAME: &'static str = #aggregate;
            const RULES_VERSION: &'static str = ::core::env!("CARGO_PKG_VERSION");

            fn apply(state: &mut Self, event: &#event, page: &#m::PageContext<'_>) {
                let _ = page;
                #apply
            }

            fn commands() -> ::std::vec::Vec<#root::v1::CommandDescriptor> {
                #commands_d
            }

            fn events() -> ::std::vec::Vec<#root::v1::EventDescriptor> {
                #events_d
            }

            fn facts() -> ::std::vec::Vec<#root::v1::FactDescriptor> {
                #facts_d
            }
        }

        impl #m::Routed for #name {
            fn route(
                table: #m::AggregateDispatch<Self>,
            ) -> #m::AggregateDispatch<Self> {
                table #(#routes)*
            }
        }

        impl #root::State for #name {
            type Anchor = <<#name as #m::Snapshots>::Anchor as #m::DomainMessage>::Wire;

            fn snapshot(&self) -> ::core::option::Option<Self::Anchor> {
                #m::snapshot_wire(self)
            }

            fn restore(&mut self, anchor: Self::Anchor) -> ::core::result::Result<(), #m::Report> {
                #m::restore_wire(self, anchor)
            }
        }

        #(impl #m::Decides<#decides> for #name {})*
        #(impl #m::Ingests<#ingests> for #name {})*
        #starts
    }
}

/// `input`'s route: its full name to its inherent handler, a command's
/// AGGREGATE_HANDLES one handed its window first.
fn route(name: &syn::Ident, input: &Input) -> TokenStream {
    let m = markup();
    let ty = ident(input.message.name());
    let full = input.message.full_name();
    let method = format_ident!("{}", crate::scaffold::method(input.message.name()));
    if input.fact {
        return quote! {
            .on_fact(#full, |any, state, cctx| {
                #m::run_fact::<#name, #ty>(any, state, cctx, <#name>::#method)
            })
        };
    }
    let handler = match input.conflict {
        angzarr_proto::v1::ConflictMode::AggregateHandles => {
            quote!(#m::windowed::<#name, #ty, _, _>(cctx, <#name>::#method)?)
        }
        _ => quote!(<#name>::#method),
    };
    quote! {
        .on_command(#full, |any, state, cctx| {
            #m::run_command::<#name, #ty, _, _>(any, state, cctx, #handler)
        })
    }
}

/// A policy adapter's `markup::Policy`: its name, sources, target, the
/// events it reacts to and what it sends, each event decoded and handed to
/// its inherent reaction, and its one refusal callback, when it has one.
pub(crate) fn policy(
    component: &Component,
    name: &syn::Ident,
    sources: &[syn::Ident],
    target: &syn::Ident,
    refused: bool,
) -> TokenStream {
    let (root, m) = (root(), markup());
    let policy_name = &component.component_name;
    let sources = match sources {
        [one] => quote!(#one),
        several => quote!((#(#several,)*)),
    };
    let events: Vec<TokenStream> = component
        .events
        .iter()
        .map(|e| type_name(e.full_name()))
        .collect();
    let sends = component.sends.iter().map(String::as_str).map(type_name);
    let reactions = component.events.iter().map(|e| {
        let ty = ident(e.name());
        let method = format_ident!("{}", crate::scaffold::method(e.name()));
        quote! {
            match #m::decode_message::<#ty>(event) {
                ::core::result::Result::Ok(::core::option::Option::Some(event)) => {
                    return #m::policy_answer::<<Self as #m::Policy>::Target, _>(
                        <#name>::#method(self, &event, ctx),
                    );
                }
                ::core::result::Result::Ok(::core::option::Option::None) => {}
                ::core::result::Result::Err(error) => {
                    return ::core::result::Result::Err(#m::Report::of(&error));
                }
            }
        }
    });
    let callback = refused.then(|| {
        quote! {
            fn on_refused(&self, refused: &#m::Refused) -> ::core::result::Result<#root::Any, #m::Report> {
                #m::translated_fact::<<Self as #m::Policy>::Sources, _, _>(<#name>::refused(self, refused))
            }
        }
    });
    quote! {
        impl #m::Policy for #name {
            const NAME: &'static str = #policy_name;
            type Sources = #sources;
            type Target = #target;
            const EVENTS: &'static [#m::TypeName] = &[#(#events),*];
            const SENDS: &'static [#m::TypeName] = &[#(#sends),*];

            #callback

            fn on_event(
                &self,
                event: &#root::Any,
                ctx: &#m::PolicyContext,
            ) -> ::core::result::Result<::core::option::Option<#m::Commands<<Self as #m::Policy>::Target>>, #m::Report> {
                #(#reactions)*
                let _ = (event, ctx);
                ::core::result::Result::Ok(::core::option::Option::None)
            }
        }
    }
}

/// A projector adapter's `markup::AsyncProjector`: its name, sources and
/// the events it projects, each decoded and handed to its inherent
/// projection.
pub(crate) fn projector(component: &Component, name: &syn::Ident) -> TokenStream {
    let (root, m) = (root(), markup());
    let projector_name = &component.component_name;
    let sources = &component.sources;
    let projects = component.events.iter().map(|e| type_name(e.full_name()));
    let projections = component.events.iter().map(|e| {
        let ty = ident(e.name());
        let method = format_ident!("{}", crate::scaffold::method(e.name()));
        quote! {
            match #m::decode_message::<#ty>(event) {
                ::core::result::Result::Ok(::core::option::Option::Some(event)) => {
                    return ::core::option::Option::Some(#m::projecting(async move {
                        <#name>::#method(self, &event, ctx).await
                    }));
                }
                ::core::result::Result::Err(error) => {
                    return ::core::option::Option::Some(#m::projecting(async move {
                        ::core::result::Result::Err(#m::Report::of(&error))
                    }));
                }
                ::core::result::Result::Ok(::core::option::Option::None) => {}
            }
        }
    });
    quote! {
        impl #m::AsyncProjector for #name {
            const NAME: &'static str = #projector_name;
            const SOURCES: &'static [&'static str] = &[#(#sources),*];
            const PROJECTS: &'static [#m::TypeName] = &[#(#projects),*];

            fn project<'a>(
                &'a mut self,
                event: &'a #root::Any,
                ctx: &'a #m::ProjectionContext,
            ) -> ::core::option::Option<#m::Projecting<'a>> {
                #(#projections)*
                let _ = (event, ctx);
                ::core::option::Option::None
            }
        }
    }
}
