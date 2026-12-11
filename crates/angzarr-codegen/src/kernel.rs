//! The kernel's traits, implemented by each generated adapter. The proto is
//! the only declaration (the owner's ruling R9): what a component declares
//! (its rules version, emits, refusals, conflict modes, roots, commuting,
//! starting types, sources, target, sends) is its generated descriptor's,
//! which `register` hands the kernel, never these impls. They carry only
//! what runs: angzarr-embedded's `Aggregate`, `Routed`, `State`, `Decides`,
//! `Ingests`, `Policy` and `AsyncProjector`.

use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::model::{Component, Input};
use crate::rust::{ident, root};

/// `markup` of the runtime.
fn markup() -> TokenStream {
    let root = root();
    quote!(#root::markup)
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
    quote! {
        impl #root::Aggregate for #name {
            type State = Self;
            type Command = #command;
            type Fact = #fact;
            type Event = #event;
            type Rejection = #m::TypedRefusal;

            const NAME: &'static str = #aggregate;

            fn apply(state: &mut Self, event: &#event, page: &#m::PageContext<'_>) {
                let _ = page;
                #apply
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

/// A policy adapter's `markup::Policy`: its sources and target, each event
/// it reacts to decoded and handed to its inherent reaction, and its one
/// refusal callback, when it has one.
pub(crate) fn policy(
    component: &Component,
    name: &syn::Ident,
    sources: &[syn::Ident],
    target: &syn::Ident,
    refused: bool,
) -> TokenStream {
    let (root, m) = (root(), markup());
    let sources = match sources {
        [one] => quote!(#one),
        several => quote!((#(#several,)*)),
    };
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
            type Sources = #sources;
            type Target = #target;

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

/// A projector adapter's `markup::AsyncProjector`: each event it projects
/// decoded and handed to its inherent projection.
pub(crate) fn projector(component: &Component, name: &syn::Ident) -> TokenStream {
    let (root, m) = (root(), markup());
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
