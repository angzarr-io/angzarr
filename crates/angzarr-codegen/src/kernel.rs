//! The kernel's traits, implemented by each generated adapter. The proto is
//! the only declaration (the owner's ruling R9): what a component declares
//! (its rules version, emits, refusals, conflict modes, roots, commuting,
//! starting types, sources, target, sends) is its generated descriptor's,
//! which `register` hands the kernel, never these impls. They carry only
//! what runs: angzarr-embedded's `Aggregate`, `Routed`, `State`, `Decides`,
//! `Ingests`, `Policy`, `ProcessManager`, `EventSource` and `AsyncProjector`.

use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::model::{Component, Input};
use crate::rust::{ident, root};

/// The head of each of an adapter's impls: generic over the implementation
/// it wraps (`impl<I: Wallet> .. for Wallet<I>`), whose interface carries
/// what the kernel's traits require of what they are implemented for.
pub(crate) struct Head {
    /// The adapter's type over its implementation, `Wallet<I>`.
    pub ty: TokenStream,
    /// The interface the implementation `I` implements.
    pub interface: TokenStream,
}

impl Head {
    /// `impl<I: #interface> #tr for #ty`, around `body`.
    pub fn implement(&self, tr: TokenStream, body: TokenStream) -> TokenStream {
        let Head { ty, interface } = self;
        quote! {
            impl<I: #interface> #tr for #ty {
                #body
            }
        }
    }

    /// The adapter's inherent impl of `body`.
    pub fn inherent(&self, body: TokenStream) -> TokenStream {
        let Head { ty, interface } = self;
        quote! {
            #[allow(clippy::result_large_err)]
            impl<I: #interface> #ty {
                #body
            }
        }
    }
}

/// `markup` of the runtime.
fn markup() -> TokenStream {
    let root = root();
    quote!(#root::markup)
}

/// What an aggregate's or a process manager's adapter (`head`) implements
/// of the kernel, each handler its inherent method of the input's snake
/// name, each fold `interface`'s `apply_*` on the implementation it wraps,
/// handed its page.
pub(crate) fn aggregate(
    component: &Component,
    head: &Head,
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
        quote!(#event::#v(event) => #interface::#apply(&mut state.0, event, page),)
    });
    let apply = fold(component, arms);
    let routes = component
        .inputs
        .iter()
        .filter(|i| !i.fact)
        .chain(component.inputs.iter().filter(|i| i.fact))
        .map(route);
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
    let aggregate_impl = head.implement(
        quote!(#root::Aggregate),
        quote! {
            type State = Self;
            type Command = #command;
            type Fact = #fact;
            type Event = #event;
            type Rejection = #m::TypedRefusal;

            const NAME: &'static str = #aggregate;

            fn apply(state: &mut Self, event: &#event, page: &#m::PageContext<'_>) {
                #apply
            }
        },
    );
    let routed = head.implement(
        quote!(#m::Routed),
        quote! {
            fn route(
                table: #m::AggregateDispatch<Self>,
            ) -> #m::AggregateDispatch<Self> {
                table #(#routes)*
            }
        },
    );
    let state = head.implement(
        quote!(#root::State),
        quote! {
            type Anchor = <<Self as #m::Snapshots>::Anchor as #m::DomainMessage>::Wire;

            fn snapshot(&self) -> ::core::option::Option<Self::Anchor> {
                #m::snapshot_wire(self)
            }

            fn restore(&mut self, anchor: Self::Anchor) -> ::core::result::Result<(), #m::Report> {
                #m::restore_wire(self, anchor)
            }
        },
    );
    let decides = decides.map(|ty| head.implement(quote!(#m::Decides<#ty>), quote!()));
    let ingests = ingests.map(|ty| head.implement(quote!(#m::Ingests<#ty>), quote!()));
    quote! {
        #aggregate_impl
        #routed
        #state
        #(#decides)*
        #(#ingests)*
    }
}

/// The body of an adapter's `apply`: each own event handed, with its page,
/// to its `apply_*` (`arms`); a component of no events has none to match,
/// and no page to read.
fn fold(component: &Component, arms: impl Iterator<Item = TokenStream>) -> TokenStream {
    match component.events.is_empty() {
        true => quote! {
            let _ = page;
            match *event {}
        },
        false => quote!(match event { #(#arms)* }),
    }
}

/// What a process manager's adapter (`head`) implements of the kernel
/// (decisions 14.118, 14.136): `State` as an aggregate's, its
/// `markup::ProcessManager` (its aggregate, own events and `sources`, each
/// the domain layer's `<Aggregate>Event` of a source, each
/// own event folded by `interface`'s `apply_*`, each handled event decoded
/// as its type in `handled` (as its layer names it) and handed to
/// `interface`'s handler, and its one refusal callback, when
/// it has one, `refused`), and its event set (`EventSource`), so a policy
/// names it as its source.
pub(crate) fn process_manager(
    component: &Component,
    head: &Head,
    interface: &TokenStream,
    (sources, handled): (&[TokenStream], &[TokenStream]),
    refused: bool,
) -> TokenStream {
    let (root, m) = (root(), markup());
    let event = format_ident!("{}Event", component.name);
    let aggregate = &component.aggregate;
    let sources = match sources {
        [one] => quote!(#one),
        several => quote!((#(#several,)*)),
    };
    let arms = component.events.iter().map(|e| {
        let v = ident(e.name());
        let apply = format_ident!("apply_{}", crate::common::snake(e.name()));
        quote!(#event::#v(event) => #interface::#apply(&mut state.0, event, page),)
    });
    let apply = fold(component, arms);
    let handlers = component.handles.iter().zip(handled).map(|(e, ty)| {
        let method = format_ident!("{}", crate::scaffold::method(e.name()));
        quote! {
            match #m::decode_message::<#ty>(event) {
                ::core::result::Result::Ok(::core::option::Option::Some(event)) => {
                    let answer = #interface::#method(&self.0, &event, ctx);
                    return #m::managed_answer(answer.map_err(#m::Bug::from));
                }
                ::core::result::Result::Ok(::core::option::Option::None) => {}
                ::core::result::Result::Err(error) => {
                    return ::core::result::Result::Err(#m::IntoBug::into_bug(#m::Report::of(&error)));
                }
            }
        }
    });
    let callback = refused.then(|| {
        quote! {
            fn on_refused(&self, refused: &#m::Refused) -> ::core::result::Result<#m::Reaction, #m::Bug> {
                #m::managed_refusal_answer(Self::refused(self, refused).map_err(#m::Bug::from))
            }
        }
    });
    let manager = head.implement(
        quote!(#m::ProcessManager),
        quote! {
            const AGGREGATE: &'static str = #aggregate;
            type Event = #event;
            type Sources = #sources;

            fn apply(state: &mut Self, event: &#event, page: &#m::PageContext<'_>) {
                #apply
            }

            fn on_event(
                &self,
                event: &#root::Any,
                ctx: &#m::PolicyContext,
            ) -> ::core::result::Result<::core::option::Option<#m::Reaction>, #m::Bug> {
                #(#handlers)*
                let _ = (event, ctx);
                ::core::result::Result::Ok(::core::option::Option::None)
            }

            #callback
        },
    );
    let state = head.implement(
        quote!(#root::State),
        quote! {
            type Anchor = <<Self as #m::Snapshots>::Anchor as #m::DomainMessage>::Wire;

            fn snapshot(&self) -> ::core::option::Option<Self::Anchor> {
                #m::snapshot_wire(self)
            }

            fn restore(&mut self, anchor: Self::Anchor) -> ::core::result::Result<(), #m::Report> {
                #m::restore_wire(self, anchor)
            }
        },
    );
    let source = head.implement(
        quote!(#m::EventSource),
        quote! {
            const AGGREGATE: &'static str = #aggregate;

            fn event_types() -> ::std::vec::Vec<::std::string::String> {
                <#event as #root::Payload>::type_urls()
                    .iter()
                    .map(|url| #root::type_name(url).to_string())
                    .collect()
            }
        },
    );
    quote! {
        #state
        #manager
        #source
    }
}

/// `input`'s route: its full name to its inherent handler, a command's
/// AGGREGATE_HANDLES one handed its window first.
fn route(input: &Input) -> TokenStream {
    let m = markup();
    let ty = ident(input.message.name());
    let full = input.message.full_name();
    let method = format_ident!("{}", crate::scaffold::method(input.message.name()));
    if input.fact {
        return quote! {
            .on_fact(#full, |any, state, cctx| {
                #m::run_fact::<Self, #ty>(any, state, cctx, Self::#method)
            })
        };
    }
    let handler = match input.conflict {
        angzarr_proto::v1::ConflictMode::AggregateHandles => {
            quote!(#m::windowed::<Self, #ty, _, _>(cctx, Self::#method)?)
        }
        _ => quote!(Self::#method),
    };
    quote! {
        .on_command(#full, |any, state, cctx| {
            #m::run_command::<Self, #ty, _, _>(any, state, cctx, #handler)
        })
    }
}

/// A policy adapter's (`head`'s) `markup::Policy`: its sources and target,
/// each the domain layer's type naming its end (a source's
/// `<Aggregate>Event`, the target's `<Aggregate>Output`), each event it reacts to decoded as its type in `events` (as its layer
/// names it) and handed to its inherent reaction, and its one refusal
/// callback, when it has one.
pub(crate) fn policy(
    component: &Component,
    head: &Head,
    (sources, target): (&[TokenStream], &TokenStream),
    events: &[TokenStream],
    refused: bool,
) -> TokenStream {
    let (root, m) = (root(), markup());
    let sources = match sources {
        [one] => quote!(#one),
        several => quote!((#(#several,)*)),
    };
    let reactions = component.events.iter().zip(events).map(|(e, ty)| {
        let method = format_ident!("{}", crate::scaffold::method(e.name()));
        quote! {
            match #m::decode_message::<#ty>(event) {
                ::core::result::Result::Ok(::core::option::Option::Some(event)) => {
                    return #m::policy_answer::<<Self as #m::Policy>::Target, _>(
                        Self::#method(self, &event, ctx),
                    );
                }
                ::core::result::Result::Ok(::core::option::Option::None) => {}
                ::core::result::Result::Err(error) => {
                    return ::core::result::Result::Err(#m::IntoBug::into_bug(#m::Report::of(&error)));
                }
            }
        }
    });
    let callback = refused.then(|| {
        quote! {
            fn on_refused(&self, refused: &#m::Refused) -> ::core::result::Result<::std::vec::Vec<#m::Output>, #m::Bug> {
                #m::refusal_answer(Self::refused(self, refused).map_err(#m::Bug::from))
            }
        }
    });
    head.implement(quote!(#m::Policy), quote! {
            type Sources = #sources;
            type Target = #target;

            #callback

            fn on_event(
                &self,
                event: &#root::Any,
                ctx: &#m::PolicyContext,
            ) -> ::core::result::Result<::core::option::Option<#m::Commands<<Self as #m::Policy>::Target>>, #m::Bug> {
                #(#reactions)*
                let _ = (event, ctx);
                ::core::result::Result::Ok(::core::option::Option::None)
            }
    })
}

/// A projector adapter's (`head`'s) `markup::AsyncProjector`: each event it
/// projects decoded as its type in `events` (as its layer names it) and
/// handed to its inherent projection.
pub(crate) fn projector(component: &Component, head: &Head, events: &[TokenStream]) -> TokenStream {
    let (root, m) = (root(), markup());
    let projections = component.events.iter().zip(events).map(|(e, ty)| {
        let method = format_ident!("{}", crate::scaffold::method(e.name()));
        quote! {
            match #m::decode_message::<#ty>(event) {
                ::core::result::Result::Ok(::core::option::Option::Some(event)) => {
                    return ::core::option::Option::Some(#m::projecting(async move {
                        Self::#method(self, &event, ctx).await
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
    head.implement(
        quote!(#m::AsyncProjector),
        quote! {
                fn project<'a>(
                    &'a mut self,
                    event: &'a #root::Any,
                    ctx: &'a #m::ProjectionContext,
                ) -> ::core::option::Option<#m::Projecting<'a>> {
                    #(#projections)*
                    let _ = (event, ctx);
                    ::core::option::Option::None
                }
        },
    )
}
