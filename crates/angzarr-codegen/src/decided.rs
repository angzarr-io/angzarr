//! The domain layer's values of the owner's ruling "R9 generated API"
//! (shape A, values, both pure): what each input's decision returns, an
//! enum of exactly its emits (`<Input>Emits`), and what lets a policy send
//! each input of an aggregate, by the root its type allows (decision
//! 14.150): its `Sendable`, and its `Rooted` (a `(root)` field: the root
//! derived from it) or `Unrooted` (none: a typed root of its aggregate,
//! `<Aggregate>Root`, built from a UUID or a natural key, never bytes).

use angzarr_proto::v1::RootKind;
use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::common::{emits_name, root_type_name};
use crate::model::{Component, Input};
use crate::rust::{ident, root};

/// Every input's emits enum, the aggregate's root type and each input's
/// sending impls, for an aggregate or a process manager.
pub(crate) fn items(component: &Component) -> TokenStream {
    let mut items = root_type(component);
    for input in &component.inputs {
        items.extend(emits_enum(input));
        items.extend(sendable(component, input));
    }
    items
}

/// What `input`'s decision returns: one variant per event its `emits`
/// lists, `Each` for several in order and, for a command, `Then`: these,
/// then a step deciding more on the state `S` once they are applied, which
/// fails as the command does. A fact's has no step.
fn emits_enum(input: &Input) -> TokenStream {
    let name = format_ident!("{}", emits_name(input));
    let events: Vec<syn::Ident> = input.emits.iter().map(|e| ident(e.name())).collect();
    let message = input.message.name();
    if input.fact {
        let doc = format!(
            " What `{message}` records: exactly the events its `emits` lists, \
             `Each` for several, in order."
        );
        return quote! {
            #[doc = #doc]
            #[derive(Clone, Debug, PartialEq)]
            pub enum #name { #(#events(#events),)* Each(Vec<#name>) }

            #(
                impl From<#events> for #name {
                    fn from(value: #events) -> Self {
                        #name::#events(value)
                    }
                }
            )*

            impl #name {
                /// No event.
                pub fn none() -> Self {
                    #name::Each(Vec::new())
                }

                /// These events, then `next`'s.
                pub fn and(self, next: impl Into<#name>) -> Self {
                    #name::Each(vec![self, next.into()])
                }
            }
        };
    }
    let refusal = match crate::scaffold::refusal_type(input) {
        Some(refusal) => {
            let refusal = ident(&refusal);
            quote!(#refusal)
        }
        None => quote!(Unrefusable),
    };
    let doc = format!(
        " What `{message}`'s decision records: exactly the events its `emits` \
         lists, `Each` for several, in order, and `then` a step deciding more on \
         the state `S` once they are applied, failing as `{message}` does. All of \
         it is one decision, committed in one write."
    );
    let step =
        quote!(::std::boxed::Box<dyn FnOnce(&S, &Context) -> Result<#name<S>, Failed<#refusal>>>);
    quote! {
        #[doc = #doc]
        pub enum #name<S> {
            #(#events(#events),)*
            Each(Vec<#name<S>>),
            Then(::std::boxed::Box<#name<S>>, #step),
        }

        #(
            impl<S> From<#events> for #name<S> {
                fn from(value: #events) -> Self {
                    #name::#events(value)
                }
            }
        )*

        impl<S> #name<S> {
            /// No event.
            pub fn none() -> Self {
                #name::Each(Vec::new())
            }

            /// These events, then `next`'s.
            pub fn and(self, next: impl Into<#name<S>>) -> Self {
                #name::Each(vec![self, next.into()])
            }

            /// These events, then `step` on the state once they are
            /// applied: what it records is recorded after them.
            pub fn then<O, F>(self, step: F) -> Self
            where
                O: Into<#name<S>>,
                F: FnOnce(&S, &Context) -> Result<O, Failed<#refusal>> + 'static,
            {
                let step = move |state: &S, ctx: &Context| step(state, ctx).map(Into::into);
                #name::Then(::std::boxed::Box::new(self), ::std::boxed::Box::new(step))
            }
        }

        impl<S> ::std::fmt::Debug for #name<S> {
            fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                match self {
                    #(#name::#events(event) => f.debug_tuple(stringify!(#events)).field(event).finish(),)*
                    #name::Each(all) => f.debug_tuple("Each").field(all).finish(),
                    #name::Then(first, _) => f.debug_tuple("Then").field(first).finish_non_exhaustive(),
                }
            }
        }
    }
}

/// The root type of `component`'s streams: a UUID of them, built from one
/// or from a natural key under its aggregate, never bytes.
fn root_type(component: &Component) -> TokenStream {
    let name = format_ident!("{}", root_type_name(&component.aggregate));
    let aggregate = &component.aggregate;
    let root = root();
    let doc = format!(
        " A root of a `{aggregate}` stream: what an input of it marking no root \
         field is sent to, built from a UUID (`of`) or a natural key \
         (`natural`), never bytes."
    );
    quote! {
        #[doc = #doc]
        #[derive(Clone, Debug, PartialEq, Eq)]
        pub struct #name(#root::v1::Uuid);

        impl #root::markup::AggregateRoot for #name {
            const AGGREGATE: &'static str = #aggregate;

            fn of(uuid: #root::v1::Uuid) -> Self {
                #name(uuid)
            }

            fn uuid(&self) -> &#root::v1::Uuid {
                &self.0
            }
        }
    }
}

/// `input`'s `Sendable`, and its `Rooted` by its `(root)` field or its
/// `Unrooted` by its aggregate's root type.
fn sendable(component: &Component, input: &Input) -> TokenStream {
    let ty = ident(input.message.name());
    let m = {
        let root = root();
        quote!(#root::markup)
    };
    let fact = input.fact;
    let rooted = match &input.root {
        Some(field) => {
            let f = ident(field.field.name());
            let aggregate = &component.aggregate;
            let root = root();
            let derived = match field.kind {
                RootKind::Uuid => quote!(Ok(#root::v1::Uuid::from(self.#f.clone()))),
                _ => quote!(#m::natural_root(#aggregate, &self.#f)),
            };
            quote! {
                impl #m::Rooted for #ty {
                    fn root(&self) -> Result<#root::v1::Uuid, #root::ids::UuidError> {
                        #derived
                    }
                }
            }
        }
        None => {
            let root_ty = format_ident!("{}", root_type_name(&component.aggregate));
            quote! {
                impl #m::Unrooted for #ty {
                    type Root = #root_ty;
                }
            }
        }
    };
    quote! {
        impl #m::Sendable for #ty {
            const FACT: bool = #fact;
        }

        #rooted
    }
}
