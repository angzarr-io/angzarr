//! The domain layer's values of the owner's ruling "R9 generated API"
//! (shape A, values, both pure): what each input's decision returns, an
//! enum of exactly its emits (`<Input>Emits`), and what lets a policy send
//! each input of an aggregate, by the root its type allows (decision
//! 14.150): its `Sendable`, and its `Rooted` (a `(root)` field: the root
//! derived from it, an empty one refused) or `Unrooted` (none: a typed root of its aggregate,
//! `<Aggregate>Root`, built from a UUID or a natural key, never bytes).

use std::collections::BTreeSet;

use proc_macro2::TokenStream;
use prost_reflect::MessageDescriptor;
use quote::{format_ident, quote};

use crate::common::{emits_name, message_name, root_type_name};
use crate::model::{Component, Input, Root, RootKind};
use crate::rust::{Member, ident, prost_field, root};
use crate::scaffold::refusal_type;

/// Every input's emits enum, the aggregate's root type and each input's
/// sending impls.
pub(crate) fn items(component: &Component) -> TokenStream {
    let mut items = root_type(component);
    for input in &component.inputs {
        items.extend(emits_enum(component, input));
        if component.at_home(input) {
            items.extend(sendable(component, input));
        }
    }
    items
}

/// What lets a policy send `fact`, which any aggregate may take: its sender
/// names the aggregate, by a root of it.
pub(crate) fn shared_fact(fact: &prost_reflect::MessageDescriptor) -> TokenStream {
    let ty = ident(fact.name());
    let root = root();
    quote!(impl #root::markup::SharedFact for #ty {})
}

/// Each event that an input of `component` may record, an arm beside `Each`,
/// `AndEnd` and, for a command, `Then`, over its state `S`, and `I`, the list that
/// it is collected from; and a command's only refusal, named beside
/// that state and the types `O` and `F` of the function `then`.
pub(crate) fn members(component: &Component) -> impl Iterator<Item = Member> {
    component.inputs.iter().flat_map(|input| {
        let member = |message: &MessageDescriptor, own| Member {
            declared: message.full_name().to_string(),
            name: message_name(message),
            item: emits_name(component, input),
            own,
        };
        let arms: &[&str] = match input.fact {
            true => &["Each", "AndEnd", "I"],
            false => &["Each", "AndEnd", "Then", "S", "I"],
        };
        let events = input.emits.iter().map(move |event| member(event, arms));
        let only = match input.refuses.as_slice() {
            [refusal] => Some(member(refusal, &["S", "O", "F"])),
            _ => None,
        };
        events.chain(only)
    })
}

/// What `input`'s decision returns: one variant per event its `emits`
/// lists, `Each` for several in order, `AndEnd` for these and then the stream's
/// end, which no `emits` lists, and, for a command, `Then`: these,
/// then a step deciding more on the state `S` once they are applied, which
/// fails as the command does. A fact's has no step. An input alike another that its
/// aggregate names earlier ([`first_alike`]) has that one's, under a name of its own.
fn emits_enum(component: &Component, input: &Input) -> TokenStream {
    let name = format_ident!("{}", emits_name(component, input));
    if let Some(first) = first_alike(component, input) {
        return alias(&name, component, input, first);
    }
    let events: Vec<syn::Ident> = input
        .emits
        .iter()
        .map(|e| ident(&message_name(e)))
        .collect();
    let message = input.message.name();
    if input.fact {
        let ended = ending(&name, &quote!());
        let collected = collected(&name, &events, &quote!());
        let doc = format!(
            " What `{message}` records: exactly the events its `emits` lists, \
             `Each` for several, in order, and `AndEnd` the stream's end after them."
        );
        return quote! {
            #[doc = #doc]
            #[derive(Clone, Debug, PartialEq)]
            pub enum #name { #(#events(#events),)* Each(Vec<#name>), AndEnd(::std::boxed::Box<#name>) }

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

            #collected

            #ended
        };
    }
    let refusal = match refusal_type(input) {
        Some(refusal) => {
            let refusal = ident(&refusal);
            quote!(#refusal)
        }
        None => quote!(Unrefusable),
    };
    let doc = format!(
        " What `{message}`'s decision records: exactly the events its `emits` \
         lists, `Each` for several, in order, `AndEnd` the stream's end after \
         them, and `then` a step deciding more on \
         the state `S` once they are applied, failing as `{message}` does. All of \
         it is one decision, committed in one write."
    );
    let m = {
        let root = root();
        quote!(#root::markup)
    };
    let ended = ending(&name, &quote!(<S>));
    let collected = collected(&name, &events, &quote!(<S>));
    quote! {
        #[doc = #doc]
        #[derive(Debug)]
        pub enum #name<S> {
            #(#events(#events),)*
            Each(Vec<#name<S>>),
            AndEnd(::std::boxed::Box<#name<S>>),
            Then(::std::boxed::Box<#name<S>>, #m::Continuation<S, #name<S>, #refusal>),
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
            // The step fails with the generated layer's `Failed`, whose
            // size is the refusal's, not the application's to choose.
            #[allow(clippy::result_large_err)]
            pub fn then<O, F>(self, step: F) -> Self
            where
                O: Into<#name<S>>,
                F: FnOnce(&S, &Context) -> Result<O, Failed<#refusal>> + 'static,
            {
                let step = #m::Continuation::new(move |state: &S, ctx: &Context| step(state, ctx).map(Into::into));
                #name::Then(::std::boxed::Box::new(self), step)
            }
        }

        #collected

        #ended
    }
}

/// The first input that `component` names before `input` whose decision returns the
/// same: a command as `input` is, or a fact, with the same events, in whatever order
/// either lists them, and the same refusals, which a command's step fails with. The
/// order is that of the aggregate's Takes, so an input added after them renames none.
fn first_alike<'a>(component: &'a Component, input: &Input) -> Option<&'a Input> {
    let events = |input: &Input| -> BTreeSet<String> {
        (input
            .emits
            .iter()
            .map(|event| event.full_name().to_string()))
        .collect()
    };
    let alike = |other: &&Input| {
        other.fact == input.fact
            && refusal_type(other) == refusal_type(input)
            && events(other) == events(input)
    };
    let mut before = (component.inputs.iter()).take_while(|other| other.message != input.message);
    before.find(alike)
}

/// `name`, what `input` records, as another name of what `first` does.
fn alias(name: &syn::Ident, component: &Component, input: &Input, first: &Input) -> TokenStream {
    let (message, other) = (input.message.name(), first.message.name());
    let doc = format!(" What `{message}` records: the same events as `{other}`, by the same type.");
    let first = format_ident!("{}", emits_name(component, first));
    match input.fact {
        true => quote! {
            #[doc = #doc]
            pub type #name = #first;
        },
        false => quote! {
            #[doc = #doc]
            pub type #name<S> = #first<S>;
        },
    }
}

// @spec GEN-ANSWER-001
/// The emits enum `name` of each `events`' list, and of a list of its own: `Each`, in
/// order. Of nothing else, an end or an event that its `emits` does not list among
/// them, so what may be recorded is held where the application is built.
/// `state` its parameter, if it has one.
fn collected(name: &syn::Ident, events: &[syn::Ident], state: &TokenStream) -> TokenStream {
    let lists = (events.iter()).map(|event| (quote!(#event), quote!(.map(#name::#event))));
    let lists = lists.chain([(quote!(#name #state), quote!())]);
    let lists = lists.map(|(item, answered)| {
        quote! {
            impl #state ::core::iter::FromIterator<#item> for #name #state {
                fn from_iter<I: IntoIterator<Item = #item>>(events: I) -> Self {
                    #name::Each(events.into_iter() #answered.collect())
                }
            }
        }
    });
    quote!(#(#lists)*)
}

/// How the emits enum `answer` ends its stream: `and_end`, whose answer nothing is
/// added to, and that answer taken as the enum's own.
/// `state` its parameter, if it has one.
fn ending(name: &syn::Ident, state: &TokenStream) -> TokenStream {
    let root = root();
    quote! {
        impl #state #name #state {
            /// These events, and then the stream's end: it keeps its events, its
            /// handlers are told, and it takes no other command or fact. It is
            /// not reopened, and nothing can be added to this answer.
            pub fn and_end(self) -> #root::markup::Ended<#name #state> {
                #root::markup::Ended::of(#name::AndEnd(::std::boxed::Box::new(self)))
            }
        }

        impl #state From<#root::markup::Ended<#name #state>> for #name #state {
            fn from(ended: #root::markup::Ended<#name #state>) -> Self {
                ended.into_answer()
            }
        }
    }
}

/// The root type of `component`'s streams: a UUID of them, built from one
/// or from a natural key under its aggregate, never bytes.
fn root_type(component: &Component) -> TokenStream {
    let name = format_ident!("{}", root_type_name(component));
    let event = format_ident!("{}Event", component.name);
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
            type Event = #event;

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

/// The root that `field` of the message `self` names, a stream of `aggregate`.
pub(crate) fn derived_root(aggregate: &str, field: &Root) -> TokenStream {
    let root = root();
    let f = prost_field(field.field.name());
    let name = field.field.name();
    match field.kind {
        RootKind::Uuid => quote!(#root::markup::uuid_root::<Self>(#name, &self.#f)),
        RootKind::NaturalKey => {
            quote!(#root::markup::natural_root::<Self>(#aggregate, #name, &self.#f))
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
    let aggregate = &component.aggregate;
    let rooted = match &input.root {
        Some(field) => {
            let root = root();
            let derived = derived_root(aggregate, field);
            quote! {
                impl #m::Rooted for #ty {
                    fn root(&self) -> Result<#root::v1::Uuid, #m::RootError> {
                        #derived
                    }
                }
            }
        }
        None => {
            let root_ty = format_ident!("{}", root_type_name(component));
            quote! {
                impl #m::Unrooted for #ty {
                    type Root = #root_ty;
                }
            }
        }
    };
    quote! {
        impl #m::Sendable for #ty {
            const AGGREGATE: &'static str = #aggregate;
            const FACT: bool = #fact;
        }

        #rooted
    }
}
