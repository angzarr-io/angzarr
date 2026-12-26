//! The client of each aggregate (`<Aggregate>Client`), over angzarr-embedded's
//! `markup::Client`: a function for each message that the aggregate takes, whose
//! call (`<Message>Call`) has a step for each field and then `send`, and what a
//! command that declares refusals answers (`<Command>Answer`). What is the same
//! for every message is the library's.
//!
//! A call has functions of its own ([`OF_THE_CALL`]), and a client one, `new`. A
//! field, or a message, of such a name has the name with `_` after it: protoc
//! takes no message that has a field of that name too.

use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use super::{Field, Layer, Shape, fields_of, ident, root};
use crate::common::{message_name, root_type_name, snake};
use crate::model::{Component, Input};

/// The functions of a call that are no step of a field.
const OF_THE_CALL: [&str; 4] = ["send", "expected_sequence", "correlation_id", "wait_for"];

/// The functions of a client that are of no message.
const OF_THE_CLIENT: [&str; 1] = ["new"];

/// `name` as a function beside `own`.
fn beside(name: &syn::Ident, own: &[&str]) -> syn::Ident {
    match own.iter().any(|own| name == own) {
        true => format_ident!("{name}_"),
        false => name.clone(),
    }
}

/// `<Aggregate>Client`.
fn client_name(component: &Component) -> String {
    format!("{}Client", component.name)
}

/// What the names of `input`'s call and answer start with: its message, led by the
/// aggregate where the message is another package's, which other aggregates may
/// take too.
fn stem(component: &Component, input: &Input) -> String {
    let message = message_name(&input.message);
    match component.at_home(input) {
        true => message,
        false => format!("{}{message}", component.name),
    }
}

/// `<Message>Call`.
fn call_name(component: &Component, input: &Input) -> String {
    format!("{}Call", stem(component, input))
}

/// `<Command>Answer`, of one that declares refusals.
fn answer_name(component: &Component, input: &Input) -> Option<String> {
    (!input.refuses.is_empty()).then(|| format!("{}Answer", stem(component, input)))
}

/// Each type that `component`'s client is made of.
pub(super) fn names(component: &Component) -> Vec<String> {
    if component.inputs.is_empty() {
        return Vec::new();
    }
    let of = |input| {
        let answer = answer_name(component, input);
        answer.into_iter().chain([call_name(component, input)])
    };
    let messages = component.inputs.iter().flat_map(of);
    messages.chain([client_name(component)]).collect()
}

/// The client of `component`; nothing where it takes no message.
pub(super) fn items(component: &Component, at: &Layer) -> TokenStream {
    if component.inputs.is_empty() {
        return quote!();
    }
    let root = root();
    let name = format_ident!("{}", client_name(component));
    let functions = component.inputs.iter().map(|i| function(component, i, at));
    let calls = component.inputs.iter().map(|i| call(component, i, at));
    let allowed = allowed();
    let doc = format!(
        " Calls to `{}`: the coordinator of another program that has it, or of this one. \
         It opens no connection and never sends again by itself.",
        component.aggregate
    );
    quote! {
        #[doc = #doc]
        #[derive(Clone)]
        pub struct #name(#root::markup::Client);

        #allowed
        impl #name {
            /// The client over `calls`: tonic's client, or the application itself.
            pub fn new(calls: impl #root::CommandHandlerCoordinatorService + 'static) -> Self {
                #name(#root::markup::Client::new(calls))
            }

            #(#functions)*
        }

        #(#calls)*
    }
}

/// The lints that a client's functions are let off: they are named by the author's
/// messages and fields, `add` and `clone` among them, and are as long as a message
/// has fields.
fn allowed() -> TokenStream {
    quote! {
        #[allow(
            clippy::should_implement_trait,
            clippy::too_many_lines,
            clippy::wrong_self_convention
        )]
    }
}

/// The function that starts a call of `input`: it takes the root where the
/// message marks no field that names its stream.
fn function(component: &Component, input: &Input, at: &Layer) -> TokenStream {
    let message = message_name(&input.message);
    let function = beside(&ident(&snake(&message)), &OF_THE_CLIENT);
    let call = format_ident!("{}", call_name(component, input));
    let fields = fields_of(&input.message, at).0;
    let holder = holder(&fields);
    let names = fields.iter().map(|f| &f.name);
    let kind = if input.fact { "fact" } else { "command" };
    let doc = format!(" The {kind} `{message}`.");
    let (param, to) = match input.root {
        Some(_) => (None, None),
        None => {
            let ty = format_ident!("{}", root_type_name(component));
            (Some(quote!(, root: #ty)), Some(quote!(.to(root))))
        }
    };
    quote! {
        #[doc = #doc]
        pub fn #function(&self #param) -> #call {
            #call {
                #holder: self.0.call()#to,
                #(#names: ::std::default::Default::default(),)*
            }
        }
    }
}

/// The name of a call's own part beside the message's `fields`.
fn holder(fields: &[Field]) -> syn::Ident {
    match fields.iter().any(|f| f.name == "call") {
        true => format_ident!("call_"),
        false => format_ident!("call"),
    }
}

/// `input`'s call, and what it answers.
fn call(component: &Component, input: &Input, at: &Layer) -> TokenStream {
    let root = root();
    let name = format_ident!("{}", call_name(component, input));
    let message = message_name(&input.message);
    let fields = fields_of(&input.message, at).0;
    let holder = holder(&fields);
    let held = fields.iter().map(|f| {
        let (name, ty) = (&f.name, given(f, input, at));
        match f.shape {
            Shape::Single(_) | Shape::Choice { .. } => quote!(#name: Option<#ty>),
            _ => quote!(#name: #ty),
        }
    });
    let steps = fields.iter().map(|f| step(f, input, at));
    let expects = (!input.fact).then(|| {
        quote! {
            /// The command is decided on the stream at `head`: on one that has
            /// moved past it, as the command declares.
            pub fn expected_sequence(mut self, head: u64) -> Self {
                self.#holder = self.#holder.expected_sequence(head);
                self
            }
        }
    });
    let send = send(component, input, &fields);
    let answer = answer(component, input);
    let allowed = allowed();
    let doc = format!(" A call of `{message}`: a step for each field, then `send`.");
    quote! {
        #answer

        #[doc = #doc]
        #[must_use = "a call does nothing until it is sent"]
        pub struct #name {
            #holder: #root::markup::Call,
            #(#held,)*
        }

        #allowed
        impl #name {
            #(#steps)*

            #expects

            /// What the call belongs to.
            pub fn correlation_id(mut self, id: impl Into<#root::v1::Uuid>) -> Self {
                self.#holder = self.#holder.correlation_id(id);
                self
            }

            /// The handlers that the answer waits for, by name.
            pub fn wait_for(mut self, handlers: impl IntoIterator<Item = impl Into<String>>) -> Self {
                self.#holder = self.#holder.wait_for(handlers);
                self
            }

            #send
        }
    }
}

/// The type that a caller gives `field` of `input`'s message as.
fn given(field: &Field, input: &Input, at: &Layer) -> TokenStream {
    match &field.shape {
        Shape::Choice { aggregate, .. } => {
            at.domain(input.message.package_name(), &aggregate.to_string())
        }
        shape => shape.domain_type(),
    }
}

/// The step that gives `field`: a string as whatever is one, and one that may be
/// left out as itself or as an `Option`.
fn step(field: &Field, input: &Input, at: &Layer) -> TokenStream {
    let name = &field.name;
    let function = beside(name, &OF_THE_CALL);
    let ty = given(field, input, at);
    let (param, value) = match field.shape {
        Shape::Single(_) if ty.to_string() == "String" => {
            (quote!(impl Into<String>), quote!(Some(value.into())))
        }
        Shape::Single(_) | Shape::Choice { .. } => (ty, quote!(Some(value))),
        Shape::Optional(_) => (quote!(impl Into<#ty>), quote!(value.into())),
        Shape::Repeated(_) | Shape::Map(..) => (ty, quote!(value)),
    };
    quote! {
        pub fn #function(mut self, value: #param) -> Self {
            self.#name = #value;
            self
        }
    }
}

/// What `input` answers where it declares refusals: accepted, or refused with one.
fn answer(component: &Component, input: &Input) -> Option<TokenStream> {
    let root = root();
    let name = format_ident!("{}", answer_name(component, input)?);
    let events = format_ident!("{}Event", component.name);
    let refusal = ident(&crate::scaffold::refusal_type(input)?);
    let doc = format!(
        " What `{}` answers: accepted, or one of its refusals.",
        input.message.name()
    );
    Some(quote! {
        #[doc = #doc]
        pub type #name = #root::Answer<#root::Accepted<#events>, #refusal>;
    })
}

/// `send`: the message made of `fields`, handed to the library's call.
fn send(component: &Component, input: &Input, fields: &[Field]) -> TokenStream {
    let root = root();
    let holder = holder(fields);
    let message = ident(&message_name(&input.message));
    let full = input.message.full_name();
    let values = fields.iter().map(|f| {
        let (name, proto) = (&f.name, &f.proto_name);
        match f.shape {
            Shape::Single(_) | Shape::Choice { .. } => {
                quote!(#name: #root::markup::required(#full, #proto, self.#name)?)
            }
            _ => quote!(#name: self.#name),
        }
    });
    let events = format_ident!("{}Event", component.name);
    let answer = match answer_name(component, input) {
        Some(answer) => {
            let answer = format_ident!("{answer}");
            quote!(#answer)
        }
        None => quote!(#root::Accepted<#events>),
    };
    let naming = input.root.as_ref().map(|_| quote!(.naming(&message)?));
    let (known, id, sent) = match (input.fact, input.id_parts.is_empty()) {
        (true, true) => (quote!(&str), quote!(Some(id)), quote!(fact)),
        (true, false) => (
            quote!(impl Into<Option<&str>>),
            quote!(id.into()),
            quote!(fact),
        ),
        (false, _) => {
            let sent = match input.refuses.is_empty() {
                true => quote!(unrefusable),
                false => quote!(command),
            };
            (quote!(impl Into<#root::v1::Uuid>), quote!(id.into()), sent)
        }
    };
    let doc = match (input.fact, input.id_parts.is_empty()) {
        (true, true) => " Records it, once under `id`, its sender's name for it.",
        (true, false) => {
            " Records it, once under `id`, its sender's name for it; without one, \
             once for the parts of it that its type marks."
        }
        (false, _) => " Sends it, decided once under `id`.",
    };
    quote! {
        #[doc = #doc]
        /// A field that it must have and that nobody gave is an error naming it, and
        /// nothing is sent. An answer that has not come within `limit` is a failure
        /// that says so: sending again under the same id is safe.
        pub async fn send(
            self,
            id: #known,
            limit: ::std::time::Duration,
        ) -> Result<#answer, #root::KernelError> {
            let message = #message { #(#values),* };
            self.#holder #naming .#sent(message, #id, limit).await
        }
    }
}
