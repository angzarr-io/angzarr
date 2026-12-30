//! The client of each aggregate (`<Aggregate>Client`), over angzarr-embedded's
//! `markup::Client`: a function for each message that the aggregate takes, whose
//! call (`<Message>Call`) has a step for each field and then its sending, and what
//! a command that declares refusals answers (`<Command>Answer`). What is the same
//! for every message is the library's: a call holds the message's fields alone,
//! and what is said about its sending is a `SendOptions`.
//!
//! The call of a fact is over whoever sends it (`markup::FactCall`), so an ingester's
//! client ([`super::ingest_client`]) has the same. A fact that any aggregate may take has
//! a call for ingesters alone ([`shared`]) where no aggregate of its package takes it.
//!
//! A call has functions of its own ([`OF_THE_CALL`]), and so has a client
//! ([`OF_THE_CLIENT`]). A field, or a message, of such a name is refused
//! ([`members`]).

use proc_macro2::TokenStream;
use prost_reflect::MessageDescriptor;
use quote::{format_ident, quote};

use super::{Field, Layer, Member, Shape, fields_of, ident, named_in, prost_field, root};
use crate::common::{message_name, root_type_name, snake};
use crate::model::{Component, Input, Package};

/// The functions of a call that are no step of a field.
const OF_THE_CALL: &[&str] = &["send", "send_with"];

/// The functions of a client that are of no message.
const OF_THE_CLIENT: &[&str] = &["new"];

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

/// `<Fact>Call`, the call that an ingester sends `fact` by, in the layer of its package.
pub(super) fn fact_call_name(fact: &MessageDescriptor) -> String {
    format!("{}Call", message_name(fact))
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

/// Each function that `component`'s client, or a call of it, has by a name of the
/// author's.
pub(super) fn members(component: &Component) -> impl Iterator<Item = Member> {
    component.inputs.iter().flat_map(|input| {
        let call = call_name(component, input);
        let steps = named_in(&input.message).map(move |(declared, name)| Member {
            declared,
            name: prost_field(&name).to_string(),
            item: call.clone(),
            own: OF_THE_CALL,
        });
        steps.chain([Member {
            declared: input.message.full_name().to_string(),
            name: function_name(input).to_string(),
            item: client_name(component),
            own: OF_THE_CLIENT,
        }])
    })
}

/// The function of a client that starts a call of `input`.
fn function_name(input: &Input) -> syn::Ident {
    ident(&snake(&message_name(&input.message)))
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
            pub fn new(calls: impl Into<#root::markup::Client>) -> Self {
                #name(calls.into())
            }

            #(#functions)*
        }

        #(#calls)*
    }
}

/// The lints that a client's functions are let off: they are named by the author's
/// messages and fields, `add` and `clone` among them, and are as long as a message
/// has fields.
pub(super) fn allowed() -> TokenStream {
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
    let function = function_name(input);
    let call = format_ident!("{}", call_name(component, input));
    let fields = fields_of(&input.message, at).0;
    let holder = holder(&fields);
    let names = fields.iter().map(|f| &f.name);
    let root = root();
    let kind = if input.fact { "fact" } else { "command" };
    let doc = format!(" The {kind} `{message}`.");
    let (param, to) = match input.root {
        Some(_) => (None, None),
        None => {
            let ty = format_ident!("{}", root_type_name(component));
            (Some(quote!(, root: #ty)), Some(quote!(.to(root))))
        }
    };
    let started = match input.fact {
        true => quote!(#root::markup::FactCall::sent_by(self.0.call()#to)),
        false => quote! {
            #call {
                #holder: self.0.call()#to,
                #(#names: ::std::default::Default::default(),)*
            }
        },
    };
    quote! {
        #[doc = #doc]
        pub fn #function(&self #param) -> #call {
            #started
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

/// What a call is made of: the message that it sends, and its fields.
struct Called<'a> {
    name: syn::Ident,
    message: &'a MessageDescriptor,
    fields: Vec<Field>,
}

impl<'a> Called<'a> {
    fn of(name: &str, message: &'a MessageDescriptor, at: &Layer) -> Called<'a> {
        Called {
            name: format_ident!("{name}"),
            message,
            fields: fields_of(message, at).0,
        }
    }

    /// The fields as the call holds them until it is sent.
    fn held(&self, at: &Layer) -> TokenStream {
        let held = self.fields.iter().map(|f| {
            let (name, ty) = (&f.name, given(f, self.message, at));
            match f.shape {
                Shape::Single(_) | Shape::Choice { .. } => quote!(#name: Option<#ty>),
                _ => quote!(#name: #ty),
            }
        });
        quote!(#(#held,)*)
    }

    /// A step for each field.
    fn steps(&self, at: &Layer) -> TokenStream {
        self.fields
            .iter()
            .map(|f| step(f, self.message, at))
            .collect()
    }

    /// The message made of the call's fields; an error naming the first that it must
    /// have and that nobody gave.
    fn made(&self) -> TokenStream {
        let root = root();
        let message = ident(&message_name(self.message));
        let full = self.message.full_name();
        let values = self.fields.iter().map(|f| {
            let (name, proto) = (&f.name, &f.proto_name);
            match f.shape {
                Shape::Single(_) | Shape::Choice { .. } => {
                    quote!(#name: #root::markup::required(#full, #proto, self.#name)?)
                }
                _ => quote!(#name: self.#name),
            }
        });
        quote!(#message { #(#values),* })
    }
}

/// `input`'s call, and what it answers.
fn call(component: &Component, input: &Input, at: &Layer) -> TokenStream {
    let called = Called::of(&call_name(component, input), &input.message, at);
    let message = message_name(&input.message);
    let doc = format!(" A call of `{message}`: a step for each field, then `send` or `send_with`.");
    if input.fact {
        let aggregates = quote!(#[doc = #doc]);
        let send = send(component, input, &called);
        // Another package's fact is handed in by its own package's call ([`shared`]).
        let hand_in = component.at_home(input).then(|| hand_in(Known::of(input)));
        return fact_call(&called, at, &aggregates, Some(send), hand_in);
    }
    let root = root();
    let (name, holder) = (&called.name, holder(&called.fields));
    let (held, steps) = (called.held(at), called.steps(at));
    let send = send(component, input, &called);
    let answer = answer(component, input);
    let allowed = allowed();
    quote! {
        #answer

        #[doc = #doc]
        #[must_use = "a call does nothing until it is sent"]
        pub struct #name {
            #holder: #root::markup::Call,
            #held
        }

        #allowed
        impl #name {
            #steps

            #send
        }
    }
}

/// What the sending of a fact differs by: whether a field of it names its stream, and
/// whether its type marks the parts of its id.
#[derive(Clone, Copy)]
struct Known {
    is_rooted: bool,
    is_marked: bool,
}

impl Known {
    fn of(input: &Input) -> Known {
        Known {
            is_rooted: input.root.is_some(),
            is_marked: !input.id_parts.is_empty(),
        }
    }

    /// The type that a sender gives the id as.
    fn id(self) -> TokenStream {
        match self.is_marked {
            true => quote!(impl Into<Option<&str>>),
            false => quote!(&str),
        }
    }

    fn naming(self) -> Option<TokenStream> {
        self.is_rooted.then(|| quote!(.naming(&message)?))
    }

    /// What an ingester's `send` warns of, the likeliest mistake first.
    fn warning(self) -> TokenStream {
        let parts = self.is_marked.then(|| {
            quote! {
                /// - **Without an id**, two facts for one stream that are alike in the marked
                ///   parts count as one, whatever their other fields hold.
            }
        });
        quote! {
            /// **WARNING: an id names one fact among all that this ingester hands in.**
            /// Another under a known id is dropped, and only `Duplicate` says so:
            /// - **Two feeds that both count from 1**: put the feed's name before the number,
            ///   `"nl:1"` and `"de:1"`.
            /// - **Two facts from one record**, of one type or of two: `"tr_7:from"` and
            ///   `"tr_7:to"`.
            /// - **A correction**: it needs an id of its own.
            #parts
            ///
            /// The ids are kept for 30 days unless the host says otherwise, one that names a
            /// person too. A repeat after that is sent again, and only an aggregate that has
            /// recorded it in this stream still knows it.
        }
    }

    /// What `send` says of the id.
    fn doc(self) -> &'static str {
        match self.is_marked {
            true => {
                " Records it, once under `id`, its sender's name for it; without one, once for \
                 the parts of it that its type marks: two facts of one stream that are alike in \
                 them count as one, and the second is not recorded."
            }
            false => " Records it, once under `id`, its sender's name for it.",
        }
    }
}

/// The call of a fact, over whoever sends it: `send`, over its aggregate's client, where
/// it has one, and `hand_in`, over an ingester's.
fn fact_call(
    called: &Called,
    at: &Layer,
    doc: &TokenStream,
    send: Option<TokenStream>,
    hand_in: Option<TokenStream>,
) -> TokenStream {
    let root = root();
    let name = &called.name;
    let holder = holder(&called.fields);
    let message = ident(&message_name(called.message));
    let names = called.fields.iter().map(|f| &f.name);
    let (held, steps, made) = (called.held(at), called.steps(at), called.made());
    let allowed = allowed();
    let by = match send {
        Some(_) => quote!(<T = #root::markup::Call>),
        None => quote!(<T>),
    };
    let send = send.map(|send| quote!(impl #name { #send }));
    let hand_in = hand_in.map(|hand_in| {
        quote! {
            impl #name<#root::markup::HandIn<'_>> { #hand_in }
        }
    });
    quote! {
        #doc
        #[must_use = "a call does nothing until it is sent"]
        pub struct #name #by {
            #holder: T,
            #held
        }

        #[allow(clippy::too_many_lines)]
        impl<T> #root::markup::FactCall<T> for #name<T> {
            type Fact = #message;

            fn sent_by(by: T) -> Self {
                #name {
                    #holder: by,
                    #(#names: ::std::default::Default::default(),)*
                }
            }

            fn made(self) -> Result<(T, #message), #root::KernelError> {
                let made = #made;
                Ok((self.#holder, made))
            }
        }

        #allowed
        impl<T> #name<T> {
            #steps
        }

        #send

        #hand_in
    }
}

/// The call of `fact`, which any aggregate may take, by an ingester: the only one that
/// its own package has of it.
pub(super) fn shared(fact: &MessageDescriptor, at: &Layer) -> TokenStream {
    let called = Called::of(&fact_call_name(fact), fact, at);
    let doc = format!(
        " An ingester's call of `{}`: a step for each field, then `send`.",
        message_name(fact)
    );
    let known = Known {
        is_rooted: false,
        is_marked: !crate::model::id_parts(fact).is_empty(),
    };
    let hand_in = hand_in(known);
    fact_call(&called, at, &quote!(#[doc = #doc]), None, Some(hand_in))
}

/// Each fact of `package` that an ingester's call of it is [`shared`] of: that no aggregate
/// of the package takes, whose call of it would be the same.
pub(super) fn shared_facts(package: &Package) -> impl Iterator<Item = &MessageDescriptor> {
    let taken = |fact: &MessageDescriptor| package.components.iter().any(|c| c.takes(fact));
    package.shared_facts.iter().filter(move |fact| !taken(fact))
}

/// The type that a caller gives `field` of `message` as.
fn given(field: &Field, message: &MessageDescriptor, at: &Layer) -> TokenStream {
    match &field.shape {
        Shape::Choice { aggregate, .. } => {
            at.domain(message.package_name(), &aggregate.to_string())
        }
        shape => shape.domain_type(),
    }
}

/// The step that gives `field`: a string as whatever is one, and one that may be
/// left out as itself or as an `Option`.
fn step(field: &Field, message: &MessageDescriptor, at: &Layer) -> TokenStream {
    let name = &field.name;
    let ty = given(field, message, at);
    let (param, value) = match field.shape {
        Shape::Single(_) if ty.to_string() == "String" => {
            (quote!(impl Into<String>), quote!(Some(value.into())))
        }
        Shape::Single(_) | Shape::Choice { .. } => (ty, quote!(Some(value))),
        Shape::Optional(_) => (quote!(impl Into<#ty>), quote!(value.into())),
        Shape::Repeated(_) | Shape::Map(..) => (ty, quote!(value)),
    };
    quote! {
        pub fn #name(mut self, value: #param) -> Self {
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

/// `send` and `send_with` of `called`, `input`'s call: the message made of its fields,
/// handed to the library's call.
fn send(component: &Component, input: &Input, called: &Called) -> TokenStream {
    let root = root();
    let holder = holder(&called.fields);
    let events = format_ident!("{}Event", component.name);
    let answer = match answer_name(component, input) {
        Some(answer) => {
            let answer = format_ident!("{answer}");
            quote!(#answer)
        }
        None => quote!(#root::Accepted<#events>),
    };
    let known = Known::of(input);
    let (id, doc) = match input.fact {
        true => (known.id(), known.doc()),
        false => (
            quote!(impl Into<#root::v1::Uuid>),
            " Sends it, decided once under `id`.",
        ),
    };
    let (call, sent) = match (input.fact, input.refuses.is_empty()) {
        (true, _) => (quote!(call), quote!(fact)),
        (false, true) => (quote!(self.#holder), quote!(unrefusable)),
        (false, false) => (quote!(self.#holder), quote!(command)),
    };
    let made = match input.fact {
        true => quote!(let (call, message) = #root::markup::FactCall::made(self)?;),
        false => {
            let made = called.made();
            quote!(let message = #made;)
        }
    };
    let naming = known.naming();
    quote! {
        #[doc = #doc]
        /// A field that it must have and that nobody gave is an error naming it, and
        /// nothing is sent. An answer that has not come within the client's limit, 30
        /// seconds unless it says otherwise, is a failure that says so: sending again
        /// under the same id is safe.
        pub async fn send(self, id: #id) -> Result<#answer, #root::KernelError> {
            self.send_with(#root::SendOptions::new(id)).await
        }

        /// As `send`, with what else `options` says about the sending.
        pub async fn send_with(
            self,
            options: #root::SendOptions<#id>,
        ) -> Result<#answer, #root::KernelError> {
            #made
            #call #naming .#sent(message, options).await
        }
    }
}

/// `send` of a fact's call over an ingester's client.
fn hand_in(known: Known) -> TokenStream {
    let root = root();
    let (id, naming, doc) = (known.id(), known.naming(), known.doc());
    let warning = known.warning();
    quote! {
        #[doc = #doc]
        /// Once it is `Ok` the source may forget the record, and the place of its feed is
        /// saved where it is of one. `Applied`: the fact is saved, and its aggregate records
        /// it after that. `Duplicate`: the ingester has taken in one with this id before,
        /// whatever its type and whichever stream it names now, and this one is not recorded.
        ///
        #warning
        ///
        /// A field that it must have and that nobody gave is an error naming it, and
        /// nothing is saved. After any other error it may have been, as after a call given
        /// up at the client's limit, 30 seconds unless it says otherwise (`within`): of a
        /// feed, ask for the feed again; else send again with the same id.
        pub async fn send(
            self,
            id: #id,
        ) -> Result<#root::v1::DeliveryOutcome, #root::KernelError> {
            let (call, message) = #root::markup::FactCall::made(self)?;
            call #naming .fact(message, id).await
        }
    }
}
