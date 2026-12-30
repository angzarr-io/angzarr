//! The client of each aggregate (`<Aggregate>Client`), over angzarr-embedded's
//! `markup::Client`: a function for each message that the aggregate takes, whose
//! call (`<Message>Call`) has a step for each field and then its sending, and what
//! a command that declares refusals answers (`<Command>Answer`). The same call is what
//! a policy or a reactor builds the message by ([`super::outputs`]): it is generic over
//! what holds it, and only its `send` differs. What is the same
//! for every message is the library's: a call holds the message's fields alone,
//! and what is said about its sending is a `SendOptions`.
//!
//! The call of a fact is over whoever sends it (`markup::FactCall`), so an ingester's
//! client ([`super::ingest_client`]) has the same. A fact that any aggregate may take has
//! a call of its own ([`shared`]) where no aggregate of its package takes it.
//!
//! A message that is there whole is sent by the client's `send` and `send_to`, each with a
//! form that takes a `SendOptions` ([`sending`]). They and the call send by one function,
//! the message's `markup::Takes` ([`takes`]), so what they take and answer is the same.
//!
//! A call has functions of its own ([`OF_THE_CALL`]), and so has a client
//! ([`OF_THE_CLIENT`]). A field, or a message, of such a name is refused
//! ([`members`]).

use proc_macro2::TokenStream;
use prost_reflect::MessageDescriptor;
use quote::{format_ident, quote};

use super::{Field, Layer, Member, Shape, fields_of, ident, named_in, outputs, prost_field, root};
use crate::common::{message_name, root_type_name, snake};
use crate::model::{Component, Input, Package};

/// The functions of a call that are no step of a field.
const OF_THE_CALL: &[&str] = &["send", "send_with"];

/// The functions of a client that are of no message.
const OF_THE_CLIENT: &[&str] = &["new"];

/// The functions of a client that send a message that is there whole. A message of such a
/// name has no function of its own: it is sent by one of these.
const OF_THE_SENDING: &[&str] = &["send", "send_with", "send_to", "send_to_with"];

/// Whether `message` has a function of its own name on a client.
fn is_free(message: &MessageDescriptor) -> bool {
    !OF_THE_SENDING.contains(&function_name(message).to_string().as_str())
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
pub(super) fn call_name(component: &Component, input: &Input) -> String {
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
    let sent = outputs::names(component);
    (messages.chain([client_name(component)]).chain(sent)).collect()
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
            name: function_name(&input.message).to_string(),
            item: client_name(component),
            own: OF_THE_CLIENT,
        }])
    })
}

/// The function that starts a call of `message`.
pub(super) fn function_name(message: &MessageDescriptor) -> syn::Ident {
    ident(&snake(&message_name(message)))
}

/// The client of `component`, and the builders of a policy's messages for it, but for those
/// of the `shared` facts, which any aggregate may take; nothing where it takes no message.
pub(super) fn items(
    component: &Component,
    shared: &[MessageDescriptor],
    at: &Layer,
) -> TokenStream {
    if component.inputs.is_empty() {
        return quote!();
    }
    let root = root();
    let name = format_ident!("{}", client_name(component));
    let free = component.inputs.iter().filter(|i| is_free(&i.message));
    let functions = free.map(|i| function(component, i, at));
    let sending = sending(component);
    let calls = component.inputs.iter().map(|i| call(component, i, at));
    let outputs = outputs::items(component, shared, at);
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

            #sending

            #(#functions)*
        }

        #(#calls)*

        // Of a client of one message, another is refused by this trait's words, not as a
        // mismatch.
        impl #root::markup::Takes<#root::markup::Unsendable> for #name {
            type Stream = #root::markup::ByField;
            type Id = #root::v1::Uuid;
            type Answer = #root::markup::Unsendable;

            async fn sent(
                _: #root::markup::Call,
                never: #root::markup::Unsendable,
                _: #root::SendOptions<Self::Id>,
            ) -> Result<Self::Answer, #root::KernelError> {
                match never {}
            }
        }

        #outputs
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

/// What is said at `input`'s function: what it sends and where, and what the compiler does
/// not find in it, with the form in which it does.
fn said(input: &Input) -> String {
    let ty = message_name(&input.message);
    let kind = if input.fact { "fact" } else { "command" };
    let (to, whole) = match input.root {
        Some(_) => (
            "the stream that its field names",
            format!("send({ty} {{ .. }}, id)"),
        ),
        None => ("`root`", format!("send_to(root, {ty} {{ .. }}, id)")),
    };
    if input.message.fields().len() == 0 {
        return format!("The {kind} `{ty}`, to {to}: `send(id)` sends it.");
    }
    format!(
        "The {kind} `{ty}`, to {to}: a step for each field, then `send(id)`.\n\n\
         The compiler does not find a field that nobody gave, nor one that is added to the \
         message later. One that it must have is an error that names it, and nothing is sent. \
         One that may be left out, a list or a map is found by nobody. `{whole}` names every \
         field, so there the compiler finds both."
    )
}

/// The function that starts a call of `input`: it takes the root where the
/// message marks no field that names its stream.
fn function(component: &Component, input: &Input, at: &Layer) -> TokenStream {
    let function = function_name(&input.message);
    let call = format_ident!("{}", call_name(component, input));
    let fields = fields_of(&input.message, at).0;
    let holder = holder(&fields);
    let names = fields.iter().map(|f| &f.name);
    let doc = outputs::docs(&said(input));
    let (param, to) = match input.root {
        Some(_) => (None, None),
        None => {
            let ty = format_ident!("{}", root_type_name(component));
            (Some(quote!(, root: #ty)), Some(quote!(.to(root))))
        }
    };
    quote! {
        #doc
        pub fn #function(&self #param) -> #call {
            #call {
                #holder: self.0.call()#to,
                #(#names: ::std::default::Default::default(),)*
            }
        }
    }
}

/// The name of a call's own part beside the message's `fields`.
pub(super) fn holder(fields: &[Field]) -> syn::Ident {
    match fields.iter().any(|f| f.name == "call") {
        true => format_ident!("call_"),
        false => format_ident!("call"),
    }
}

/// `input`'s call, what it answers, and how it is sent by a client.
fn call(component: &Component, input: &Input, at: &Layer) -> TokenStream {
    let root = root();
    let name = format_ident!("{}", call_name(component, input));
    let client = quote!(#root::markup::Call);
    let call = steps(&name, Some(&client), &input.message, at);
    let send = send(component, input);
    let takes = takes(component, input);
    let answer = answer(component, input);
    // Another package's fact is handed in by its own package's call ([`shared`]).
    let handed = input.fact && component.at_home(input);
    let hand_in = handed.then(|| ingesters(&name, &input.message, Known::of(input), at));
    quote! {
        #answer

        #takes

        #call

        impl #name {
            #send
        }

        #hand_in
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

/// How an ingester sends the call `name` of `message`, a fact.
fn ingesters(
    name: &syn::Ident,
    message: &MessageDescriptor,
    known: Known,
    at: &Layer,
) -> TokenStream {
    let root = root();
    let fields = fields_of(message, at).0;
    let holder = holder(&fields);
    let names = fields.iter().map(|f| &f.name);
    let hand_in = hand_in(known);
    quote! {
        impl<ToT> #root::markup::FactCall<ToT> for #name<ToT> {
            fn sent_by(by: ToT) -> Self {
                #name {
                    #holder: by,
                    #(#names: ::std::default::Default::default(),)*
                }
            }
        }

        impl #name<#root::markup::HandIn<'_>> { #hand_in }
    }
}

/// The call of `fact`, which any aggregate may take: the only one that its own package has
/// of it.
pub(super) fn shared(fact: &MessageDescriptor, at: &Layer) -> TokenStream {
    let name = format_ident!("{}", fact_call_name(fact));
    let known = Known {
        is_rooted: false,
        is_marked: !crate::model::id_parts(fact).is_empty(),
    };
    let call = steps(&name, None, fact, at);
    let hand_in = ingesters(&name, fact, known, at);
    quote!(#call #hand_in)
}

/// Each fact of `package` that an ingester's call of it is [`shared`] of: that no aggregate
/// of the package takes, whose call of it would be the same. One with a field `send` has no
/// call, for the call's last step has that name.
pub(super) fn shared_facts(package: &Package) -> impl Iterator<Item = &MessageDescriptor> {
    let taken = |fact: &MessageDescriptor| package.components.iter().any(|c| c.takes(fact));
    package
        .shared_facts
        .iter()
        .filter(move |fact| !taken(fact) && !outputs::has_a_send(fact))
}

/// The call `name` of `message`: a step for each field, and the message that they make. It
/// is held by `holder` where its user names no other.
pub(super) fn steps(
    name: &syn::Ident,
    held_by: Option<&TokenStream>,
    message: &MessageDescriptor,
    at: &Layer,
) -> TokenStream {
    let root = root();
    let fields = fields_of(message, at).0;
    let holder = holder(&fields);
    let held = fields.iter().map(|f| {
        let (name, ty) = (&f.name, given(f, message, at));
        match f.shape {
            Shape::Single(_) | Shape::Choice { .. } => quote!(#name: Option<#ty>),
            _ => quote!(#name: #ty),
        }
    });
    let steps = fields.iter().map(|f| step(f, message, at));
    let made = made(message, &fields);
    let ty = ident(&message_name(message));
    let default = held_by.map(|holder| quote!(= #holder));
    let allowed = allowed();
    let doc = format!(
        " A call of `{ty}`: a step for each field, then a client's `send` or `send_with`, or \
         the `send` of a policy or of an ingester."
    );
    quote! {
        #[doc = #doc]
        #[must_use = "a call does nothing until it is sent"]
        pub struct #name<ToT #default> {
            #holder: ToT,
            #(#held,)*
        }

        #allowed
        impl<ToT> #name<ToT> {
            #(#steps)*
        }

        impl<ToT> #root::markup::Filled for #name<ToT> {
            type To = ToT;
            type Message = #ty;

            fn filled(self) -> (ToT, Result<#ty, #root::WireError>) {
                let message = #made;
                (self.#holder, message)
            }
        }
    }
}

/// `message` made of what was given of its `fields`; an error naming the first that it must
/// have and that nobody gave.
fn made(message: &MessageDescriptor, fields: &[Field]) -> TokenStream {
    let root = root();
    let ty = ident(&message_name(message));
    let full = message.full_name();
    let values = fields.iter().map(|f| {
        let (name, proto) = (&f.name, &f.proto_name);
        match f.shape {
            Shape::Single(_) | Shape::Choice { .. } => {
                quote!(#name: #root::markup::required(#full, #proto, self.#name)?)
            }
            _ => quote!(#name: self.#name),
        }
    });
    let made = quote!(Ok(#ty { #(#values),* }));
    let must_have = |f: &Field| matches!(f.shape, Shape::Single(_) | Shape::Choice { .. });
    match fields.iter().any(must_have) {
        true => quote!((|| #made)()),
        false => made,
    }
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

/// The functions of `component`'s client that send a message that is there whole.
fn sending(component: &Component) -> TokenStream {
    let root = root();
    let of = format_ident!("{}", root_type_name(component));
    let answer = quote!(<Self as #root::markup::Takes<MessageT>>::Answer);
    // Asked by a trait of its own, which says what to write instead.
    let bounds = |named: TokenStream| {
        quote! {
            Self: #root::markup::Takes<MessageT>,
            <Self as #root::markup::Takes<MessageT>>::Stream: #root::markup::#named<MessageT>,
            IdT: #root::markup::IdFor<<Self as #root::markup::Takes<MessageT>>::Id>,
        }
    };
    let (by_field, by_root) = (bounds(quote!(NamedByField)), bounds(quote!(NamedByRoot)));
    let taken: Vec<String> = (component.inputs.iter())
        .filter(|input| !is_free(&input.message))
        .map(|input| {
            let ty = message_name(&input.message);
            let function = function_name(&input.message);
            format!(" `{ty}` has no `{function}` of its own to build it by: it is sent whole.")
        })
        .collect();
    let taken = taken.iter().map(|line| quote!(#[doc = #line]));
    quote! {
        /// Sends `message`, whole, under `id`, to the stream that its own field names. A
        /// command's id is a UUID; a fact's is its sender's name for it, and may be `None`
        /// where the type marks the parts of it. The answer is that of the function named
        /// after the message, which builds it field by field. Here the compiler finds a
        /// field that nobody gave, and one that is added to the message later.
        #(#taken)*
        pub async fn send<MessageT, IdT>(
            &self,
            message: MessageT,
            id: IdT,
        ) -> Result<#answer, #root::KernelError>
        where
            #by_field
        {
            self.send_with(message, #root::SendOptions::new(id)).await
        }

        /// As `send`, with what else `options` says about the sending.
        pub async fn send_with<MessageT, IdT>(
            &self,
            message: MessageT,
            options: #root::SendOptions<IdT>,
        ) -> Result<#answer, #root::KernelError>
        where
            #by_field
        {
            <Self as #root::markup::Takes<MessageT>>::sent(self.0.call(), message, options.id_for())
                .await
        }

        /// As `send`, of a message that has no field to name its stream: to `root`.
        pub async fn send_to<MessageT, IdT>(
            &self,
            root: #of,
            message: MessageT,
            id: IdT,
        ) -> Result<#answer, #root::KernelError>
        where
            #by_root
        {
            self.send_to_with(root, message, #root::SendOptions::new(id)).await
        }

        /// As `send_to`, with what else `options` says about the sending.
        pub async fn send_to_with<MessageT, IdT>(
            &self,
            root: #of,
            message: MessageT,
            options: #root::SendOptions<IdT>,
        ) -> Result<#answer, #root::KernelError>
        where
            #by_root
        {
            let call = self.0.call().to(root);
            <Self as #root::markup::Takes<MessageT>>::sent(call, message, options.id_for()).await
        }
    }
}

/// What `input` answers its sender, refusals or none.
fn answered(component: &Component, input: &Input) -> TokenStream {
    match answer_name(component, input) {
        Some(answer) => {
            let answer = format_ident!("{answer}");
            quote!(#answer)
        }
        None => {
            let root = root();
            let events = format_ident!("{}Event", component.name);
            quote!(#root::Accepted<#events>)
        }
    }
}

/// How `component`'s client sends `input`, built or whole.
fn takes(component: &Component, input: &Input) -> TokenStream {
    let root = root();
    let client = format_ident!("{}", client_name(component));
    let ty = ident(&message_name(&input.message));
    let answer = answered(component, input);
    let (stream, naming) = match input.root {
        Some(_) => (quote!(ByField), Some(quote!(.naming(&message)?))),
        None => (quote!(ByRoot), None),
    };
    let (id, sent) = match (input.fact, input.id_parts.is_empty()) {
        (true, true) => (quote!(String), quote!(fact)),
        (true, false) => (quote!(#root::markup::FactName), quote!(fact)),
        (false, _) => {
            let sent = match input.refuses.is_empty() {
                true => quote!(unrefusable),
                false => quote!(command),
            };
            (quote!(#root::v1::Uuid), sent)
        }
    };
    quote! {
        impl #root::markup::Takes<#ty> for #client {
            type Stream = #root::markup::#stream;
            type Id = #id;
            type Answer = #answer;

            async fn sent(
                call: #root::markup::Call,
                message: #ty,
                options: #root::SendOptions<Self::Id>,
            ) -> Result<#answer, #root::KernelError> {
                call #naming .#sent(message, options).await
            }
        }
    }
}

/// `send` and `send_with` of a client's call of `input`.
fn send(component: &Component, input: &Input) -> TokenStream {
    let root = root();
    let client = format_ident!("{}", client_name(component));
    let ty = ident(&message_name(&input.message));
    let answer = answered(component, input);
    let into = match input.fact && !input.id_parts.is_empty() {
        true => quote!(options.id_into::<Option<&str>>().id_into()),
        false => quote!(options.id_into()),
    };
    let known = Known::of(input);
    let (id, doc) = match input.fact {
        true => (known.id(), known.doc()),
        false => (
            quote!(impl Into<#root::v1::Uuid>),
            " Sends it, decided once under `id`.",
        ),
    };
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
            let (call, message) = #root::markup::Filled::filled(self);
            <#client as #root::markup::Takes<#ty>>::sent(call, message?, #into).await
        }
    }
}

/// `send` of a fact's call over an ingester's client.
fn hand_in(known: Known) -> TokenStream {
    let root = root();
    let (id, naming, doc) = (known.id(), known.naming(), known.doc());
    let warning = known.warning();
    let given = (known.is_marked).then(|| quote!(let id: Option<&str> = id.into();));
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
            let (call, message) = #root::markup::Filled::filled(self);
            let message = message?;
            #given
            call #naming .fact(message, id).await
        }
    }
}
