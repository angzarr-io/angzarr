//! The builders of a policy's and a reactor's messages (rulings 786 and 787): for each
//! aggregate a trait over angzarr-embedded's `markup::Outputs` (`<Aggregate>Outputs`), with
//! a function for each message that it takes, and one such trait for each fact that any
//! aggregate may take (`<Fact>Outputs`), in the layer that declares it. What a function
//! starts is the message's one call ([`super::client`]); its last step, `send`, answers the
//! outputs with the message among them, sent as one that its author made whole.
//!
//! A compensation, one fact to the stream that is followed, is built the same way over
//! `markup::Compensation` (`<Aggregate>Compensations`).
//!
//! `Outputs` has functions of its own ([`OF_THE_OUTPUTS`]), which are found before a
//! trait's. A message of such a name has no function here: it is sent whole.

use proc_macro2::TokenStream;
use prost_reflect::MessageDescriptor;
use quote::{format_ident, quote};

use super::client::{allowed, call_name, function_name, holder, steps};
use super::{Layer, Package, fields_of, ident, named_in, prost_field, root};
use crate::common::{message_name, root_type_name, wrap};
use crate::model::{Component, Input};

/// The functions of `Outputs` that a chain can go on with.
const OF_THE_OUTPUTS: &[&str] = &[
    "send",
    "send_to",
    "send_to_any",
    "delete",
    "is_empty",
    "into_outputs",
];

/// Each trait that `component`'s messages are built by.
pub(super) fn names(component: &Component) -> Vec<String> {
    let outputs = name(&component.name);
    let compensates = component.inputs.iter().any(|input| input.fact);
    let compensations = compensates.then(|| compensations_name(component));
    [outputs].into_iter().chain(compensations).collect()
}

/// `<Aggregate>Compensations`.
fn compensations_name(component: &Component) -> String {
    format!("{}Compensations", component.name)
}

/// The trait of the messages of `whose`, an aggregate or a fact that any may take.
fn name(whose: &str) -> String {
    format!("{whose}Outputs")
}

/// How one message is sent.
enum Way {
    /// To the stream that its own field names.
    Rooted,
    /// To a root of its one aggregate, of this type.
    To(syn::Ident),
    /// To a root of any aggregate.
    ToAny,
}

/// One message with a function here.
struct Sent<'a> {
    message: &'a MessageDescriptor,
    fact: bool,
    call: syn::Ident,
    way: Way,
}

/// Whether `message` has a function of its own name on `Outputs`.
fn is_free(message: &MessageDescriptor) -> bool {
    !OF_THE_OUTPUTS.contains(&function_name(message).to_string().as_str())
}

/// The messages that `component` takes and that one of its senders reaches by its type
/// alone: all but a fact that any aggregate may take, whose functions are its own layer's.
fn own<'a>(component: &'a Component, shared: &[MessageDescriptor]) -> Vec<&'a Input> {
    let own = component.inputs.iter();
    own.filter(|input| component.at_home(input) && !shared.contains(&input.message))
        .collect()
}

/// `<Aggregate>Outputs`, and how each call of `component`'s messages is sent by it; nothing
/// where every message that it takes is one that any aggregate may.
pub(super) fn items(
    component: &Component,
    shared: &[MessageDescriptor],
    at: &Layer,
) -> TokenStream {
    let (free, taken): (Vec<&Input>, Vec<&Input>) =
        (own(component, shared).into_iter()).partition(|input| is_free(&input.message));
    let sent = free.into_iter().map(|input| Sent {
        message: &input.message,
        fact: input.fact,
        call: format_ident!("{}", call_name(component, input)),
        way: match input.root {
            Some(_) => Way::Rooted,
            None => Way::To(format_ident!("{}", root_type_name(component))),
        },
    });
    let mut doc = format!(
        "What a policy or a reactor sends `{}`: a function for each message that it takes, \
         on the `Outputs` of one whose `sends` lists it.",
        component.aggregate
    );
    for input in taken {
        doc.push_str(&no_function(&input.message));
    }
    let mut items = builders(&component.name, &doc, &sent.collect::<Vec<_>>(), at);
    items.extend(compensations(component, at));
    items
}

/// `<Aggregate>Compensations`: a function for each fact of `component`, over
/// `markup::Compensation`, by which the handlers that follow it build what they answer to a
/// refusal; nothing where it takes none. Its stream is the one that is followed, so no
/// function takes a root.
fn compensations(component: &Component, at: &Layer) -> TokenStream {
    let facts: Vec<&Input> = component.inputs.iter().filter(|i| i.fact).collect();
    if facts.is_empty() {
        return quote!();
    }
    let root = root();
    let name = format_ident!("{}", compensations_name(component));
    let of = quote!(#root::markup::Compensation<CompensationT>);
    let doc = docs(&format!(
        "What a policy or a reactor that follows `{}` compensates a refusal with: a function \
         for each fact that it takes, on `Compensation::new()`. A step for each field, then \
         `send()?`, which answers what `refused` does, `Some` of the fact, or an error naming a \
         field that it must have and that nobody gave. The compiler does not find that field, \
         nor one that is added to the fact later; of `Some(<Fact> {{ .. }})` it finds both.",
        component.aggregate
    ));
    let allowed = allowed();
    let signatures: Vec<TokenStream> = (facts.iter())
        .map(|input| {
            let function = function_name(&input.message);
            let call = format_ident!("{}", call_name(component, input));
            quote!(fn #function(self) -> #call<#of>)
        })
        .collect();
    let docs = facts.iter().map(|input| {
        let doc = format!(" The fact `{}`.", message_name(&input.message));
        quote!(#[doc = #doc])
    });
    let bodies = facts.iter().map(|input| {
        let call = format_ident!("{}", call_name(component, input));
        empty(&call, &input.message, &quote!(self), at)
    });
    let sends = facts.iter().map(|input| {
        let call = format_ident!("{}", call_name(component, input));
        let ty = ident(&message_name(&input.message));
        quote! {
            impl<CompensationT: From<#ty>> #call<#of> {
                /// The compensation: `Some` of the fact.
                pub fn send(self) -> Result<Option<CompensationT>, #root::WireError> {
                    let (_, fact) = #root::markup::Filled::filled(self);
                    fact.map(|fact| Some(fact.into()))
                }
            }
        }
    });
    quote! {
        #doc
        #allowed
        pub trait #name<CompensationT>: Sized {
            #(#docs #signatures;)*
        }

        impl<CompensationT> #name<CompensationT> for #of {
            #(#signatures { #bodies })*
        }

        #(#sends)*
    }
}

/// Why `message` has no function, which its author is told by its name.
fn no_function(message: &MessageDescriptor) -> String {
    let ty = message_name(message);
    let function = function_name(message);
    format!(
        " `{ty}` has no function here, for `Outputs` has a `{function}` itself: it is sent whole, as `{ty} {{ .. }}`."
    )
}

/// Whether a field of `fact` is called as the last step of its builder is.
fn has_a_send(fact: &MessageDescriptor) -> bool {
    named_in(fact).any(|(_, name)| prost_field(&name) == "send")
}

/// Each fact of `package` that any aggregate may take and that has a builder.
fn shared(package: &Package) -> impl Iterator<Item = &MessageDescriptor> {
    let facts = package.shared_facts.iter();
    facts.filter(|fact| is_free(fact) && !has_a_send(fact))
}

/// What is said at `message` itself: of a fact that any aggregate may take and that has no
/// builder, why. It has a trait to itself, so there is no other place for it.
pub(super) fn said_of(package: &Package, message: &MessageDescriptor) -> Option<TokenStream> {
    let ty = message_name(message);
    let why = match package.shared_facts.contains(message) {
        true if !is_free(message) => {
            let function = function_name(message);
            format!("`Outputs` has a `{function}` itself")
        }
        true if has_a_send(message) => {
            "the last step of a builder is called `send`, as its field is".to_string()
        }
        _ => return None,
    };
    Some(docs(&format!(
        "A policy or a reactor has no function to build it by, for {why}. It is sent whole: \
         `send_to_any(root, {ty} {{ .. }})`."
    )))
}

/// Whether an aggregate of `package` takes `fact`, whose client then has its call.
fn is_called(package: &Package, fact: &MessageDescriptor) -> bool {
    package.components.iter().any(|c| c.takes(fact))
}

/// Each type that the builders of `package`'s facts for any aggregate are made of, after the
/// fact.
pub(super) fn shared_names(package: &Package) -> Vec<(String, String)> {
    shared(package)
        .flat_map(|fact| {
            let ty = message_name(fact);
            let call = (!is_called(package, fact)).then(|| format!("{ty}Call"));
            let names = [name(&ty)].into_iter().chain(call);
            names.map(|name| (fact.full_name().to_string(), name))
        })
        .collect()
}

/// `<Fact>Outputs` of each fact of `package` that any aggregate may take, with its call
/// where no client in this layer has it.
pub(super) fn shared_items(package: &Package, at: &Layer) -> TokenStream {
    let mut items = TokenStream::new();
    for fact in shared(package) {
        let ty = message_name(fact);
        let call = format_ident!("{ty}Call");
        if !is_called(package, fact) {
            items.extend(steps(&call, None, fact, at));
        }
        let doc = format!(
            "What a policy or a reactor sends any aggregate that takes `{ty}`: the root says \
             which, on the `Outputs` of one whose `sends` lists the fact."
        );
        let sent = Sent {
            message: fact,
            fact: true,
            call,
            way: Way::ToAny,
        };
        items.extend(builders(&ty, &doc, &[sent], at));
    }
    items
}

/// The trait of `whose` messages, `sent`, documented `doc`; nothing for none.
fn builders(whose: &str, doc: &str, sent: &[Sent], at: &Layer) -> TokenStream {
    if sent.is_empty() {
        return quote!();
    }
    let root = root();
    let name = format_ident!("{}", name(whose));
    let doc = docs(doc);
    let allowed = allowed();
    let signatures: Vec<TokenStream> = sent.iter().map(signature).collect();
    let docs = sent.iter().map(|one| docs(&said(one)));
    let bodies = sent.iter().map(|one| begun(one, at));
    let sends = sent.iter().map(send);
    quote! {
        #doc
        #allowed
        pub trait #name<MarkerT>: Sized {
            #(#docs #signatures;)*
        }

        impl<MarkerT> #name<MarkerT> for #root::markup::Outputs<MarkerT> {
            #(#signatures { #bodies })*
        }

        #(#sends)*
    }
}

/// `text` as a doc comment, wrapped, a paragraph after each empty line.
pub(super) fn docs(text: &str) -> TokenStream {
    let lines = text.split('\n').flat_map(|paragraph| {
        let wrapped = wrap(paragraph, 80);
        let lines: Vec<String> = wrapped.lines().map(|line| format!(" {line}")).collect();
        match lines.is_empty() {
            true => vec![String::new()],
            false => lines,
        }
    });
    quote!(#(#[doc = #lines])*)
}

/// What is said at `sent`'s function: what it sends and where, and what the compiler does
/// not find in it, with the form in which it does.
fn said(sent: &Sent) -> String {
    let ty = message_name(sent.message);
    let kind = if sent.fact { "fact" } else { "command" };
    let (to, whole) = match sent.way {
        Way::Rooted => (
            "the stream that its field names",
            format!("send({ty} {{ .. }})"),
        ),
        Way::To(_) => ("`root`", format!("send_to(root, {ty} {{ .. }})")),
        Way::ToAny => ("`root`", format!("send_to_any(root, {ty} {{ .. }})")),
    };
    if sent.message.fields().len() == 0 {
        return format!("The {kind} `{ty}`, to {to}: `send()` sends it.");
    }
    format!(
        "The {kind} `{ty}`, to {to}: a step for each field, then `send()`.\n\n\
         The compiler does not find a field that nobody gave, nor one that is added to the \
         message later. One that it must have is found as this runs: nothing is sent, and the \
         event is a dead letter that names it. Of one that may be left out, of a list and of a \
         map nobody says so: a test that compares the whole message finds it. `{whole}` \
         names every field, so there the compiler finds both."
    )
}

/// What holds `sent`'s call until it is sent.
fn held(sent: &Sent) -> TokenStream {
    let root = root();
    match &sent.way {
        Way::Rooted => quote!(#root::markup::Outputs<MarkerT>),
        Way::To(of) => quote!((#root::markup::Outputs<MarkerT>, #of)),
        Way::ToAny => quote!((#root::markup::Outputs<MarkerT>, RootT)),
    }
}

/// The function that starts `sent`'s call.
fn signature(sent: &Sent) -> TokenStream {
    let root = root();
    let (function, call) = (function_name(sent.message), &sent.call);
    let ty = ident(&message_name(sent.message));
    let held = held(sent);
    let (generic, param, bound) = match &sent.way {
        Way::Rooted => (None, None, None),
        Way::To(of) => (None, Some(quote!(, root: #of)), None),
        Way::ToAny => (
            Some(quote!(<RootT>)),
            Some(quote!(, root: RootT)),
            Some(quote!(RootT: #root::markup::AggregateRoot,)),
        ),
    };
    quote! {
        fn #function #generic (self #param) -> #call<#held>
        where
            MarkerT: #root::markup::Sends<#ty>,
            #bound
    }
}

/// `sent`'s call with no field given yet.
fn begun(sent: &Sent, at: &Layer) -> TokenStream {
    let held = match sent.way {
        Way::Rooted => quote!(self),
        Way::To(_) | Way::ToAny => quote!((self, root)),
    };
    empty(&sent.call, sent.message, &held, at)
}

/// The `call` of `message`, held by `held`, with no field given yet.
fn empty(
    call: &syn::Ident,
    message: &MessageDescriptor,
    held: &TokenStream,
    at: &Layer,
) -> TokenStream {
    let fields = fields_of(message, at).0;
    let holder = holder(&fields);
    let names = fields.iter().map(|f| &f.name);
    quote! {
        #call {
            #holder: #held,
            #(#names: ::std::default::Default::default(),)*
        }
    }
}

/// The last step of `sent`'s call: the outputs, with the message among them.
fn send(sent: &Sent) -> TokenStream {
    let root = root();
    let call = &sent.call;
    let ty = ident(&message_name(sent.message));
    let held = held(sent);
    let any = matches!(sent.way, Way::ToAny);
    let (generic, bound) = match any {
        true => (
            Some(quote!(, RootT)),
            Some(quote!(RootT: #root::markup::AggregateRoot,)),
        ),
        false => (None, None),
    };
    let (outputs, sends) = match sent.way {
        Way::Rooted => (quote!(outputs), quote!(#root::markup::Outputs::send)),
        Way::To(_) => (
            quote!((outputs, root)),
            quote!(|outputs, message| outputs.send_to(root, message)),
        ),
        Way::ToAny => (
            quote!((outputs, root)),
            quote!(|outputs, message| outputs.send_to_any(root, message)),
        ),
    };
    quote! {
        impl<MarkerT #generic> #call<#held>
        where
            MarkerT: #root::markup::Sends<#ty>,
            #bound
        {
            /// These outputs and the message. Its id is angzarr's, the same each time that the
            /// event is handled.
            pub fn send(self) -> #root::markup::Outputs<MarkerT> {
                let (#outputs, message) = #root::markup::Filled::filled(self);
                #root::markup::sent(outputs, message, #sends)
            }
        }
    }
}
