//! The client of an ingester (`<Ingester>Client`), over angzarr-embedded's
//! `markup::IngestClient`: a function for each fact that its `sends` lists, and the feed
//! of a source that is read by position. The place that a feed moves on to is said
//! before the fact (`<Ingester>At`), which has the same functions. A fact's call is the
//! one that the layer of its own package has ([`super::client`]). One that is there whole is
//! handed in by the client's own `send`, `send_to` and `send_to_any` ([`sending`]).

use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use super::{client, ident, layer_item, outputs, root};
use crate::common::{message_name, root_type_name, snake};
use crate::error::{CodegenError, ProtoError};
use crate::model::{Component, refuse_taken};
use crate::scaffold::Home;

/// The functions of the client that are of no fact.
const OF_THE_CLIENT: &[&str] = &["feed", "new", "within"];

/// The functions of the client, and of a feed's place, that hand in a fact that is there
/// whole. A fact of such a name has no function of its own: it is handed in by one of these. Nor has
/// one that has no call.
const OF_THE_SENDING: &[&str] = &["send", "send_to", "send_to_any"];

/// A fact that the ingester hands in.
struct Handed {
    /// Its full name, and the function that starts its call.
    declared: String,
    function: syn::Ident,
    /// Its call's type.
    call: TokenStream,
    doc: String,
    /// The fact's type.
    fact: TokenStream,
    /// Whether its type marks the parts of its id.
    is_marked: bool,
    /// Whether it has a call: one with a field `send` has none.
    has_call: bool,
    /// The root that the function takes, where no field of the fact names its stream.
    root: Option<TokenStream>,
}

/// The client of `ingester` as source for the layer `home`, its facts of aggregates in
/// `pool`, or of any. A type of another package's layer is named at that layer's path in
/// `paths`.
pub(super) fn items(
    ingester: &Component,
    home: Home,
    pool: &[Component],
    paths: &crate::Paths,
) -> Result<TokenStream, CodegenError> {
    let handed = handed(ingester, home, pool, paths)?;
    let client = format!("{}Client", ingester.name);
    names_apart(&handed, &client)?;
    let root = root();
    let (name, at) = (
        format_ident!("{client}"),
        format_ident!("{}At", ingester.name),
    );
    let doc = format!(
        " What `{}` hands its facts in by, to its own coordinator. A clone of it is the same \
         client, and any number of tasks may send by it. It opens no connection and never \
         sends again by itself.",
        ingester.component_name
    );
    let at_doc = format!(
        " One fact of a feed of `{}`, by the functions of [`{client}`]: the place that was \
         said is saved with it.",
        ingester.component_name
    );
    let feed_doc = " The feed that the source calls `name`, where it stands now: to be asked \
        before anything of it is read. `P` is what the source counts its places by. One task \
        reads it; of two that asked for the same feed, the second to send is refused with \
        `ANGZARR_REASON_POSITION_MOVED`, and nothing of its call is saved. After an error, \
        ask for the feed again.";
    let hands_in = handed.iter().map(|fact| fact.handed_in_by(&name));
    let free = || handed.iter().filter(|fact| fact.is_free());
    let whole = sending(&handed, &name, &quote!(&self), &quote!(self.0.hand_in()));
    let whole_placed = sending(&handed, &name, &quote!(self), &quote!(self.0));
    let alone = free().map(|fact| {
        let hand_in = quote!(self.0.hand_in());
        fact.function(&quote!(&self), &hand_in, &quote!('static))
    });
    let placed = free().map(|fact| {
        let hand_in = quote!(self.0);
        fact.function(&quote!(self), &hand_in, &quote!('f))
    });
    let allowed = client::allowed();
    Ok(quote! {
        #[doc = #doc]
        #[derive(Clone)]
        pub struct #name(#root::markup::IngestClient);

        #allowed
        impl #name {
            /// The client over `calls`, its coordinator's: `App::ingester` of an application
            /// in this program, or `testing::Intake` in the author's own tests.
            pub fn new(calls: impl #root::markup::IngestService + 'static) -> Self {
                #name(#root::markup::IngestClient::new(calls))
            }

            /// The same client, each of its calls given up after `limit`: 30 seconds
            /// until given. What it handed in may be saved all the same: send it again with
            /// the same id.
            pub fn within(self, limit: impl Into<#root::TimeLimit>) -> Self {
                #name(self.0.within(limit))
            }

            #[doc = #feed_doc]
            pub async fn feed<P: #root::markup::FeedPosition>(
                &self,
                name: &str,
            ) -> Result<#root::markup::Feed<Self, P>, #root::KernelError> {
                self.0.feed(name).await
            }

            #whole

            #(#alone)*
        }

        #(#hands_in)*

        // Of a client of one fact, another is refused by this trait's words, not as a mismatch.
        impl #root::markup::HandsIn<#root::markup::Unsendable> for #name {
            type Id = String;
        }

        impl #root::markup::IngesterClient for #name {
            type At<'f> = #at<'f>;
        }

        #[doc = #at_doc]
        #[must_use = "a fact is not handed in until it is sent"]
        pub struct #at<'f>(#root::markup::HandIn<'f>);

        impl<'f> From<#root::markup::HandIn<'f>> for #at<'f> {
            fn from(hand_in: #root::markup::HandIn<'f>) -> Self {
                #at(hand_in)
            }
        }

        #allowed
        impl<'f> #at<'f> {
            #whole_placed

            #(#placed)*
        }
    })
}

/// The functions of `receiver` that hand in a fact that is there whole, one that `client`
/// lists, by `hand_in`; a fact of `handed` that has no function of its own is named there.
fn sending(
    handed: &[Handed],
    client: &syn::Ident,
    receiver: &TokenStream,
    hand_in: &TokenStream,
) -> TokenStream {
    let root = root();
    let answer = quote!(Result<#root::v1::DeliveryOutcome, #root::KernelError>);
    let hands_in = quote!(#client: #root::markup::HandsIn<FactT>);
    let id = quote!(<#client as #root::markup::HandsIn<FactT>>::Id);
    let given = quote!(let id: #id = #root::markup::IdFor::id(id););
    let taken: Vec<String> = (handed.iter())
        .filter(|fact| !fact.is_free())
        .map(|fact| {
            let (declared, function) = (&fact.declared, &fact.function);
            format!(
                " `{declared}` has no `{function}` of its own to build it by: it is sent whole."
            )
        })
        .collect();
    let taken = taken.iter().map(|line| quote!(#[doc = #line]));
    quote! {
        /// Hands in `fact`, whole, known by `id`, for the stream that its own field names. The
        /// id and the answer are those of the function named after the fact, which builds it
        /// field by field, and what its `send` warns of holds here. Here the compiler finds a
        /// field that nobody gave, and one that is added to the fact later.
        #(#taken)*
        pub async fn send<FactT, IdT>(#receiver, fact: FactT, id: IdT) -> #answer
        where
            #hands_in,
            FactT: #root::markup::Rooted,
            IdT: #root::markup::IdFor<#id>,
        {
            #given
            #hand_in.naming(&fact)?.fact(fact, id).await
        }

        /// As `send`, of a fact that has no field to name its stream: to `root`, one of its
        /// aggregate.
        pub async fn send_to<FactT, IdT>(
            #receiver,
            root: FactT::Root,
            fact: FactT,
            id: IdT,
        ) -> #answer
        where
            #hands_in,
            FactT: #root::markup::Unrooted,
            IdT: #root::markup::IdFor<#id>,
        {
            #given
            #hand_in.to(root).fact(fact, id).await
        }

        /// As `send`, of a fact that any aggregate may take: to `root`, one of the aggregate
        /// that it is for.
        pub async fn send_to_any<RootT, FactT, IdT>(
            #receiver,
            root: RootT,
            fact: FactT,
            id: IdT,
        ) -> #answer
        where
            RootT: #root::markup::AggregateRoot,
            #hands_in,
            FactT: #root::markup::SharedFact,
            IdT: #root::markup::IdFor<#id>,
        {
            #given
            #hand_in.to(root).fact(fact, id).await
        }
    }
}

impl Handed {
    /// Whether it has a function of its own name, which starts its call.
    fn is_free(&self) -> bool {
        self.has_call && !OF_THE_SENDING.contains(&self.function.to_string().as_str())
    }

    /// That `client` hands it in, and what it is known by.
    fn handed_in_by(&self, client: &syn::Ident) -> TokenStream {
        let root = root();
        let fact = &self.fact;
        let id = match self.is_marked {
            true => quote!(#root::markup::FactName),
            false => quote!(String),
        };
        quote! {
            impl #root::markup::HandsIn<#fact> for #client {
                type Id = #id;
            }
        }
    }

    /// The function of `receiver` that starts the fact's call, sent by `hand_in`.
    fn function(
        &self,
        receiver: &TokenStream,
        hand_in: &TokenStream,
        feed: &TokenStream,
    ) -> TokenStream {
        let markup = root();
        let (function, call, doc) = (&self.function, &self.call, &self.doc);
        let (param, to) = match &self.root {
            Some(root) => (Some(quote!(, root: #root)), Some(quote!(.to(root)))),
            None => (None, None),
        };
        quote! {
            #[doc = #doc]
            pub fn #function(#receiver #param) -> #call<#markup::markup::HandIn<#feed>> {
                #markup::markup::FactCall::sent_by(#hand_in #to)
            }
        }
    }
}

/// Each fact that `ingester` hands in, those of an aggregate first.
fn handed(
    ingester: &Component,
    home: Home,
    pool: &[Component],
    paths: &crate::Paths,
) -> Result<Vec<Handed>, CodegenError> {
    let own = crate::common::sent(ingester, pool).map(|(owner, input)| {
        let marks_none = input.root.is_none();
        let root =
            marks_none.then(|| layer_item(&owner.marker, &root_type_name(owner), home, paths));
        Ok((&input.message, root.transpose()?))
    });
    let markup = root();
    let any = quote!(impl #markup::markup::AggregateRoot);
    let shared = (ingester.shared.iter()).map(|fact| Ok((fact, Some(any.clone()))));
    let facts: Vec<_> = own.chain(shared).collect::<Result<_, CodegenError>>()?;
    let handed = facts.into_iter().map(|(fact, root)| {
        let name = message_name(fact);
        Ok(Handed {
            declared: fact.full_name().to_string(),
            function: ident(&snake(&name)),
            call: layer_item(fact, &client::fact_call_name(fact), home, paths)?,
            fact: layer_item(fact, &name, home, paths)?,
            has_call: !outputs::has_a_send(fact),
            is_marked: !crate::model::id_parts(fact).is_empty(),
            doc: format!(" The fact `{name}`."),
            root,
        })
    });
    handed.collect()
}

/// Each function of the client `client` of a name of its own: two facts of one name, of
/// two packages, are refused, and so is one that takes the name of a function that the
/// client has itself.
fn names_apart(handed: &[Handed], client: &str) -> Result<(), ProtoError> {
    let named = handed
        .iter()
        .map(|fact| (fact.declared.clone(), fact.function.to_string()));
    let named: Vec<(String, String)> = named.collect();
    match named
        .iter()
        .find(|(_, name)| OF_THE_CLIENT.contains(&name.as_str()))
    {
        Some((declared, name)) => Err(ProtoError::MemberTaken {
            declared: declared.clone(),
            name: name.clone(),
            item: client.to_string(),
        }),
        None => refuse_taken(&named),
    }
}
