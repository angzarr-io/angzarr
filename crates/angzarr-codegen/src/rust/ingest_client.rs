//! The client of an ingester (`<Ingester>Client`), over angzarr-embedded's
//! `markup::IngestClient`: a function for each fact that its `sends` lists, and the feed
//! of a source that is read by position. The place that a feed moves on to is said
//! before the fact (`<Ingester>At`), which has the same functions. A fact's call is the
//! one that the layer of its own package has ([`super::client`]).

use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use super::{client, ident, layer_item, root};
use crate::common::{message_name, root_type_name, snake};
use crate::error::{CodegenError, ProtoError};
use crate::model::{Component, refuse_taken};
use crate::scaffold::Home;

/// The functions of the client that are of no fact.
const OF_THE_CLIENT: &[&str] = &["feed", "new", "within"];

/// A fact that the ingester hands in.
struct Handed {
    /// Its full name, and the function that starts its call.
    declared: String,
    function: syn::Ident,
    /// Its call's type.
    call: TokenStream,
    doc: String,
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
    let alone = handed.iter().map(|fact| {
        let hand_in = quote!(self.0.hand_in());
        fact.function(&quote!(&self), &hand_in, &quote!('static))
    });
    let placed = handed.iter().map(|fact| {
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

            #(#alone)*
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
            #(#placed)*
        }
    })
}

impl Handed {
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
