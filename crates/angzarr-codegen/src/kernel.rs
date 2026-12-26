//! The kernel's traits, implemented by each generated adapter. The proto is the
//! only declaration (the owner's ruling R9): what a component declares (its
//! rules version, emits, refusals, conflict modes, roots, commuting, sources,
//! target, sends) is its generated descriptor's, which `register` hands the
//! kernel, never these impls. They carry only what runs: angzarr-embedded's
//! `Aggregate`, `Routed`, `State`, `Decides`, `Ingests`, `Policy`,
//! `EventSource` and `AsyncProjector`.

use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::model::{Component, ENDS, Input};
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

/// What an aggregate's adapter (`head`) implements of the kernel, each handler
/// its inherent method of the input's snake name, each fold `interface`'s
/// `apply_*` on the implementation it wraps, handed its page.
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
        let v = ident(&crate::common::message_name(e));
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
    let state = head.implement(quote!(#root::State), state(component));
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

/// The body of an adapter's `State`: the snapshots its `markup::Snapshots`
/// takes over its declared state; or, declaring none, no snapshot, its anchor
/// a message that holds nothing (decision 14.170).
fn state(component: &Component) -> TokenStream {
    let m = markup();
    if component.state.is_none() {
        return quote!(
            type Anchor = ();
        );
    }
    quote! {
        type Anchor = <<Self as #m::Snapshots>::Anchor as #m::DomainMessage>::Wire;

        fn snapshot(&self) -> ::core::option::Option<Self::Anchor> {
            #m::snapshot_wire(self)
        }

        fn restore(&mut self, anchor: Self::Anchor) -> ::core::result::Result<(), #m::Report> {
            #m::restore_wire(self, anchor)
        }
    }
}

/// The body of an adapter's `apply`: each own event handed, with its page,
/// to its `apply_*` (`arms`); a component of no events has none to match,
/// and no page to read.
fn fold(component: &Component, arms: impl Iterator<Item = TokenStream>) -> TokenStream {
    match component.events.is_empty() {
        true => quote! {
            let _ = (state, page);
            match *event {}
        },
        false => quote!(match event { #(#arms)* }),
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

/// The body that answers an event `component` is handed: each it follows, read
/// as its type in `events` (as its layer names it), and a delete and an end of a
/// stream, by returning what `answer` writes of its method's name and of what
/// that takes before its context; any other with `other`.
fn answering(
    component: &Component,
    events: &[TokenStream],
    answer: impl Fn(&str, TokenStream) -> TokenStream,
    other: &TokenStream,
) -> TokenStream {
    let m = markup();
    let reactions = component.events.iter().zip(events).map(|(e, ty)| {
        let answer = answer(&crate::scaffold::method(e.name()), quote!(&event,));
        quote! {
            match event.read::<#ty>() {
                ::core::result::Result::Ok(::core::option::Option::Some(event)) => {
                    return #answer;
                }
                ::core::result::Result::Ok(::core::option::Option::None) => {}
                ::core::result::Result::Err(error) => {
                    return ::core::result::Result::Err(#m::IntoBug::into_bug(#m::Report::of(&error)));
                }
            }
        }
    });
    let ends = ENDS.map(|(event, method)| {
        let answer = answer(method, quote!());
        quote! {
            if event.type_url().rsplit('/').next() == ::core::option::Option::Some(#event) {
                return #answer;
            }
        }
    });
    quote! {
        #(#reactions)*
        #(#ends)*
        ::core::result::Result::Ok(#other)
    }
}

/// A policy adapter's (`head`'s) `markup::Policy`: its source, the domain
/// layer's type naming it (`<Aggregate>Event`), each event it reacts to decoded
/// as its type in `events` (as its layer names it) and handed to its inherent
/// reaction, a delete and an end of a stream to theirs, and its one refusal
/// callback, when it has one. Every other event it answers by itself: nothing
/// to do.
pub(crate) fn policy(
    component: &Component,
    head: &Head,
    source: &TokenStream,
    events: &[TokenStream],
    refused: bool,
) -> TokenStream {
    let (root, m) = (root(), markup());
    let answers = answering(
        component,
        events,
        |method, event| {
            let method = format_ident!("{method}");
            quote!(#m::policy_answer(Self::#method(self, #event ctx).map_err(#m::Bug::from)))
        },
        &quote!(::core::option::Option::None),
    );
    let callback = refused.then(|| {
        quote! {
            fn on_refused(&self, refused: &#m::Refused) -> ::core::result::Result<::core::option::Option<#root::Any>, #m::Bug> {
                Self::refused(self, refused).map_err(#m::Bug::from)
            }
        }
    });
    head.implement(quote!(#m::Policy), quote! {
            type Sources = #source;

            #callback

            fn on_event(
                &self,
                event: &#m::Received<'_>,
                ctx: &#m::PolicyContext,
            ) -> ::core::result::Result<::core::option::Option<::std::vec::Vec<#m::Output>>, #m::Bug> {
                #answers
            }
    })
}

/// A reactor adapter's (`head`'s) `ReactorService`: its act on each event it
/// follows and on a delete and an end of a stream, read as [`policy`]'s are, and
/// its refusal callback, when it has one; and, unless it is declared idempotent,
/// its verdict on each.
pub(crate) fn reactor(
    component: &Component,
    head: &Head,
    events: &[TokenStream],
    refused: bool,
) -> TokenStream {
    let (root, m) = (root(), markup());
    let judged = !component.idempotent;
    let nothing = quote!(::core::option::Option::None);
    // What each function answers on any event it is handed.
    let on_event = |name: &str, answers: TokenStream| {
        let name = format_ident!("{name}");
        quote! {
            async fn #name(
                &self,
                event: &#m::Received<'_>,
                ctx: &#m::ReactorContext,
            ) -> ::core::result::Result<::core::option::Option<::std::vec::Vec<#m::Output>>, #m::Bug> {
                #answers
            }
        }
    };
    let acts = answering(
        component,
        events,
        |method, event| {
            let method = format_ident!("{method}");
            quote!(#m::policy_answer(Self::#method(self, #event ctx).await.map_err(#m::Bug::from)))
        },
        &nothing,
    );
    let acts = on_event("on_event", acts);
    let verdicts = judged.then(|| {
        let verdicts = answering(
            component,
            events,
            |method, event| {
                let method = format_ident!("{}", crate::scaffold::verdict_of(method));
                quote!(Self::#method(self, #event ctx).await)
            },
            &quote!(::core::option::Option::Some(::std::vec::Vec::new())),
        );
        on_event("on_event_verdict", verdicts)
    });
    let inherent = head.inherent(quote! {
        #acts
        #verdicts
    });
    let react = call(
        "react",
        ["ReactorTrigger", "ReactorResponse"],
        quote! {
            let ctx = #m::ReactorContext::from(request);
            let answer = Self::on_event(self, &request.into(), &ctx).await;
            let outputs = answer.map_err(failed)?.unwrap_or_default();
            let sequence = ctx.trigger().sequence.unwrap_or_default();
            ::core::result::Result::Ok(#root::angzarr_router::cpb::ReactorResponse {
                outputs: #root::angzarr_router::caused_by(outputs, sequence),
                state: ::core::option::Option::None,
            })
        },
    );
    let handle_refusal = refused.then(|| {
        call(
            "handle_refusal",
            ["ReactorRefusal", "HandleRefusalResponse"],
            quote! {
                let answer = Self::refused(self, &request.into(), &request.into()).await;
                let compensation = answer.map_err(#m::Bug::from).map_err(failed)?;
                ::core::result::Result::Ok(#root::angzarr_router::cpb::HandleRefusalResponse {
                    compensation,
                    state: ::core::option::Option::None,
                })
            },
        )
    });
    let verdict = judged.then(|| verdict(refused));
    let service = head.implement(
        quote!(#root::angzarr_router::cpb::ReactorService),
        quote! {
            #react
            #verdict
            #handle_refusal
        },
    );
    quote! {
        #inherent

        #service
    }
}

/// The `Verdict` of [`reactor`]'s service. A verdict to skip brings the outputs
/// to send, none on an event that the reactor does not name; one to act brings
/// none, and so does one on a refusal that it has no callback for, which its
/// coordinator then finds.
fn verdict(refused: bool) -> TokenStream {
    let (root, m) = (root(), markup());
    let cpb = quote!(#root::angzarr_router::cpb);
    let refusal = refused.then(|| {
        quote! {
            ::core::option::Option::Some(#cpb::verdict_request::Cause::Refusal(request)) => {
                let answer = Self::refused_verdict(self, &request.into(), &request.into()).await;
                answer.map_err(#m::Bug::from)
            }
        }
    });
    call(
        "verdict",
        ["VerdictRequest", "VerdictResponse"],
        quote! {
            let answer = match &request.cause {
                ::core::option::Option::Some(#cpb::verdict_request::Cause::Trigger(request)) => {
                    let ctx = #m::ReactorContext::from(request);
                    let sequence = ctx.trigger().sequence.unwrap_or_default();
                    let answer = Self::on_event_verdict(self, &request.into(), &ctx).await;
                    answer.map(|skip| {
                        skip.map(|outputs| #root::angzarr_router::caused_by(outputs, sequence))
                    })
                }
                #refusal
                _ => ::core::result::Result::Ok(::core::option::Option::None),
            };
            let skip = answer.map_err(failed)?;
            let verdict = match &skip {
                ::core::option::Option::Some(_) => #cpb::ReactorVerdict::Skip,
                ::core::option::Option::None => #cpb::ReactorVerdict::Deliver,
            };
            ::core::result::Result::Ok(#cpb::VerdictResponse {
                verdict: verdict.into(),
                outputs: skip.unwrap_or_default(),
                state: ::core::option::Option::None,
            })
        },
    )
}

/// The call `name` of a service, taking the first of `messages` as `request` and
/// answering the second: `body`, which answers a `Bug` as `failed` has it.
fn call(name: &str, messages: [&str; 2], body: TokenStream) -> TokenStream {
    let (root, m) = (root(), markup());
    let name = format_ident!("{name}");
    let [request, response] = messages.map(|message| format_ident!("{message}"));
    quote! {
        fn #name<'a>(
            &'a self,
            request: &'a #root::angzarr_router::cpb::#request,
            _deadline: #root::Deadline,
        ) -> #root::BoxFuture<'a, ::core::result::Result<#root::angzarr_router::cpb::#response, #root::CodedError>> {
            let failed = |bug: #m::Bug| #root::angzarr_router::error::map_handler_error(bug.into());
            ::std::boxed::Box::pin(async move { #body })
        }
    }
}

/// A projector adapter's (`head`'s) `markup::AsyncProjector`: each event it
/// projects decoded as its type in `events` (as its layer names it) and
/// handed to its inherent projection, a delete and an end of a stream to
/// theirs. Every other event it answers by itself: nothing to do.
pub(crate) fn projector(component: &Component, head: &Head, events: &[TokenStream]) -> TokenStream {
    let m = markup();
    let projections = component.events.iter().zip(events).map(|(e, ty)| {
        let method = format_ident!("{}", crate::scaffold::method(e.name()));
        quote! {
            match event.read::<#ty>() {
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
    let ends = ENDS.map(|(event, method)| {
        let method = ident(method);
        quote! {
            if event.type_url().rsplit('/').next() == ::core::option::Option::Some(#event) {
                return ::core::option::Option::Some(#m::projecting(async move {
                    Self::#method(self, ctx).await
                }));
            }
        }
    });
    head.implement(
        quote!(#m::AsyncProjector),
        quote! {
                fn project<'a>(
                    &'a mut self,
                    event: &'a #m::Received<'a>,
                    ctx: &'a #m::ProjectionContext,
                ) -> ::core::option::Option<#m::Projecting<'a>> {
                    #(#projections)*
                    #(#ends)*
                    ::core::option::Option::None
                }
        },
    )
}
